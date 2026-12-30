//! An ingress node is told the open connections of protected machines again, by a stand-in for it.

use super::*;
use crate::proto::entrances_server::{Entrances, EntrancesServer};
use crate::proto::{Connections, EnterAnswer, EnterRequest, Flow, PublicFlow};

const HERE: &str = "192.0.2.1";
const THERE: &str = "192.0.2.2";

#[derive(Clone, Default)]
struct Ingress {
    told: Arc<Mutex<Vec<(Instant, EnterRequest)>>>,
    /// It says "not yet" to so many.
    not_yet: Arc<std::sync::atomic::AtomicUsize>,
    /// It takes them, and never answers.
    silent: bool,
}

#[tonic::async_trait]
impl Entrances for Ingress {
    async fn enter(&self, request: Request<EnterRequest>) -> Result<Response<EnterAnswer>, Status> {
        let request = request.into_inner();
        self.told.lock().unwrap().push((Instant::now(), request));
        if self.silent {
            std::future::pending::<()>().await;
        }
        let ordering = std::sync::atomic::Ordering::SeqCst;
        let not_yet = self
            .not_yet
            .try_update(ordering, ordering, |left| left.checked_sub(1));
        match not_yet {
            Ok(_) => Err(Status::unavailable("not yet")),
            Err(_) => Ok(Response::new(EnterAnswer::default())),
        }
    }
}

impl Ingress {
    /// Listens at the address `at`, from now on.
    fn starts(&self, three: &Three, at: &str, stop: &CancellationToken) {
        let router =
            tonic::transport::Server::builder().add_service(EntrancesServer::new(self.clone()));
        let (at, stop) = (three.keepers.dir.join(at), stop.clone());
        tokio::spawn(async move { virtax_program::serve_unix(router, &at, stop).await });
    }

    fn times(&self) -> usize {
        self.told.lock().unwrap().len()
    }

    /// The callers' ports of the last telling.
    fn ports(&self) -> Vec<u32> {
        let told = self.told.lock().unwrap();
        let Some((_, last)) = told.last() else {
            return Vec::new();
        };
        assert_eq!(last.machine, "m");
        last.connections
            .iter()
            .map(|flow| flow.other_port)
            .collect()
    }
}

/// Connections, each by the ingress node it came by and its caller's port. The last one's answers leave from the worker.
fn connections(by: &[(&str, u32)]) -> Connections {
    let public = |(ingress, port): &(&str, u32), answers| PublicFlow {
        flow: Some(Flow {
            other_port: *port,
            ..Default::default()
        }),
        ingress: (*ingress).to_owned(),
        answers,
    };
    let past = public(&(HERE, 9), Some(String::from("203.0.113.10:80")));
    Connections {
        public: by
            .iter()
            .map(|one| public(one, None))
            .chain([past])
            .collect(),
        ..Default::default()
    }
}

/// The rounds: each ingress node hears of its own, again when it was not ready, and of what is new; and one that does not
/// answer holds nobody up.
#[tokio::test]
async fn an_ingress_node_is_told_again_until_it_took_the_connections_in() {
    let three = Three::protected().await;
    let stop = CancellationToken::new();
    let (ingress, silent) = (
        Ingress::default(),
        Ingress {
            silent: true,
            ..Default::default()
        },
    );
    ingress
        .not_yet
        .store(2, std::sync::atomic::Ordering::SeqCst);
    ingress.starts(&three, HERE, &stop);
    silent.starts(&three, THERE, &stop);
    let network = &three.sides[0].processes.starts.connections;
    *network.lock().unwrap() = Some(connections(&[(HERE, 1), (THERE, 2)]));
    three
        .until("it took them in", |_| ingress.times() == 3)
        .await;
    let took = Instant::now();
    assert_eq!(ingress.ports(), [1]);
    let from = ingress.told.lock().unwrap()[0].1.from.clone();
    assert_eq!(from, "worker-0");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(ingress.times(), 3, "nothing is new");
    three
        .until("the silent one is asked again", |_| silent.times() > 1)
        .await;
    assert_eq!(silent.ports(), [2]);

    // It is up, and learns of a new one from the caller: it is told in its turn, and not for that.
    *network.lock().unwrap() = Some(connections(&[(HERE, 1), (THERE, 2), (HERE, 3)]));
    three.until("it is told", |_| ingress.times() == 4).await;
    assert_eq!(ingress.ports(), [1, 3]);
    assert!(took.elapsed() > Duration::from_secs(4));
    stop.cancel();
    three.end().await;
}

/// The machine goes on while the ingress node still starts, and then does not know yet where the machine is.
#[tokio::test]
async fn a_machine_that_goes_on_before_the_ingress_node_is_there_is_told_of_as_soon_as_it_is() {
    let mut three = Three::standing_by().await;
    let shared = Arc::clone(three.sides[1].shared.as_ref().unwrap());
    shared
        .carried_here(&crate::proto::CarryRequest {
            machine: String::from("m"),
            from: String::from("worker-0"),
            connections: Some(connections(&[(HERE, 1)])),
            left_behind_ms: 1000,
            addresses: vec![String::from("10.64.0.3")],
        })
        .unwrap();
    // This server's network says nothing here, so no round tells anybody.
    three.goes_to(1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (ingress, stop) = (Ingress::default(), CancellationToken::new());
    ingress
        .not_yet
        .store(3, std::sync::atomic::Ordering::SeqCst);
    let began = Instant::now();
    ingress.starts(&three, HERE, &stop);
    three
        .until("it took them in", |_| ingress.times() == 4)
        .await;
    println!("told {:?} after it was there", began.elapsed());
    assert!(began.elapsed() < Duration::from_millis(400));
    assert_eq!(ingress.ports(), [1]);
    assert_eq!(ingress.told.lock().unwrap()[0].1.from, "worker-1");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(ingress.times(), 4, "it is told no more once it knows them");
    stop.cancel();
    three.end().await;
}

/// One of an older build has no such service: that is no failure to try again.
#[tokio::test]
async fn an_ingress_node_of_an_older_build_is_left_alone() {
    let three = Three::protected().await;
    let stop = CancellationToken::new();
    let at = three.keepers.dir.join(HERE);
    // Any service but that one.
    let router =
        tonic::transport::Server::builder().add_service(VmmServer::new(FakeVmm::default()));
    let serving = stop.clone();
    tokio::spawn(async move { virtax_program::serve_unix(router, &at, serving).await });
    let shared = three.sides[0].shared.as_ref().unwrap();
    let connections = connections(&[(HERE, 1)]);
    let at = HERE.parse().unwrap();
    three
        .until("it listens", |three| three.keepers.dir.join(HERE).exists())
        .await;
    shared
        .tell_ingress(&"m".into(), at, &connections)
        .await
        .expect("nothing to be tried again");
    stop.cancel();
    three.end().await;
}
