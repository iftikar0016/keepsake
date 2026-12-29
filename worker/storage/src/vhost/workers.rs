use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;

type Work = Box<dyn FnOnce() + Send>;

pub struct Workers {
    send: Option<Sender<Work>>,
    threads: Vec<JoinHandle<()>>,
}

impl Workers {
    pub fn new(count: usize) -> std::io::Result<Self> {
        let (send, receive) = channel::<Work>();
        let receive = Arc::new(Mutex::new(receive));
        let threads = (0..count)
            .map(|_| {
                let receive = receive.clone();
                std::thread::Builder::new()
                    .name("virtax-blk-io".into())
                    .spawn(move || work(&receive))
            })
            .collect::<std::io::Result<_>>()?;
        Ok(Self {
            send: Some(send),
            threads,
        })
    }

    pub fn run(&self, work: impl FnOnce() + Send + 'static) {
        if let Some(send) = &self.send
            && let Err(refused) = send.send(Box::new(work))
        {
            (refused.0)();
        }
    }
}

fn work(receive: &Mutex<Receiver<Work>>) {
    loop {
        let next = receive
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv();
        match next {
            Ok(work) => work(),
            Err(_) => return,
        }
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.send = None;
        for thread in self.threads.drain(..) {
            // The last piece of work may be what lets go of them: its own thread ends once that is done, and cannot be waited for.
            if thread.thread().id() != std::thread::current().id() {
                let _ = thread.join();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn the_last_piece_of_work_may_let_go_of_the_workers() {
        let workers = Arc::new(Workers::new(2).expect("threads"));
        let (done, heard) = channel();
        let its = Arc::clone(&workers);
        workers.run(move || {
            while Arc::strong_count(&its) > 1 {
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(its);
            let _ = done.send(());
        });
        drop(workers);
        assert!(
            heard.recv_timeout(Duration::from_secs(10)).is_ok(),
            "it goes on after letting go of them"
        );
    }
}
