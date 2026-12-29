//! A stand-in for a keeper, to be reached from other servers: `stand_in_keeper 0.0.0.0:7499 DIRECTORY`. It writes each save to
//! a file in the directory and flushes it before it answers.

#[path = "../src/vm/kept/saver/stand_in.rs"]
#[expect(dead_code, reason = "the tests use more of it")]
mod stand_in;

fn main() -> anyhow::Result<()> {
    let words: Vec<String> = std::env::args().skip(1).collect();
    let [at, directory] = &words[..] else {
        anyhow::bail!("stand_in_keeper ADDRESS DIRECTORY");
    };
    let keeper = stand_in::StandIn::start(
        at,
        std::path::Path::new(directory),
        true,
        Box::new(|_, _| Ok(())),
    )?;
    println!("a stand-in for a keeper at {}", keeper.at);
    loop {
        std::thread::park();
    }
}
