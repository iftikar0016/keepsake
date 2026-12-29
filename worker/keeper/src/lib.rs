//! Keepers hold a protected machine's saves on three servers: see `wire` for what is said.
//!
//! `rules` decides, `store` is what a keeper has on its disk, `machine` is one machine while the keeper runs, and `keeper`
//! speaks with monitors, other keepers and this server's worker. `client` is the worker's side.

/// A line for the journal of the system.
macro_rules! say {
    ($($word:tt)*) => { eprintln!($($word)*) };
}
pub(crate) use say;

pub mod client;
pub mod disk;
pub mod keeper;
pub mod machine;
pub mod proof;
pub mod rules;
pub mod store;
pub mod wire;
