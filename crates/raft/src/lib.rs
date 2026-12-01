//! Raft consensus as a pure state machine (no I/O, no threads, no clock).
//! Section references are to Ongaro & Ousterhout 2014 and Ongaro's thesis.

pub mod codec;
pub mod raft;
pub mod rng;
pub mod types;

pub use raft::{Bugs, Config, Event, LogOp, Raft, Ready, Role, Status};
pub use types::*;
