//! Process lifecycle primitives shared by the CueMesh service and supervisor.
//!
//! - [`ContainedChild`] starts a child inside a contained process tree.
//! - [`Owner`] follows another process and reports when it exits.
//! - [`InstanceLock`] admits one holder per lock file for the life of a process.
//! - [`shutdown_requested`] resolves on a termination signal or console event.

mod lock;
mod process;
mod signal;
mod tree;
#[cfg(windows)]
mod windows;

pub use lock::{is_held, InstanceLock, LockError};
pub use process::{force_exit, is_alive, request_exit, Owner};
pub use signal::shutdown_requested;
pub use tree::{kill_all, ContainedChild};

use std::time::Duration;

/// Exit the process with `code` after `deadline`, killing contained trees first.
///
/// Call this when a graceful shutdown starts. It bounds the shutdown even if
/// a task, connection or blocking call does not finish.
pub fn exit_after(deadline: Duration, code: i32) {
    let spawned = std::thread::Builder::new()
        .name("cuemesh-exit-deadline".into())
        .spawn(move || {
            std::thread::sleep(deadline);
            kill_all();
            std::process::exit(code);
        });
    if spawned.is_err() {
        kill_all();
        std::process::exit(code);
    }
}
