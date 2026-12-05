//! Termination requests from the operating system.

use std::future::Future;
use std::io;

/// Register for termination requests and resolve with a description of the
/// first one received.
///
/// Registration happens immediately, replacing the default handlers, so call
/// this before the process starts serving. Unix handles `SIGTERM`, `SIGINT` and
/// `SIGHUP`; Windows handles Ctrl+C, Ctrl+Break, console close, logoff and
/// system shutdown.
pub fn shutdown_requested() -> io::Result<impl Future<Output = &'static str> + Send + 'static> {
    platform::register()
}

#[cfg(unix)]
mod platform {
    use std::future::Future;
    use std::io;
    use tokio::signal::unix::{signal, SignalKind};

    pub(super) fn register() -> io::Result<impl Future<Output = &'static str> + Send + 'static> {
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut hangup = signal(SignalKind::hangup())?;
        Ok(async move {
            tokio::select! {
                _ = terminate.recv() => "SIGTERM",
                _ = interrupt.recv() => "SIGINT",
                _ = hangup.recv() => "SIGHUP",
            }
        })
    }
}

#[cfg(windows)]
mod platform {
    use std::future::Future;
    use std::io;
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_logoff, ctrl_shutdown};

    pub(super) fn register() -> io::Result<impl Future<Output = &'static str> + Send + 'static> {
        let mut interrupt = ctrl_c()?;
        let mut brk = ctrl_break()?;
        let mut close = ctrl_close()?;
        let mut logoff = ctrl_logoff()?;
        let mut shutdown = ctrl_shutdown()?;
        Ok(async move {
            tokio::select! {
                _ = interrupt.recv() => "Ctrl+C",
                _ = brk.recv() => "Ctrl+Break",
                _ = close.recv() => "console close",
                _ = logoff.recv() => "logoff",
                _ = shutdown.recv() => "system shutdown",
            }
        })
    }
}
