//! Liveness, termination and ownership of other processes.

use std::future::Future;
use std::io;

/// Whether a process with `pid` currently exists.
pub fn is_alive(pid: u32) -> bool {
    pid != 0 && platform::is_alive(pid)
}

/// Ask `pid` to exit.
///
/// Unix sends `SIGTERM`, which CueMesh handles as a graceful shutdown.
/// Windows terminates the process; its contained descendants follow.
pub fn request_exit(pid: u32) -> io::Result<()> {
    platform::request_exit(checked(pid)?)
}

/// Terminate `pid` immediately.
pub fn force_exit(pid: u32) -> io::Result<()> {
    platform::force_exit(checked(pid)?)
}

fn checked(pid: u32) -> io::Result<u32> {
    if pid == 0 || pid == std::process::id() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "refusing to signal process 0 or the current process",
        ));
    }
    Ok(pid)
}

/// A process whose exit ends the life of this one.
///
/// Embedding hosts pass their PID so that CueMesh exits when they do, even if
/// they crash before stopping it.
pub struct Owner {
    pid: u32,
    watch: platform::Watch,
}

impl Owner {
    /// Follow `pid`, which must be running and must have started before this
    /// process. The start-time check rejects a PID reused after the owner exited.
    pub fn open(pid: u32) -> io::Result<Self> {
        let pid = checked(pid)?;
        Ok(Self {
            pid,
            watch: platform::Watch::open(pid)?,
        })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Resolve when the owner exits. A dedicated thread waits so that the
    /// owner is noticed even while the async runtime is busy or shutting down.
    pub fn exited(self) -> io::Result<impl Future<Output = ()> + Send + 'static> {
        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        std::thread::Builder::new()
            .name("cuemesh-owner-watch".into())
            .spawn(move || {
                self.watch.block();
                let _ = sender.send(());
            })?;
        // A lost watcher counts as an exit: an unwatched service could be orphaned.
        Ok(async move {
            let _ = receiver.await;
        })
    }
}

#[cfg(windows)]
mod platform {
    use crate::windows::{creation_time, Handle};
    use std::io;
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, WAIT_TIMEOUT};
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, OpenProcess, TerminateProcess, WaitForSingleObject, INFINITE,
        PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE,
    };

    pub(super) fn is_alive(pid: u32) -> bool {
        match open(pid, PROCESS_SYNCHRONIZE) {
            Ok(process) => {
                // SAFETY: the handle grants SYNCHRONIZE.
                let state = unsafe { WaitForSingleObject(process.0, 0) };
                state == WAIT_TIMEOUT
            }
            Err(error) => error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32),
        }
    }

    pub(super) fn request_exit(pid: u32) -> io::Result<()> {
        force_exit(pid)
    }

    pub(super) fn force_exit(pid: u32) -> io::Result<()> {
        let process = open(pid, PROCESS_TERMINATE)?;
        // SAFETY: the handle grants PROCESS_TERMINATE.
        if unsafe { TerminateProcess(process.0, 1) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn open(pid: u32, access: u32) -> io::Result<Handle> {
        // SAFETY: OpenProcess does not reference caller memory.
        Handle::new(unsafe { OpenProcess(access, 0, pid) })
    }

    pub(super) struct Watch {
        process: Handle,
    }

    impl Watch {
        pub(super) fn open(pid: u32) -> io::Result<Self> {
            let process = open(pid, PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION)?;
            // SAFETY: the handle grants SYNCHRONIZE.
            if unsafe { WaitForSingleObject(process.0, 0) } != WAIT_TIMEOUT {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("owner process {pid} has exited"),
                ));
            }
            // SAFETY: GetCurrentProcess returns a pseudo-handle that needs no closing.
            let current = creation_time(unsafe { GetCurrentProcess() })?;
            if creation_time(process.0)? > current {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("process {pid} started after this process and cannot be its owner"),
                ));
            }
            Ok(Self { process })
        }

        pub(super) fn block(&self) {
            // SAFETY: the handle grants SYNCHRONIZE and lives as long as `self`.
            unsafe {
                WaitForSingleObject(self.process.0, INFINITE);
            }
        }
    }
}

#[cfg(unix)]
mod platform {
    use std::io;
    use std::time::Duration;

    const POLL: Duration = Duration::from_millis(250);

    fn native(pid: u32) -> io::Result<i32> {
        i32::try_from(pid).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
    }

    pub(super) fn is_alive(pid: u32) -> bool {
        let Ok(pid) = native(pid) else {
            return false;
        };
        // SAFETY: signal 0 only checks for existence and permission.
        let found = unsafe { libc::kill(pid, 0) } == 0;
        found || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }

    fn send(pid: u32, signal: i32) -> io::Result<()> {
        // SAFETY: kill has no memory-safety preconditions.
        if unsafe { libc::kill(native(pid)?, signal) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn request_exit(pid: u32) -> io::Result<()> {
        send(pid, libc::SIGTERM)
    }

    pub(super) fn force_exit(pid: u32) -> io::Result<()> {
        send(pid, libc::SIGKILL)
    }

    pub(super) struct Watch {
        pid: u32,
        parent: bool,
    }

    impl Watch {
        pub(super) fn open(pid: u32) -> io::Result<Self> {
            if !is_alive(pid) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("owner process {pid} is not running"),
                ));
            }
            // SAFETY: getppid has no preconditions.
            let parent = i64::from(unsafe { libc::getppid() }) == i64::from(pid);
            Ok(Self { pid, parent })
        }

        pub(super) fn block(&self) {
            loop {
                std::thread::sleep(POLL);
                // Reparenting is atomic, so it detects the parent's exit without
                // relying on a PID that the system could reuse.
                // SAFETY: getppid has no preconditions.
                if self.parent && i64::from(unsafe { libc::getppid() }) != i64::from(self.pid) {
                    return;
                }
                if !is_alive(self.pid) {
                    return;
                }
            }
        }
    }
}
