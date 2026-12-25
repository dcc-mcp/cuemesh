//! Containment for a spawned process and every descendant it creates.
//!
//! Windows assigns the child to a kill-on-close job object before it runs any
//! code. Unix starts the child as the leader of a new process group. Dropping
//! a [`ContainedChild`] terminates its whole tree, so cancellation, shutdown
//! and a crash of the owning process do not leave orphaned descendants.

use std::io;
use std::process::ExitStatus;
use std::time::Duration;
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

/// A child process together with the tree of processes it starts.
///
/// The root is reaped only through this type, so it always knows whether the
/// tree's process group ID can still be reused by the system.
pub struct ContainedChild {
    child: Child,
    tree: platform::Tree,
    reaped: bool,
}

impl ContainedChild {
    /// Start `command` as the root of a new contained process tree.
    ///
    /// On Windows this sets the command's creation flags; callers must not set
    /// their own.
    pub fn spawn(command: &mut Command) -> io::Result<Self> {
        let (child, tree) = platform::spawn(command)?;
        Ok(Self {
            child,
            tree,
            reaped: false,
        })
    }

    /// The root's process ID until it has been reaped.
    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }

    /// Whether descendants are contained. When `false`, only the root can be
    /// stopped.
    pub fn is_contained(&self) -> bool {
        self.tree.is_contained()
    }

    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.child.stdin.take()
    }

    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    /// Wait for the root to exit, then stop whatever remains of its tree.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.wait().await?;
        self.reaped();
        Ok(status)
    }

    /// Stop the whole tree immediately and reap the root.
    pub async fn kill(&mut self) -> io::Result<()> {
        if self.reaped {
            return Ok(());
        }
        let _ = self.tree.kill();
        let result = self.child.kill().await;
        self.reaped();
        result
    }

    /// Ask the tree to exit, wait up to `grace`, then kill what remains.
    ///
    /// Unix sends `SIGTERM` to the process group first. Windows has no
    /// equivalent request for a windowless child and terminates the job.
    pub async fn shutdown(&mut self, grace: Duration) -> io::Result<ExitStatus> {
        if !self.reaped && self.tree.interrupt().is_ok() {
            if let Ok(status) = tokio::time::timeout(grace, self.wait()).await {
                return status;
            }
        }
        if !self.reaped {
            let _ = self.tree.kill();
            let _ = self.child.start_kill();
        }
        let status = self.child.wait().await?;
        self.reaped();
        Ok(status)
    }

    fn reaped(&mut self) {
        if !self.reaped {
            self.reaped = true;
            self.tree.kill_orphaned();
            self.tree.release();
        }
    }
}

impl Drop for ContainedChild {
    fn drop(&mut self) {
        if !self.reaped {
            // The unreaped root keeps the group ID from being reused.
            let _ = self.tree.kill();
            self.tree.release();
        }
    }
}

/// Kill every tree started by [`ContainedChild::spawn`] whose root has not
/// been reaped.
///
/// Use this on a forced exit path, where destructors do not run. Windows job
/// objects already terminate their trees when this process exits.
pub fn kill_all() {
    platform::kill_all();
}

#[cfg(windows)]
mod platform {
    use crate::windows::Handle;
    use std::ffi::c_void;
    use std::io;
    use std::mem::size_of;
    use std::ptr::null;
    use std::sync::Once;
    use tokio::process::{Child, Command};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
    };
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };
    use windows_sys::Win32::System::Threading::{
        OpenThread, ResumeThread, CREATE_NO_WINDOW, CREATE_SUSPENDED, THREAD_SUSPEND_RESUME,
    };

    /// A kill-on-close job. Closing the handle, including at process exit,
    /// terminates every process still in the job.
    pub(super) struct Tree {
        job: Option<Handle>,
    }

    impl Tree {
        pub(super) fn is_contained(&self) -> bool {
            self.job.is_some()
        }

        pub(super) fn interrupt(&self) -> io::Result<()> {
            Err(io::ErrorKind::Unsupported.into())
        }

        pub(super) fn kill(&self) -> io::Result<()> {
            let Some(job) = &self.job else {
                return Ok(());
            };
            // SAFETY: the job handle is valid for the lifetime of the tree.
            if unsafe { TerminateJobObject(job.0, 1) } == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        /// A job keeps its identity after its first process exits.
        pub(super) fn kill_orphaned(&self) {
            let _ = self.kill();
        }

        pub(super) fn release(&self) {}
    }

    pub(super) fn spawn(command: &mut Command) -> io::Result<(Child, Tree)> {
        // The child starts suspended so that it cannot create a descendant
        // before it belongs to the job, and without a console window so GUI
        // hosts embedding CueMesh never flash a black cmd/conhost window.
        command.creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW);
        let mut child = command.spawn()?;
        let Some(pid) = child.id() else {
            let _ = child.start_kill();
            return Err(io::Error::other("the spawned child has no process ID"));
        };
        let job = contain(&child);
        if let Err(error) = resume(pid) {
            let _ = child.start_kill();
            return Err(error);
        }
        let job = match job {
            Ok(job) => Some(job),
            Err(error) => {
                warn_uncontained(&error);
                None
            }
        };
        Ok((child, Tree { job }))
    }

    pub(super) fn kill_all() {}

    fn contain(child: &Child) -> io::Result<Handle> {
        let process = child
            .raw_handle()
            .ok_or_else(|| io::Error::other("the spawned child has no process handle"))?;
        // SAFETY: null attributes and name create an anonymous, non-inheritable job.
        let job = Handle::new(unsafe { CreateJobObjectW(null(), null()) })?;
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: the pointer and length describe the live `limits` value.
        let configured = unsafe {
            SetInformationJobObject(
                job.0,
                JobObjectExtendedLimitInformation,
                (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast::<c_void>(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if configured == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: both handles are valid; the process handle is owned by `child`.
        if unsafe { AssignProcessToJobObject(job.0, process) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }

    fn resume(pid: u32) -> io::Result<()> {
        // SAFETY: a thread snapshot does not reference caller memory.
        let snapshot = Handle::new(unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) })?;
        let mut entry = THREADENTRY32 {
            dwSize: size_of::<THREADENTRY32>() as u32,
            ..THREADENTRY32::default()
        };
        let mut resumed = 0;
        // SAFETY: `entry` is a live THREADENTRY32 with its size initialized.
        let mut more = unsafe { Thread32First(snapshot.0, &mut entry) } != 0;
        while more {
            if entry.th32OwnerProcessID == pid {
                // SAFETY: OpenThread does not reference caller memory.
                let thread = Handle::new(unsafe {
                    OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID)
                })?;
                // SAFETY: the thread handle grants THREAD_SUSPEND_RESUME.
                if unsafe { ResumeThread(thread.0) } == u32::MAX {
                    return Err(io::Error::last_os_error());
                }
                resumed += 1;
            }
            // SAFETY: as for Thread32First.
            more = unsafe { Thread32Next(snapshot.0, &mut entry) } != 0;
        }
        if resumed == 0 {
            return Err(io::Error::other(
                "the suspended child has no thread to resume",
            ));
        }
        Ok(())
    }

    fn warn_uncontained(error: &io::Error) {
        static WARNED: Once = Once::new();
        WARNED.call_once(|| {
            eprintln!(
                "CueMesh could not contain a child process tree ({error}); descendants may outlive cancellation"
            );
        });
    }
}

#[cfg(unix)]
mod platform {
    use std::collections::BTreeSet;
    use std::io;
    use std::sync::{Mutex, PoisonError};
    use tokio::process::{Child, Command};

    /// Groups whose leader has not been reaped, so their IDs cannot be reused.
    static GROUPS: Mutex<BTreeSet<i32>> = Mutex::new(BTreeSet::new());

    /// A process group led by the spawned child.
    pub(super) struct Tree {
        group: i32,
    }

    impl Tree {
        pub(super) fn is_contained(&self) -> bool {
            true
        }

        /// Signal the group. Only valid while its leader is unreaped.
        pub(super) fn interrupt(&self) -> io::Result<()> {
            signal_group(self.group, libc::SIGTERM)
        }

        /// Kill the group. Only valid while its leader is unreaped.
        pub(super) fn kill(&self) -> io::Result<()> {
            signal_group(self.group, libc::SIGKILL)
        }

        /// Kill members left behind by a reaped leader.
        ///
        /// While any member remains, the system does not reuse the group ID
        /// as a process ID. A live process with that ID therefore means the
        /// group is gone and the ID belongs to someone else.
        pub(super) fn kill_orphaned(&self) {
            if !crate::process::is_alive(self.group as u32) {
                let _ = signal_group(self.group, libc::SIGKILL);
            }
        }

        pub(super) fn release(&self) {
            GROUPS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.group);
        }
    }

    pub(super) fn spawn(command: &mut Command) -> io::Result<(Child, Tree)> {
        command.process_group(0);
        let mut child = command.spawn()?;
        let Some(group) = child.id().and_then(|id| i32::try_from(id).ok()) else {
            let _ = child.start_kill();
            return Err(io::Error::other("the spawned child has no process ID"));
        };
        GROUPS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(group);
        Ok((child, Tree { group }))
    }

    pub(super) fn kill_all() {
        let groups = GROUPS.lock().unwrap_or_else(PoisonError::into_inner);
        for group in groups.iter() {
            let _ = signal_group(*group, libc::SIGKILL);
        }
    }

    fn signal_group(group: i32, signal: i32) -> io::Result<()> {
        // A group ID of 0 or 1 would address the caller's group or every process.
        if group <= 1 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        // SAFETY: kill has no memory-safety preconditions.
        if unsafe { libc::kill(-group, signal) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(error)
        }
    }
}
