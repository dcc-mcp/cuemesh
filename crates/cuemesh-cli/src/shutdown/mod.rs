use crate::failure::Failure;
use cuemesh_lifecycle::Owner;
use std::time::Duration;
use tokio::sync::watch;

/// A flag that becomes `true` once this process should shut down.
pub type Requested = watch::Receiver<bool>;

/// Follow the optional owner process.
pub fn follow(pid: Option<u32>) -> Result<Option<Owner>, Failure> {
    pid.map(|pid| {
        Owner::open(pid).map_err(|error| {
            Failure::configuration(format!("cannot follow owner process {pid}: {error}"))
        })
    })
    .transpose()
}

/// Request shutdown on a termination signal or when `owner` exits.
///
/// Signal handlers are registered before this returns. Once shutdown starts,
/// the process exits after `deadline` even if cleanup does not finish.
pub fn on_request(owner: Option<Owner>, deadline: Duration) -> Result<Requested, Failure> {
    let signal = cuemesh_lifecycle::shutdown_requested().map_err(Failure::runtime)?;
    let owner_exit = owner
        .map(Owner::exited)
        .transpose()
        .map_err(Failure::runtime)?;
    let (sender, receiver) = watch::channel(false);
    tokio::spawn(async move {
        let reason = match owner_exit {
            Some(exit) => tokio::select! {
                reason = signal => reason,
                () = exit => "the owner process exited",
            },
            None => signal.await,
        };
        eprintln!("CueMesh is shutting down: {reason}");
        cuemesh_lifecycle::exit_after(deadline, 0);
        let _ = sender.send(true);
    });
    Ok(receiver)
}

/// Resolve once shutdown has been requested.
pub async fn requested(flag: &mut Requested) {
    let _ = flag.wait_for(|stopping| *stopping).await;
}
