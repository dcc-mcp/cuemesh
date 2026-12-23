use crate::endpoint::Endpoint;
use crate::supervisor::SupervisorState;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const TAKEOVER_API_VERSION: &str = "v1";
const POLL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Request {
    pub target_supervisor_pid: u32,
    pub target_worker_pid: u32,
    pub target_instance_id: String,
    pub candidate_version: String,
    pub protocol: String,
    pub nonce: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Adopt,
    Yield,
    Takeover,
}

fn release_parts(value: &str) -> Option<Vec<u64>> {
    let value = value.split_once('-').map_or(value, |(head, _)| head);
    let parts: Vec<u64> = value
        .split('.')
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    (!parts.is_empty()).then_some(parts)
}

pub fn compare_versions(candidate: &str, running: &str) -> Option<Ordering> {
    let mut left = release_parts(candidate)?;
    let mut right = release_parts(running)?;
    let width = left.len().max(right.len());
    left.resize(width, 0);
    right.resize(width, 0);
    Some(left.cmp(&right))
}

pub fn decide(candidate_version: &str, endpoint: &Endpoint, state: &SupervisorState) -> Result<Decision, String> {
    if endpoint.product != "CueMesh"
        || endpoint.api_version.as_deref() != Some("v1")
        || endpoint.takeover_api_version.as_deref() != Some(TAKEOVER_API_VERSION)
        || endpoint.supervisor_pid != Some(state.pid)
        || endpoint.instance_id.as_deref().is_none_or(str::is_empty)
    {
        return Err("the running CueMesh peer does not support compatible takeover".into());
    }
    let running_version = endpoint
        .version
        .as_deref()
        .ok_or_else(|| "the running CueMesh peer has no version".to_string())?;
    match compare_versions(candidate_version, running_version) {
        Some(Ordering::Equal) => Ok(Decision::Adopt),
        Some(Ordering::Greater) => Ok(Decision::Takeover),
        Some(Ordering::Less) => Ok(Decision::Yield),
        None => Err(format!(
            "cannot compare CueMesh versions '{candidate_version}' and '{running_version}'"
        )),
    }
}

pub fn write(path: &Path, request: &Request) -> io::Result<()> {
    crate::endpoint::write_private_json(path, request)
}

pub fn read(path: &Path) -> Option<Request> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

pub fn remove(path: &Path) {
    let _ = std::fs::remove_file(path);
}

pub fn matches_supervisor(path: &Path, supervisor_pid: u32) -> bool {
    read(path).is_some_and(|request| {
        request.protocol == TAKEOVER_API_VERSION && request.target_supervisor_pid == supervisor_pid
    })
}

pub fn matches_worker(path: &Path, endpoint_path: &Path, worker_pid: u32) -> bool {
    let Some(request) = read(path) else {
        return false;
    };
    let Some(endpoint) = crate::endpoint::read(endpoint_path) else {
        return false;
    };
    request.protocol == TAKEOVER_API_VERSION
        && request.target_worker_pid == worker_pid
        && endpoint.pid == worker_pid
        && endpoint.instance_id.as_deref() == Some(request.target_instance_id.as_str())
}

pub async fn wait_for_supervisor(path: PathBuf, supervisor_pid: u32) {
    loop {
        if matches_supervisor(&path, supervisor_pid) {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
}

pub async fn wait_for_worker(path: PathBuf, endpoint_path: PathBuf, worker_pid: u32) {
    loop {
        if matches_worker(&path, &endpoint_path, worker_pid) {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::Endpoint;
    use crate::supervisor::SupervisorState;
    use cuemesh_lifecycle::{is_held, InstanceLock};
    use std::net::SocketAddr;

    fn endpoint(version: Option<&str>, takeover: Option<&str>) -> Endpoint {
        Endpoint {
            product: "CueMesh".into(),
            pid: 200,
            instance_id: Some("instance-a".into()),
            mode: "local".into(),
            bind: "127.0.0.1:7474".parse::<SocketAddr>().unwrap(),
            token_required: false,
            supervisor_pid: Some(100),
            owner_pid: None,
            api_version: Some("v1".into()),
            version: version.map(str::to_owned),
            started_at: None,
            takeover_api_version: takeover.map(str::to_owned),
        }
    }

    fn supervisor() -> SupervisorState {
        SupervisorState {
            product: "CueMesh".into(),
            pid: 100,
            mode: "local".into(),
            bind: "127.0.0.1:7474".into(),
            dir: PathBuf::from("manifests"),
            database: "cuemesh.db".into(),
            binary: PathBuf::from("old-cuemesh.exe"),
            started_at: "now".into(),
            owner_pid: None,
            worker_pid: Some(200),
            restarts: 0,
            last_exit: None,
        }
    }

    #[test]
    fn same_version_adopts_newer_takes_over_and_older_yields() {
        let state = supervisor();
        let running = endpoint(Some("0.14.1"), Some(TAKEOVER_API_VERSION));
        assert_eq!(decide("0.14.1", &running, &state), Ok(Decision::Adopt));
        assert_eq!(decide("0.15.0", &running, &state), Ok(Decision::Takeover));
        assert_eq!(decide("0.14.0", &running, &state), Ok(Decision::Yield));
    }

    #[test]
    fn legacy_or_wrong_scope_peer_is_never_taken_over() {
        let state = supervisor();
        assert!(decide("0.15.0", &endpoint(Some("0.14.1"), None), &state).is_err());
        let mut wrong = endpoint(Some("0.14.1"), Some(TAKEOVER_API_VERSION));
        wrong.supervisor_pid = Some(999);
        assert!(decide("0.15.0", &wrong, &state).is_err());
    }

    #[test]
    fn concurrent_start_keeps_one_writer_on_windows_and_other_platforms() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cuemesh.service.lock");
        let first = InstanceLock::acquire(&path).unwrap();
        assert!(is_held(&path).unwrap());
        assert!(matches!(InstanceLock::acquire(&path), Err(cuemesh_lifecycle::LockError::Held)));
        drop(first);
        assert!(!is_held(&path).unwrap());
        let second = InstanceLock::acquire(&path).unwrap();
        drop(second);
    }

    #[tokio::test]
    async fn worker_takeover_marker_wakes_only_the_target_worker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("takeover.json");
        let endpoint_path = dir.path().join("endpoint.json");
        std::fs::write(
            &endpoint_path,
            serde_json::json!({
                "product":"CueMesh",
                "pid":200,
                "instance_id":"instance-a",
                "mode":"local",
                "bind":"127.0.0.1:7474",
                "token_required":false,
                "supervisor_pid":100,
                "api_version":"v1",
                "version":"0.14.1",
                "takeover_api_version":"v1"
            }).to_string(),
        )
        .unwrap();
        let waiting = tokio::spawn(wait_for_worker(
            path.clone(),
            endpoint_path,
            200,
        ));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!waiting.is_finished());
        write(
            &path,
            &Request {
                target_supervisor_pid: 100,
                target_worker_pid: 201,
                target_instance_id: "instance-a".into(),
                candidate_version: "0.15.0".into(),
                protocol: TAKEOVER_API_VERSION.into(),
                nonce: "n".into(),
            },
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!waiting.is_finished());
        let mut request = read(&path).unwrap();
        request.target_worker_pid = 200;
        write(&path, &request).unwrap();
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
    }
}
