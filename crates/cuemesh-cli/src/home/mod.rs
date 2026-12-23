use std::path::{Path, PathBuf};

/// The runtime root selected by `CUEMESH_HOME`, `~/.cuemesh` by default.
///
/// One service and one supervisor may own a home at a time. Its `run`
/// directory holds their locks, state and the published endpoint record.
pub struct Home {
    root: PathBuf,
}

impl Home {
    pub fn current() -> Self {
        if let Some(value) = std::env::var_os("CUEMESH_HOME").filter(|value| !value.is_empty()) {
            return Self {
                root: PathBuf::from(value),
            };
        }
        let home = if cfg!(windows) {
            std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))
        } else {
            std::env::var_os("HOME")
        };
        Self {
            root: home
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".cuemesh"),
        }
    }

    /// Construct a home at an explicit root (used by isolated takeover tests).
    pub fn from_root_for_test(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn manifests(&self) -> PathBuf {
        self.root.join("manifests")
    }

    pub fn database(&self) -> PathBuf {
        self.root.join("data").join("cuemesh.db")
    }

    pub fn workspace(&self) -> PathBuf {
        self.root.join("workspace")
    }

    pub fn daemon_state(&self) -> PathBuf {
        self.run().join("cuemesh.daemon.json")
    }

    pub fn endpoint(&self) -> PathBuf {
        self.run().join("cuemesh.endpoint.json")
    }

    pub fn service_lock(&self) -> PathBuf {
        self.run().join("cuemesh.service.lock")
    }

    pub fn logs(&self) -> PathBuf {
        self.root.join("logs")
    }

    pub fn daemon_log(&self) -> PathBuf {
        self.logs().join("cuemesh.daemon.log")
    }

    pub fn upgrades(&self) -> PathBuf {
        self.root.join("upgrades")
    }

    pub fn backups(&self) -> PathBuf {
        self.root.join("backups")
    }

    pub fn runtimes(&self) -> PathBuf {
        self.root.join("runtimes")
    }

    fn run(&self) -> PathBuf {
        self.root.join("run")
    }
}

pub fn default_manifests() -> PathBuf {
    Home::current().manifests()
}

pub fn default_database() -> String {
    Home::current().database().to_string_lossy().into_owned()
}

pub fn default_daemon_state() -> PathBuf {
    Home::current().daemon_state()
}
