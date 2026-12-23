use cuemesh_lifecycle::LockError;
use std::fmt;
use std::path::Path;

/// Another CueMesh process already owns the `CUEMESH_HOME`.
pub const ALREADY_RUNNING: u8 = 75;
/// The arguments, environment or manifests cannot start a service.
pub const CONFIGURATION: u8 = 78;

/// Why a command failed, mapped to a documented process exit code.
#[derive(Debug)]
pub enum Failure {
    AlreadyRunning(String),
    Configuration(String),
    Runtime(Box<dyn std::error::Error>),
}

impl Failure {
    pub fn configuration(error: impl fmt::Display) -> Self {
        Self::Configuration(error.to_string())
    }

    pub fn runtime(error: impl fmt::Display) -> Self {
        Self::Runtime(error.to_string().into())
    }

    /// Map a failure to take `lock` on behalf of `holder`.
    pub fn lock(error: LockError, holder: &str, lock: &Path) -> Self {
        match error {
            LockError::Held => Self::AlreadyRunning(format!(
                "{holder} is already running for this CUEMESH_HOME ({} is held)",
                lock.display()
            )),
            LockError::Io(error) => {
                Self::runtime(format!("cannot lock {}: {error}", lock.display()))
            }
        }
    }

    /// The failure that a supervised process reported through its exit code.
    pub fn from_exit_code(code: Option<i32>, context: &str) -> Option<Self> {
        let code = u8::try_from(code?).ok()?;
        match code {
            ALREADY_RUNNING => Some(Self::AlreadyRunning(format!(
                "{context}: another CueMesh service already owns this CUEMESH_HOME"
            ))),
            CONFIGURATION => Some(Self::Configuration(format!(
                "{context}: the service configuration is invalid"
            ))),
            _ => None,
        }
    }

    pub fn code(&self) -> u8 {
        match self {
            Self::AlreadyRunning(_) => ALREADY_RUNNING,
            Self::Configuration(_) => CONFIGURATION,
            Self::Runtime(_) => 1,
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyRunning(message) | Self::Configuration(message) => {
                formatter.write_str(message)
            }
            Self::Runtime(error) => error.fmt(formatter),
        }
    }
}

impl From<Box<dyn std::error::Error>> for Failure {
    fn from(error: Box<dyn std::error::Error>) -> Self {
        Self::Runtime(error)
    }
}

impl From<std::io::Error> for Failure {
    fn from(error: std::io::Error) -> Self {
        Self::Runtime(error.into())
    }
}

impl From<serde_json::Error> for Failure {
    fn from(error: serde_json::Error) -> Self {
        Self::Runtime(error.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_are_part_of_the_contract() {
        assert_eq!(Failure::AlreadyRunning(String::new()).code(), 75);
        assert_eq!(Failure::configuration("bad").code(), 78);
        assert_eq!(Failure::runtime("io").code(), 1);
    }

    #[test]
    fn supervised_exit_codes_map_back_to_failures() {
        assert_eq!(
            Failure::from_exit_code(Some(75), "serve").map(|failure| failure.code()),
            Some(ALREADY_RUNNING)
        );
        assert_eq!(
            Failure::from_exit_code(Some(78), "serve").map(|failure| failure.code()),
            Some(CONFIGURATION)
        );
        assert!(Failure::from_exit_code(Some(1), "serve").is_none());
        assert!(Failure::from_exit_code(None, "serve").is_none());
    }
}
