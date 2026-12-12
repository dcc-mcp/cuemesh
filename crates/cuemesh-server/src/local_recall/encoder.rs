//! One lazy, local-only multilingual encoder per service. No client can select a
//! binary, arguments, working directory, model or environment. An idle or failed
//! request releases the process tree through CueMesh's usual containment.
use cuemesh_lifecycle::ContainedChild;
use serde::Deserialize;
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout, Command},
    sync::{mpsc, oneshot},
    time::{timeout, timeout_at, Instant},
};

pub(super) const MODEL: &str =
    "multilingual-e5-small:761b726dd34fb83930e26aab4e9ac3899aa1fa78:int8:mean:512:384:v1";
const SCRIPT: &str = include_str!("embed.py");
const DIMENSION: usize = 384;
pub(super) const BATCH: usize = 16;
const DEADLINE: Duration = Duration::from_secs(12);
const COOLDOWN: Duration = Duration::from_secs(60);
const IDLE: Duration = Duration::from_secs(90);
const BYTES_PER_VECTOR: usize = DIMENSION * 32;

pub(super) struct Encoder {
    root: PathBuf,
    channel: Mutex<Option<mpsc::Sender<Request>>>,
}

struct Request {
    payload: Vec<u8>,
    count: usize,
    deadline: Instant,
    reply: oneshot::Sender<Option<Vec<Vec<f32>>>>,
}

struct Worker {
    child: ContainedChild,
    writer: ChildStdin,
    reader: BufReader<ChildStdout>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    vectors: Vec<Vec<f32>>,
}

// Unit fixtures should never launch the host's Python interpreter by accident.
// Opt-in model tests scope this switch to their own Tokio task.
#[cfg(test)]
tokio::task_local! {
    pub(crate) static LIVE_MODEL: ();
}

pub(super) fn configured() -> Option<&'static Encoder> {
    #[cfg(test)]
    LIVE_MODEL.try_with(|_| ()).ok()?;
    static INSTANCE: OnceLock<Option<Encoder>> = OnceLock::new();
    INSTANCE
        .get_or_init(|| {
            let path = PathBuf::from(std::env::var_os("CUEMESH_RECALL_HOME")?);
            path.is_absolute().then(|| Encoder::new(path))
        })
        .as_ref()
}

impl Encoder {
    fn new(root: PathBuf) -> Self {
        Self {
            root,
            channel: Mutex::new(None),
        }
    }

    pub(super) async fn query(&self, text: &str) -> Option<Vec<f32>> {
        self.encode("query", &[text]).await?.pop()
    }

    pub(super) async fn passages(&self, texts: &[&str]) -> Option<Vec<Vec<f32>>> {
        self.encode("passage", texts).await
    }

    async fn encode(&self, mode: &'static str, texts: &[&str]) -> Option<Vec<Vec<f32>>> {
        if texts.is_empty()
            || texts.len() > BATCH
            || texts.iter().any(|t| t.trim().is_empty() || t.len() > 8192)
        {
            return None;
        }
        let mut payload =
            serde_json::to_vec(&serde_json::json!({"mode":mode, "texts":texts})).ok()?;
        payload.push(b'\n');
        let deadline = Instant::now() + DEADLINE;
        let (reply, response) = oneshot::channel();
        {
            let mut channel = self.channel.lock().ok()?;
            if channel.as_ref().is_none_or(mpsc::Sender::is_closed) {
                let (sender, receiver) = mpsc::channel(4);
                tokio::spawn(run(self.root.clone(), receiver));
                *channel = Some(sender);
            }
            channel
                .as_ref()?
                .try_send(Request {
                    payload,
                    count: texts.len(),
                    deadline,
                    reply,
                })
                .ok()?;
        }
        timeout_at(deadline, response).await.ok()?.ok()?
    }
}

async fn run(root: PathBuf, mut requests: mpsc::Receiver<Request>) {
    let mut child: Option<Worker> = None;
    let mut retry_at = Instant::now();
    loop {
        let request = if child.is_some() {
            match timeout(IDLE, requests.recv()).await {
                Ok(value) => value,
                Err(_) => {
                    if let Some(mut worker) = child.take() {
                        let _ = worker.child.kill().await;
                    }
                    continue;
                }
            }
        } else {
            requests.recv().await
        };
        let Some(request) = request else { break };
        if request.reply.is_closed() || Instant::now() >= request.deadline {
            continue;
        }
        if Instant::now() < retry_at {
            let _ = request.reply.send(None);
            continue;
        }
        let result = timeout_at(request.deadline, async {
            if child.is_none() {
                child = Worker::start(&root);
            }
            child.as_mut()?.exchange(&request).await
        })
        .await
        .ok()
        .flatten();
        if result.is_none() {
            if let Some(mut worker) = child.take() {
                let _ = worker.child.kill().await;
            }
            retry_at = Instant::now() + COOLDOWN;
        }
        let _ = request.reply.send(result);
    }
}

impl Worker {
    fn start(root: &Path) -> Option<Self> {
        let python = root.join(if cfg!(windows) {
            "venv/Scripts/python.exe"
        } else {
            "venv/bin/python"
        });
        let mut command = Command::new(python);
        command
            .current_dir(root)
            .env_clear()
            .args(["-I", "-B", "-u", "-c", SCRIPT, "--stdio", "--model-dir"])
            .arg(root.join("model"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        for key in ["SystemRoot", "WINDIR", "TEMP", "TMP", "TMPDIR"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        let mut child = ContainedChild::spawn(&mut command).ok()?;
        if !child.is_contained() {
            return None;
        }
        let writer = child.take_stdin()?;
        let reader = BufReader::new(child.take_stdout()?);
        Some(Self {
            child,
            writer,
            reader,
        })
    }

    async fn exchange(&mut self, request: &Request) -> Option<Vec<Vec<f32>>> {
        self.writer.write_all(&request.payload).await.ok()?;
        self.writer.flush().await.ok()?;
        let mut buf = Vec::new();
        let cap = (request.count * BYTES_PER_VECTOR + 128) as u64;
        (&mut self.reader)
            .take(cap)
            .read_until(b'\n', &mut buf)
            .await
            .ok()?;
        if buf.last() != Some(&b'\n') {
            return None;
        }
        decode(&buf, request.count)
    }
}

fn decode(bytes: &[u8], count: usize) -> Option<Vec<Vec<f32>>> {
    let output: Output = serde_json::from_slice(bytes).ok()?;
    if output.vectors.len() != count
        || output.vectors.iter().any(|v| {
            v.len() != DIMENSION
                || v.iter().any(|n| !n.is_finite())
                || (v.iter().map(|x| x * x).sum::<f32>() - 1.0).abs() > 0.002
        })
    {
        return None;
    }
    Some(output.vectors)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_rejects_unsolicited_wrong_or_invalid_vectors() {
        let json = |v: Vec<f32>| serde_json::to_vec(&serde_json::json!({"vectors":[v]})).unwrap();
        assert!(decode(br#"{"error":"invalid_request"}"#, 1).is_none());
        assert!(decode(&json(vec![1.0]), 1).is_none());
        assert!(decode(&json(vec![0.0; DIMENSION]), 1).is_none());
        let mut v = vec![0.0; DIMENSION];
        v[0] = 1.0;
        assert!(decode(&json(v.clone()), 2).is_none());
        assert_eq!(decode(&json(v.clone()), 1).unwrap(), vec![v]);
    }

    #[tokio::test]
    async fn bad_inputs_do_not_spawn_and_missing_worker_fails_closed() {
        let directory = tempfile::tempdir().unwrap();
        let encoder = Encoder::new(directory.path().to_owned());
        assert!(encoder.query("  ").await.is_none());
        assert!(encoder.passages(&["text"; BATCH + 1]).await.is_none());
        assert!(encoder.channel.lock().unwrap().is_none());
        assert!(encoder.query("offline").await.is_none());
        assert!(encoder.query("no retry storm").await.is_none());
    }

    #[tokio::test]
    #[ignore = "requires CUEMESH_RECALL_HOME with the verified offline CPU runtime"]
    async fn verified_model_matches_related_passage_and_reuses_the_child() {
        let root = PathBuf::from(std::env::var_os("CUEMESH_RECALL_HOME").unwrap());
        let mut worker = Worker::start(&root).unwrap();
        let pid = worker.child.id().unwrap();
        let encoder = |mode: &str, texts: &[&str]| {
            let mut payload =
                serde_json::to_vec(&serde_json::json!({"mode":mode,"texts":texts})).unwrap();
            payload.push(b'\n');
            Request {
                payload,
                count: texts.len(),
                deadline: Instant::now() + DEADLINE,
                reply: oneshot::channel().0,
            }
        };
        let query = encoder("query", &["How can I repair a missing texture path?"]);
        let answers = encoder(
            "passage",
            &[
                "Relink missing texture files in the material editor.",
                "Create a new character skeleton.",
            ],
        );
        let q = timeout(DEADLINE, worker.exchange(&query))
            .await
            .unwrap()
            .unwrap()
            .pop()
            .unwrap();
        let vectors = timeout(DEADLINE, worker.exchange(&answers))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(worker.child.id(), Some(pid));
        worker.child.kill().await.unwrap();
        let score = |v: &Vec<f32>| v.iter().zip(&q).map(|(a, b)| a * b).sum::<f32>();
        assert!(score(&vectors[0]) > score(&vectors[1]));
    }
}
