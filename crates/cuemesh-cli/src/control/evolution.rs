use super::*;

#[derive(Args)]
pub struct Target {
    /// Agent whose records or skills are being evaluated.
    client: String,
    #[arg(long,default_value="history",value_parser=["history","memory","skills"])]
    scope: String,
}

#[derive(Subcommand)]
pub enum Evolution {
    /// Read the active playbook and recent revisions.
    Show(Target),
    /// Compare candidates on a JSON experiment without activating them.
    Evaluate {
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        file: PathBuf,
    },
    /// Rerun the reviewed experiment and activate it only if the digest still matches.
    Promote {
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        revision: u64,
        #[arg(long)]
        digest: String,
    },
    /// Restore a retained revision. Zero restores an empty playbook.
    Rollback {
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        revision: u64,
        #[arg(long)]
        to: u64,
    },
    /// Suggest an enabled skill ID without starting a run.
    Suggest {
        client: String,
        #[arg(long)]
        prompt: String,
    },
    /// Read the active Super Agent execution/routing strategy playbook and history.
    Strategies,
    /// Preview a strategy playbook experiment (GEPA + optional DarwinX fresh check).
    EvaluateStrategy {
        #[arg(long)]
        file: PathBuf,
    },
    /// Promote a reviewed strategy playbook revision.
    PromoteStrategy {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        revision: u64,
        #[arg(long)]
        digest: String,
    },
    /// Roll back the active strategy playbook to a retained revision (0 = empty).
    RollbackStrategy {
        #[arg(long)]
        revision: u64,
        #[arg(long)]
        to: u64,
    },
    /// Match a prompt against the promoted strategy playbook without starting a run.
    SuggestStrategy {
        #[arg(long)]
        prompt: String,
    },
    /// Run failure-mode diagnosis over stored or supplied verified execution evidence.
    Diagnose {
        #[arg(long)]
        file: Option<PathBuf>,
    },
    /// Inspect the failure-driven Curriculum regression suite and train/holdout/fresh splits.
    Curriculum,
    /// Ingest verified execution evidence into the Curriculum regression suite.
    IngestCurriculum {
        #[arg(long)]
        file: Option<PathBuf>,
    },
    /// Inspect the OPRO score-ordered instruction optimization trajectory.
    Opro {
        #[arg(long, default_value_t = 8)]
        top_k: usize,
    },
    /// Screen candidate matrices with RRSI early pruning (exact fallback for small suites).
    ScreenRrsi {
        #[arg(long)]
        file: PathBuf,
    },
    /// Re-verify a candidate playbook on a disjoint fresh sample split with DarwinX.
    VerifyFresh {
        #[arg(long)]
        file: PathBuf,
    },
}

fn experiment(file: PathBuf) -> Result<Value> {
    read_experiment(file, 262_144)
}

fn read_experiment(file: PathBuf, max: usize) -> Result<Value> {
    use std::io::Read;
    let mut bytes = Vec::new();
    fs::File::open(file)?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > max {
        return Err("evolution payload exceeds the route limit".into());
    }
    Ok(serde_json::from_slice(&bytes)?)
}

/// Reserve room for the `{"digest":...,"experiment":...}` envelope plus the
/// digest string so a payload that previews cleanly still promotes cleanly.
fn promotion_experiment(file: PathBuf) -> Result<Value> {
    read_experiment(file, 262_144 - 512)
}

/// Legacy context-scoped routes cap requests at 128 KiB.
fn legacy_experiment(file: PathBuf) -> Result<Value> {
    read_experiment(file, 128 * 1024)
}

/// Check the final serialized body against the destination route limit.
fn checked_body(body: &Value, max: usize) -> Result<Value> {
    let serialized = serde_json::to_vec(body)?;
    if serialized.len() > max {
        return Err("evolution request exceeds the destination route limit".into());
    }
    Ok(body.clone())
}

impl Evolution {
    pub fn operation(self) -> Result<Operation> {
        match self {
            Self::Show(target) => {
                let mut op = Operation::get(&["contexts", &target.client, "evolution"]);
                op.scope = Some(target.scope);
                Ok(op)
            }
            Self::Evaluate { target, file } => {
                let body = legacy_experiment(file)?;
                let mut op = Operation::post(
                    &["contexts", &target.client, "evolution", "evaluate"],
                    checked_body(&body, 128 * 1024)?,
                );
                op.scope = Some(target.scope);
                Ok(op)
            }
            Self::Promote {
                target,
                file,
                revision,
                digest,
            } => {
                let body = json!({"digest": digest, "experiment": legacy_experiment(file)?});
                let mut op = Operation::post(
                    &["contexts", &target.client, "evolution", "promote"],
                    checked_body(&body, 128 * 1024)?,
                );
                op.scope = Some(target.scope);
                op.revision = Some(revision);
                Ok(op)
            }
            Self::Rollback {
                target,
                revision,
                to,
            } => {
                let mut op = Operation::post(
                    &["contexts", &target.client, "evolution", "rollback"],
                    json!({"revision": to}),
                );
                op.scope = Some(target.scope);
                op.revision = Some(revision);
                Ok(op)
            }
            Self::Suggest { client, prompt } => {
                let mut op = Operation::post(
                    &["contexts", &client, "evolution", "suggest"],
                    json!({"q": prompt}),
                );
                op.scope = Some("skills".into());
                Ok(op)
            }
            Self::Strategies => Ok(Operation::get(&["evolution", "strategies"])),
            Self::EvaluateStrategy { file } => Ok(Operation::post(
                &["evolution", "strategies", "evaluate"],
                experiment(file)?,
            )),
            Self::PromoteStrategy {
                file,
                revision,
                digest,
            } => {
                let body = json!({"digest": digest, "experiment": promotion_experiment(file)?});
                let mut op = Operation::post(
                    &["evolution", "strategies", "promote"],
                    checked_body(&body, 256 * 1024)?,
                );
                op.revision = Some(revision);
                Ok(op)
            }
            Self::RollbackStrategy { revision, to } => {
                let mut op = Operation::post(
                    &["evolution", "strategies", "rollback"],
                    json!({"revision": to}),
                );
                op.revision = Some(revision);
                Ok(op)
            }
            Self::SuggestStrategy { prompt } => Ok(Operation::post(
                &["evolution", "strategies", "suggest"],
                json!({"q": prompt}),
            )),
            Self::Diagnose { file } => {
                let body = match file {
                    Some(path) => experiment(path)?,
                    None => json!({}),
                };
                Ok(Operation::post(&["evolution", "diagnose"], body))
            }
            Self::Curriculum => Ok(Operation::get(&["evolution", "curriculum"])),
            Self::IngestCurriculum { file } => {
                let body = match file {
                    Some(path) => experiment(path)?,
                    None => json!({}),
                };
                Ok(Operation::post(&["evolution", "curriculum", "ingest"], body))
            }
            Self::Opro { top_k } => {
                let mut op = Operation::get(&["evolution", "opro"]);
                op.query_pairs.push(("topK".into(), top_k.to_string()));
                Ok(op)
            }
            Self::ScreenRrsi { file } => Ok(Operation::post(
                &["evolution", "rrsi", "screen"],
                experiment(file)?,
            )),
            Self::VerifyFresh { file } => Ok(Operation::post(
                &["evolution", "darwinx", "verify"],
                experiment(file)?,
            )),
        }
    }
}
