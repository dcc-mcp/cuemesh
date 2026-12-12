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
}

fn experiment(file: PathBuf) -> Result<Value> {
    use std::io::Read;
    let mut bytes = Vec::new();
    fs::File::open(file)?.take(131073).read_to_end(&mut bytes)?;
    if bytes.len() > 131072 {
        return Err("evolution experiment exceeds 128 KiB".into());
    }
    Ok(serde_json::from_slice(&bytes)?)
}

impl Evolution {
    pub fn operation(self) -> Result<Operation> {
        let (target, action, body, revision) = match self {
            Self::Show(target) => (target, "", None, None),
            Self::Evaluate { target, file } => (target, "evaluate", Some(experiment(file)?), None),
            Self::Promote {
                target,
                file,
                revision,
                digest,
            } => (
                target,
                "promote",
                Some(json!({"digest":digest,"experiment":experiment(file)?})),
                Some(revision),
            ),
            Self::Rollback {
                target,
                revision,
                to,
            } => (
                target,
                "rollback",
                Some(json!({"revision":to})),
                Some(revision),
            ),
            Self::Suggest { client, prompt } => (
                Target {
                    client,
                    scope: "skills".into(),
                },
                "suggest",
                Some(json!({"q":prompt})),
                None,
            ),
        };
        let mut op = if let Some(body) = body {
            Operation::post(&["contexts", &target.client, "evolution", action], body)
        } else {
            Operation::get(&["contexts", &target.client, "evolution"])
        };
        op.scope = Some(target.scope);
        op.revision = revision;
        Ok(op)
    }
}
