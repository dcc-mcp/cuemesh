//! Re-evaluate against live, authorized records. No transcript, user query or
//! expected answer is persisted with the accepted vocabulary.
use super::*;
use crate::local_recall::Mode;
use cuemesh_evolution::{refine, Budget, Edit, Evaluator, Rank, Report, Sample, SearchError};
use std::collections::BTreeSet;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Example {
    pub(super) q: String,
    correction: Option<String>,
    context_id: Option<String>,
    pub(super) target: Reference,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Experiment {
    pub(super) training: Vec<Example>,
    pub(super) holdout: Vec<Example>,
    #[serde(default)]
    edits: Vec<Edit>,
    #[serde(default)]
    budget: Budget,
}

#[derive(Serialize)]
pub(super) struct Review {
    revision: i64,
    pub(super) digest: String,
    pub(super) report: Report,
}

struct Retrieval<'a> {
    recall: Recall<'a>,
    examples: Vec<(&'a Example, SearchQuery)>,
}

impl Experiment {
    fn validate(&self, access: &Access) -> Result<(), ServerError> {
        let count = self.training.len() + self.holdout.len();
        if !(2..=96).contains(&count) || self.training.is_empty() || self.holdout.is_empty() {
            return Err(ServerError::InvalidRequest(
                "supply training and holdout cases (up to 96)".into(),
            ));
        }
        let mut training_targets = BTreeSet::new();
        for (i, row) in self.training.iter().chain(&self.holdout).enumerate() {
            let target = &row.target;
            let memory = access.domain == Domain::Memory;
            if target.client_id != access.client
                || memory != (target.kind == Kind::Memory)
                || target.kind == Kind::Plan
                || row
                    .context_id
                    .as_ref()
                    .is_some_and(|id| *id != target.context_id)
                || !safe_text(&row.q)
                || row.q.len() > 256
                || row.q.chars().any(char::is_control)
                || !row.q.chars().any(char::is_alphanumeric)
                || !valid_id(&target.context_id)
                || !valid_id(&target.record_id)
                || (access.domain == Domain::Skills
                    && (target.kind != Kind::Run
                        || row.correction.is_some()
                        || row.context_id.is_some()))
            {
                return Err(ServerError::InvalidRequest(
                    "invalid recall label or scope".into(),
                ));
            }
            let identity = (&target.context_id, &target.record_id);
            if i < self.training.len() {
                training_targets.insert(identity);
            } else if training_targets.contains(&identity) || row.correction.is_some() {
                return Err(ServerError::InvalidRequest(
                    "holdout must use independent records".into(),
                ));
            }
        }
        Ok(())
    }
}

impl<'a> Retrieval<'a> {
    fn new(
        access: &'a Access,
        experiment: &'a Experiment,
        corpus: Corpus,
    ) -> Result<Self, ServerError> {
        let mut examples = Vec::new();
        for row in experiment.training.iter().chain(&experiment.holdout) {
            let query = SearchQuery {
                q: row.q.clone(),
                retrieval: Mode::Auto,
                scope: corpus,
                client_id: Some(access.client.clone()),
                context_id: row.context_id.clone(),
                limit: Some(5),
            };
            Recall::validate(&query)?;
            examples.push((row, query));
        }
        Ok(Self {
            recall: Recall(&access.state),
            examples,
        })
    }

    // Bind approval to the same bounded, redacted views a caller may read.
    // Re-reading them after replay catches changes across encoder awaits.
    async fn fingerprint(&self) -> Result<String, ServerError> {
        let mut evidence = Sha256::new();
        for (row, _) in &self.examples {
            let detail = self
                .recall
                .read(ReadRequest {
                    reference: row.target.clone(),
                    seq: None,
                })
                .await?;
            evidence.update(Sha256::digest(serde_json::to_vec(&detail)?));
        }
        Ok(hex::encode(evidence.finalize()))
    }
}

impl Experiment {
    fn proposals(
        &self,
        base: &Playbook,
        choices: Option<&[Option<String>]>,
    ) -> Result<Vec<Edit>, ServerError> {
        let mut edits = self.edits.clone();
        let mut groups = BTreeMap::<String, Vec<&str>>::new();
        for (i, row) in self.training.iter().enumerate() {
            if let Some(term) = choices
                .and_then(|ids| ids[i].as_ref())
                .or(row.correction.as_ref())
            {
                groups.entry(term.clone()).or_default().push(&row.q);
            }
        }
        for (alternative, queries) in groups {
            let Some(trigger) = cuemesh_evolution::shared_phrase(&queries) else {
                if choices.is_some() {
                    continue;
                }
                return Err(ServerError::InvalidRequest(
                    "each correction needs two distinct queries with one shared phrase".into(),
                ));
            };
            let proposal = match base.rules().iter().find(|r| r.trigger == trigger) {
                Some(rule) => Edit::Replace {
                    id: rule.id.clone(),
                    trigger,
                    alternative,
                },
                None => Edit::Add {
                    id: format!(
                        "term-{}",
                        hex::encode(&Sha256::digest(trigger.as_bytes())[..12])
                    ),
                    trigger,
                    alternative,
                },
            };
            edits.push(proposal);
        }
        Ok(edits)
    }
}

impl Evaluator for Retrieval<'_> {
    type Error = ServerError;
    async fn evaluate(&self, id: usize, alternative: Option<&str>) -> Result<Rank, Self::Error> {
        let (row, query) = &self.examples[id];
        let result = self
            .recall
            .retrieve(
                query,
                query.q.trim(),
                5,
                retrieval::Policy::Replay(alternative),
            )
            .await?;
        if result["retrieval"]["lexicalPending"] == true {
            return Err(incomplete());
        }
        let items = result["items"].as_array().ok_or_else(incomplete)?;
        let expected = serde_json::to_value(&row.target)?;
        Ok(
            match items.iter().position(|hit| hit["reference"] == expected) {
                Some(0) => Rank::First,
                Some(_) => Rank::Top5,
                None => Rank::Miss,
            },
        )
    }
}

pub(super) async fn evaluate(
    access: &Access,
    revision: i64,
    base: &Playbook,
    experiment: &Experiment,
) -> Result<Review, ServerError> {
    let _permit = access
        .state
        .recall_experiment
        .try_lock()
        .map_err(|_| conflict("a recall experiment is already running for this account"))?;
    experiment.validate(access)?;
    let (report, fingerprint) = timeout(Duration::from_secs(25), async {
        match access.domain {
            Domain::Skills => {
                let evaluator = skills::Selections::load(access, experiment).await?;
                // Verify and hash the original prompts. Compare only the visible
                // words so changing an ID cannot create an independent holdout.
                let mut projected = experiment.clone();
                for row in projected.training.iter_mut().chain(&mut projected.holdout) {
                    row.q = skills::matching_text(&row.q);
                }
                let edits = projected.proposals(base, Some(&evaluator.labels))?;
                evaluator.validate(&edits)?;
                let report = run(base, &projected, &edits, &evaluator).await?;
                let latest = skills::Selections::load(access, experiment).await?;
                if evaluator != latest {
                    return Err(conflict("skill selections changed during replay"));
                }
                Ok((report, digest(&json!(&evaluator.labels))))
            }
            domain => {
                let corpus = if domain == Domain::Memory {
                    Corpus::Memory
                } else {
                    Corpus::History
                };
                let evidence = Retrieval::new(access, experiment, corpus)?;
                let edits = experiment.proposals(base, None)?;
                if edits
                    .iter()
                    .filter_map(Edit::terms)
                    .any(|(_, term)| !term.chars().all(|c| c.is_alphabetic() || c == ' '))
                {
                    return Err(ServerError::InvalidRequest(
                        "recall alternatives must be literal words".into(),
                    ));
                }
                let before = evidence.fingerprint().await?;
                let report = run(base, experiment, &edits, &evidence).await?;
                if before != evidence.fingerprint().await? {
                    return Err(conflict("recall evidence changed during replay"));
                }
                Ok((report, before))
            }
        }
    })
    .await
    .map_err(|_| ServerError::Timeout("evolution experiment".into()))??;
    let payload = serde_json::to_vec(&(
        &access.state.account_id,
        &access.key,
        revision,
        base,
        experiment,
        fingerprint,
        &report,
    ))?;
    let digest = hex::encode(Sha256::digest(payload));
    Ok(Review {
        revision,
        digest,
        report,
    })
}

async fn run(
    base: &Playbook,
    experiment: &Experiment,
    edits: &[Edit],
    evaluator: &impl Evaluator<Error = ServerError>,
) -> Result<Report, ServerError> {
    for edit in edits {
        let valid = edit
            .terms()
            .is_none_or(|(trigger, alternative)| safe_text(trigger) && safe_text(alternative));
        if !valid || !safe_text(edit.id()) {
            return Err(ServerError::InvalidRequest(
                "invalid vocabulary edit".into(),
            ));
        }
    }
    let samples = experiment
        .training
        .iter()
        .map(|row| Sample::training(&row.q))
        .chain(experiment.holdout.iter().map(|row| Sample::holdout(&row.q)))
        .collect::<Vec<_>>();
    refine(base, &samples, edits, experiment.budget, evaluator)
        .await
        .map_err(|error| match error {
            SearchError::Evaluation(inner) => inner,
            error => ServerError::InvalidRequest(error.to_string()),
        })
}
