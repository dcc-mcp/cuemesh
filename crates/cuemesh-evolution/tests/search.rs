use cuemesh_evolution::{refine, Budget, Decision, Edit, Evaluator, Playbook, Rank, Sample};

struct Fixture;
impl Evaluator for Fixture {
    type Error = &'static str;

    async fn evaluate(&self, id: usize, alternative: Option<&str>) -> Result<Rank, Self::Error> {
        Ok(match (id, alternative) {
            (0 | 3, Some("black frame")) | (1 | 4, Some("missing texture")) => Rank::First,
            (2 | 5, None) => Rank::First,
            _ => Rank::Miss,
        })
    }
}

fn add(trigger: &str, term: &str) -> Edit {
    Edit::Add {
        id: trigger.replace(' ', "_"),
        trigger: trigger.into(),
        alternative: term.into(),
    }
}

#[tokio::test]
async fn two_rounds_learn_complementary_rules_and_confirm_once_on_separate_cases() {
    let samples = [
        Sample::training("blackout"),
        Sample::training("texture"),
        Sample::training("control"),
        Sample::holdout("another blackout"),
        Sample::holdout("broken texture"),
        Sample::holdout("other control"),
    ];
    let edits = [
        add("blackout", "black frame"),
        add("texture", "missing texture"),
        add("control", "wrong"),
    ];
    let result = refine(
        &Playbook::default(),
        &samples,
        &edits,
        Budget::default(),
        &Fixture,
    )
    .await
    .unwrap();
    assert_eq!(result.decision, Decision::Improved);
    assert_eq!(result.rounds.len(), 2);
    assert_eq!(result.training.before.top5, 1);
    assert_eq!(result.training.after.top5, 3);
    assert_eq!(result.holdout.as_ref().unwrap().after.top1, 3);
    assert_eq!(result.candidate.rules().len(), 2);
    assert_eq!(result.candidate.alternative("control"), None);
    // Six baseline probes plus two fixes on each split. Unchanged controls
    // and the second edit's earlier probe are reused within the experiment.
    assert_eq!(result.evaluations, 10);
}

#[tokio::test]
async fn an_unverified_gain_cannot_be_published() {
    let samples = [Sample::training("blackout"), Sample::holdout("control")];
    let edits = [add("blackout", "black frame")];
    let base = Playbook::default();
    let report = refine(&base, &samples, &edits, Budget::default(), &Fixture)
        .await
        .unwrap();
    assert_eq!(report.decision, Decision::HoldoutRejected);
    assert_eq!(report.holdout.unwrap().after.top5, 0);
    let limited = Budget {
        rounds: 1,
        max_evaluations: 2,
        ..Budget::default()
    };
    assert!(matches!(
        refine(&base, &samples, &edits, limited, &Fixture).await,
        Err(cuemesh_evolution::SearchError::Exhausted)
    ));
    let duplicate = [Sample::training("blackout"), Sample::holdout(" BLACKOUT ")];
    assert!(matches!(
        refine(&base, &duplicate, &edits, Budget::default(), &Fixture).await,
        Err(cuemesh_evolution::SearchError::Samples)
    ));
}

#[tokio::test]
async fn a_specialist_can_beat_the_greedy_winner_in_the_next_round() {
    struct Coverage;
    impl Evaluator for Coverage {
        type Error = ();
        async fn evaluate(
            &self,
            id: usize,
            alternative: Option<&str>,
        ) -> Result<Rank, Self::Error> {
            Ok(match (id, alternative) {
                (0 | 1 | 3, Some("general" | "oranges")) | (2 | 4, Some("plums")) => Rank::First,
                _ => Rank::Miss,
            })
        }
    }
    let samples = [
        Sample::training("fruit orange"),
        Sample::training("fruit orange harvest"),
        Sample::training("fruit plum"),
        Sample::holdout("more fruit orange"),
        Sample::holdout("more fruit plum"),
    ];
    let edits = [
        add("fruit", "general"),
        Edit::Add {
            id: "special".into(),
            trigger: "fruit".into(),
            alternative: "plums".into(),
        },
        add("orange", "oranges"),
    ];
    let greedy = refine(
        &Playbook::default(),
        &samples,
        &edits,
        Budget {
            width: 1,
            ..Budget::default()
        },
        &Coverage,
    )
    .await
    .unwrap();
    assert_eq!(greedy.training.after.top1, 2);
    let result = refine(
        &Playbook::default(),
        &samples,
        &edits,
        Budget {
            width: 2,
            ..Budget::default()
        },
        &Coverage,
    )
    .await
    .unwrap();
    assert_eq!(result.training.after.top1, 3);
    assert_eq!(result.holdout.unwrap().after.top1, 2);
    assert_eq!(result.candidate.alternative("fruit plum"), Some("plums"));
    assert_eq!(result.rounds.len(), 2);
    // Three baseline probes, eight distinct edits by query, four holdout
    // probes. The new combination is scored entirely from the replay cache.
    assert_eq!(result.evaluations, 15);
}

#[tokio::test]
async fn a_candidate_that_repairs_a_miss_but_loses_a_control_is_vetoed() {
    let rows = [
        Sample::training("blackout"),
        Sample::training("other"),
        Sample::training("old blackout"),
        Sample::holdout("new blackout"),
    ];
    let report = refine(
        &Playbook::default(),
        &rows,
        &[add("blackout", "black frame")],
        Budget::default(),
        &Fixture,
    )
    .await
    .unwrap();
    assert_eq!(report.decision, Decision::NoImprovement);
    assert!(report.holdout.is_none());
    assert_eq!(report.candidate, Playbook::default());
}

#[tokio::test]
async fn order_does_not_decide_a_tie_or_leak_the_holdout() {
    let rows = [
        Sample::training("blackout"),
        Sample::training("texture"),
        Sample::training("control"),
        Sample::holdout("later blackout"),
    ];
    let mut proposals = [
        add("blackout", "black frame"),
        add("texture", "missing texture"),
    ];
    for _ in 0..2 {
        let report = refine(
            &Playbook::default(),
            &rows,
            &proposals,
            Budget {
                rounds: 1,
                ..Budget::default()
            },
            &Fixture,
        )
        .await
        .unwrap();
        assert_eq!(report.rounds[0].edit_id, "blackout");
        assert_eq!(report.decision, Decision::Improved);
        proposals.reverse();
    }
}

#[tokio::test]
async fn maximum_bounded_search_keeps_the_complete_independent_comparison() {
    struct Many;
    impl Evaluator for Many {
        type Error = ();
        async fn evaluate(&self, _: usize, alternative: Option<&str>) -> Result<Rank, Self::Error> {
            Ok(if alternative.is_some() {
                Rank::First
            } else {
                Rank::Miss
            })
        }
    }
    let terms: Vec<_> = (0..32)
        .map(|i| format!("topic{}{}", (b'a' + i / 8) as char, (b'a' + i % 8) as char))
        .collect();
    let edits: Vec<_> = terms.iter().map(|s| add(s, "translated")).collect();
    let queries: Vec<_> = ["review", "check", "inspect"]
        .into_iter()
        .flat_map(|prefix| terms.iter().map(move |s| format!("{prefix} {s}")))
        .collect();
    let rows: Vec<_> = queries
        .iter()
        .enumerate()
        .map(|(i, q)| {
            if i < 64 {
                Sample::training(q)
            } else {
                Sample::holdout(q)
            }
        })
        .collect();
    let report = refine(
        &Playbook::default(),
        &rows,
        &edits,
        Budget {
            width: 4,
            rounds: 32,
            max_evaluations: 192,
        },
        &Many,
    )
    .await
    .unwrap();
    assert_eq!(report.rounds.len(), 32);
    assert_eq!(report.evaluations, 192);
    assert_eq!(report.evidence.len(), 96);
    assert_eq!(report.holdout.unwrap().after.top1, 32);
}

#[tokio::test]
async fn no_partial_comparison_when_an_evaluator_fails() {
    struct Unavailable;
    impl Evaluator for Unavailable {
        type Error = &'static str;
        async fn evaluate(&self, _: usize, _: Option<&str>) -> Result<Rank, Self::Error> {
            Err("no evidence")
        }
    }
    let rows = [Sample::training("blackout"), Sample::holdout("holdout")];
    let result = refine(
        &Playbook::default(),
        &rows,
        &[add("blackout", "black frame")],
        Budget::default(),
        &Unavailable,
    )
    .await;
    assert!(matches!(
        result,
        Err(cuemesh_evolution::SearchError::Evaluation("no evidence"))
    ));
}
