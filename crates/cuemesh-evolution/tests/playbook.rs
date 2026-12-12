use cuemesh_evolution::{Edit, Playbook};

fn term(id: &str, trigger: &str, alternative: &str) -> Edit {
    Edit::Add {
        id: id.into(),
        trigger: trigger.into(),
        alternative: alternative.into(),
    }
}

#[test]
fn invalid_edits_fail_atomically_and_identifiers_bypass_the_policy() {
    let book = Playbook::default()
        .apply(&[
            term("main", "glass", "玻璃"),
            term("mat", "opaque glass", "磨砂玻璃"),
        ])
        .unwrap();
    assert_eq!(book.alternative("Opaque Glass material"), Some("磨砂玻璃"));
    for q in [
        "hourglass",
        "glass RCPT-123",
        "run_glass",
        "glass １２３",
        "/tmp/glass",
        "glass@example.org",
    ] {
        assert_eq!(book.alternative(q), None, "{q}");
    }
    for bad in [
        term("main", "other", "collision"),
        term("other", "Glass", "duplicate"),
        term("same", "glassware", "GLASSWARE"),
        term("empty", "  ", "invalid"),
        term("unsafe", "trigger", "test\nquery"),
        term("long", "trigger", &"a".repeat(97)),
        Edit::Remove {
            id: "unknown".into(),
        },
    ] {
        assert!(book
            .apply(&[Edit::Remove { id: "mat".into() }, bad])
            .is_err());
    }
    assert_eq!(book.rules().len(), 2);
    let many: Vec<_> = (0..33)
        .map(|i| {
            term(
                &format!("glass-{i}"),
                &format!("glass{}", "s".repeat(i)),
                "玻璃",
            )
        })
        .collect();
    assert!(Playbook::default().apply(&many).is_err());
    assert_eq!(
        Playbook::default()
            .apply(&many[..32])
            .unwrap()
            .rules()
            .len(),
        32
    );
}

#[test]
fn proposed_vocabulary_uses_only_the_shared_phrase_and_handles_ambiguity() {
    use cuemesh_evolution::shared_phrase;
    assert_eq!(
        shared_phrase(&["check Broken Texture", "broken texture path"]).as_deref(),
        Some("broken texture")
    );
    assert_eq!(
        shared_phrase(&["A 绿幕反色 今天", "绿幕反色是什么", "最后的绿幕反色"]).as_deref(),
        Some("绿幕反色")
    );
    assert_eq!(shared_phrase(&["texture", "contexture"]), None);
    assert_eq!(shared_phrase(&["one target", "a different subject"]), None);
    assert_eq!(shared_phrase(&["one sample"]), None);
    assert_eq!(shared_phrase(&["ab left cd", "ab right cd"]), None);
}

#[test]
fn edits_create_an_isolated_candidate_and_leave_the_parent_unchanged() {
    let base = Playbook::default();
    let draft = base
        .apply(&[Edit::Add {
            id: "texture".into(),
            trigger: "贴图路径".into(),
            alternative: "texture path".into(),
        }])
        .unwrap();
    assert_eq!(base.alternative("找回贴图路径"), None);
    assert_eq!(draft.alternative("找回贴图路径"), Some("texture path"));
    let revised = draft
        .apply(&[Edit::Replace {
            id: "texture".into(),
            trigger: "贴图路径".into(),
            alternative: "missing textures".into(),
        }])
        .unwrap();
    assert_eq!(
        revised.alternative("找回贴图路径"),
        Some("missing textures")
    );
    assert_eq!(draft.alternative("找回贴图路径"), Some("texture path"));
    let restored = revised
        .apply(&[Edit::Remove {
            id: "texture".into(),
        }])
        .unwrap();
    assert_eq!(restored, base);
}
