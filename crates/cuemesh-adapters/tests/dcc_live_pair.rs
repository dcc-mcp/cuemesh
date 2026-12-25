//! Opt-in live test for a disposable Blender pair. Never contacts the default gateway.
use cuemesh_adapters::DccMcpAdapter;
use std::env;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a loopback test gateway and two explicitly supplied Blender fixtures"]
async fn verifies_registered_blender_pair_without_loading_or_calling_tools() {
    let port = env::var("CUE_TEST_GATEWAY_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let api = DccMcpAdapter::new(format!("http://127.0.0.1:{port}")).unwrap();
    let a = env::var("CUE_TEST_LOADED_INSTANCE").unwrap();
    let b = env::var("CUE_TEST_UNLOADED_INSTANCE").unwrap();
    let apid = env::var("CUE_TEST_LOADED_PID")
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let bpid = env::var("CUE_TEST_UNLOADED_PID")
        .unwrap()
        .parse::<u32>()
        .unwrap();
    assert_ne!(Uuid::parse_str(&a).unwrap(), Uuid::parse_str(&b).unwrap());
    assert_ne!(apid, bpid);
    for (id, pid, expected) in [(&a, apid, true), (&b, bpid, false)] {
        api.verify_local_instance("blender", id, pid).await.unwrap();
        let skills = api.instance_skills(id).await.unwrap();
        assert!(skills.len() > 50);
        let row = skills
            .iter()
            .find(|row| row["name"] == "blender-camera")
            .unwrap();
        assert_eq!(row["loaded"], expected);
        assert_eq!(row["available"], true);
        assert_eq!(
            api.confirm_instance_skill("blender", id, pid, "blender-camera")
                .await
                .is_ok(),
            expected
        );
        assert_eq!(skills, api.instance_skills(id).await.unwrap());
    }
    assert!(api
        .confirm_instance_skill("blender", &a, bpid, "blender-camera")
        .await
        .is_err());
}
