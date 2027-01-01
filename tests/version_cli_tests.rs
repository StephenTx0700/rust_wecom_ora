use std::process::Command;

#[test]
fn version_is_inert_and_machine_readable() {
    let temp = tempfile::tempdir().unwrap();
    let exe = env!("CARGO_BIN_EXE_wecom-orca-bridge");
    for args in [vec!["--version", "--json"], vec!["--version"], vec!["-V"]] {
        let out = Command::new(exe).args(&args).current_dir(temp.path()).output().unwrap();
        assert!(out.status.success());
        assert!(out.stderr.is_empty());
        let stdout = String::from_utf8(out.stdout).unwrap();
        if args.len() == 2 {
            let metadata: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
            assert_eq!(metadata["name"], env!("CARGO_PKG_NAME"));
            assert_eq!(metadata["version"], env!("CARGO_PKG_VERSION"));
            assert_eq!(metadata["git_sha"], env!("BUILD_GIT_SHA"));
            let provenance = &metadata["provenance"];
            assert_eq!(provenance, &wecom_orca_bridge::provenance::build_provenance());
            assert_eq!(provenance["product"], "wecom-orca");
            assert_eq!(provenance["git_sha_full"], env!("BUILD_GIT_SHA_FULL"));
            assert_eq!(provenance["target"], env!("BUILD_TARGET"));
            assert_eq!(provenance["activation_required"], false);
            assert_eq!(provenance["verification"], "self_reported");
        } else {
            assert!(stdout.contains(env!("CARGO_PKG_VERSION")));
            assert!(stdout.contains(env!("BUILD_GIT_SHA")));
        }
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
    }
    let invalid = Command::new(exe).args(["--version", "--invalid"])
        .current_dir(temp.path()).output().unwrap();
    assert!(!invalid.status.success());
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}
