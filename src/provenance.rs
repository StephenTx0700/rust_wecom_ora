//! Build-time source identity and license declaration. No activation, network,
//! hardware identifiers or user data are involved. Identity is self-reported
//! unless independently verified against a trusted signed release manifest.

use serde_json::{json, Value};

pub fn build_provenance() -> Value {
    let version = env!("CARGO_PKG_VERSION");
    let commit = env!("BUILD_GIT_SHA_FULL");
    let target = env!("BUILD_TARGET");
    let channel = env!("BUILD_CHANNEL");
    let profile = env!("BUILD_PROFILE");
    let state = env!("BUILD_SOURCE_STATE");
    json!({
        "schema": 1,
        "product": "wecom-orca",
        "version": version,
        "git_sha_full": commit,
        "target": target,
        "channel": channel,
        "profile": profile,
        "source_state": state,
        "source_id": format!("wecom-orca/{version}/{commit}/{target}/{channel}/{profile}/{state}"),
        "repository": "https://github.com/StephenTx0700/wecom_orca",
        "license": "PolyForm-Noncommercial-1.0.0",
        "edition": "public",
        "activation_required": false,
        "verification": "self_reported",
    })
}
