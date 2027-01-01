use futures_util::future::BoxFuture;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use wecom_orca_bridge::media::{
    fetch_remote_file_with_transport, parse_remote_probe_output, probe_remote_host_with_transport,
    sync_inbound_attachments_to_remote_with_transport, RemoteInboundOutcome,
};
use wecom_orca_bridge::transport::RemoteTransport;
use wecom_orca_bridge::types::{MediaKind, SavedAttachment};

#[derive(Default)]
struct MockTransportState {
    ssh_calls: Vec<Vec<String>>,
    scp_calls: Vec<Vec<String>>,
    ssh_replies: VecDeque<Result<String, String>>,
    scp_replies: VecDeque<Result<(), String>>,
}

#[derive(Clone, Default)]
struct MockRemoteTransport {
    state: Arc<Mutex<MockTransportState>>,
}

impl MockRemoteTransport {
    fn push_ssh(&self, reply: Result<String, String>) {
        self.state.lock().unwrap().ssh_replies.push_back(reply);
    }

    fn push_scp(&self, reply: Result<(), String>) {
        self.state.lock().unwrap().scp_replies.push_back(reply);
    }

    fn ssh_calls(&self) -> Vec<Vec<String>> {
        self.state.lock().unwrap().ssh_calls.clone()
    }

    fn scp_calls(&self) -> Vec<Vec<String>> {
        self.state.lock().unwrap().scp_calls.clone()
    }
}

impl RemoteTransport for MockRemoteTransport {
    fn run_ssh<'a>(
        &'a self,
        args: &'a [String],
        _timeout_secs: u64,
        _capture_stdout: bool,
    ) -> BoxFuture<'a, Result<String, String>> {
        let args = args.to_vec();
        let reply = {
            let mut st = self.state.lock().unwrap();
            st.ssh_calls.push(args);
            st.ssh_replies
                .pop_front()
                .unwrap_or_else(|| Err("unexpected ssh call".to_string()))
        };
        Box::pin(async move { reply })
    }

    fn run_scp<'a>(
        &'a self,
        args: &'a [String],
        _timeout_secs: u64,
    ) -> BoxFuture<'a, Result<(), String>> {
        let args = args.to_vec();
        let reply = {
            let mut st = self.state.lock().unwrap();
            st.scp_calls.push(args);
            st.scp_replies
                .pop_front()
                .unwrap_or_else(|| Err("unexpected scp call".to_string()))
        };
        Box::pin(async move { reply })
    }
}

fn make_temp_attachment(dir: &tempfile::TempDir, name: &str, bytes: &[u8], mime: &str) -> SavedAttachment {
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).unwrap();
    SavedAttachment {
        kind: MediaKind::File,
        file_name: name.to_string(),
        local_path: path,
        mime_type: mime.to_string(),
        size_bytes: bytes.len() as u64,
        sha256_or_md5: None,
        inline_data_uri: None,
    }
}

#[tokio::test]
async fn sync_inbound_ipv6_uses_unbracketed_ssh_and_bracketed_scp() {
    let dir = tempfile::tempdir().unwrap();
    let att = make_temp_attachment(&dir, "report.txt", b"hello remote", "text/plain");
    let mock = MockRemoteTransport::default();
    mock.push_ssh(Ok("/tmp/wecom-bridge-inbox-1000\n".to_string()));
    mock.push_scp(Ok(()));

    let results = sync_inbound_attachments_to_remote_with_transport(
        "dev@[::1]:2222",
        &[att],
        0,
        Arc::new(mock.clone()),
    )
    .await;

    assert_eq!(results.len(), 1);
    match &results[0].outcome {
        RemoteInboundOutcome::Synced { remote_path } => {
            assert!(remote_path.starts_with("/tmp/wecom-bridge-inbox-1000/"));
            assert!(remote_path.ends_with("report.txt"));
        }
        other => panic!("expected Synced, got {other:?}"),
    }

    let ssh_calls = mock.ssh_calls();
    assert_eq!(ssh_calls.len(), 1);
    assert!(ssh_calls[0].windows(2).any(|w| w == ["-p", "2222"]));
    assert!(ssh_calls[0].iter().any(|a| a == "dev@::1"));
    assert!(!ssh_calls[0].iter().any(|a| a == "dev@[::1]"));

    let scp_calls = mock.scp_calls();
    assert_eq!(scp_calls.len(), 1);
    assert!(scp_calls[0].windows(2).any(|w| w == ["-P", "2222"]));
    assert!(scp_calls[0]
        .iter()
        .any(|a| a.starts_with("dev@[::1]:/tmp/wecom-bridge-inbox-1000/")));
}

#[tokio::test]
async fn sync_inbound_inlines_small_text_and_scrubs_local_paths_on_scp_failure() {
    let dir = tempfile::tempdir().unwrap();
    let att = make_temp_attachment(&dir, "notes.md", b"fallback body", "text/markdown");
    let local_str = att.local_path.to_string_lossy().to_string();
    let mock = MockRemoteTransport::default();
    mock.push_ssh(Ok("/tmp/wecom-bridge-inbox-1000\n".to_string()));
    mock.push_scp(Err(format!("scp 失败: cannot read {local_str} or /Users/alice/secret.txt")));

    let results = sync_inbound_attachments_to_remote_with_transport(
        "dev@example.internal",
        &[att],
        0,
        Arc::new(mock),
    )
    .await;

    assert_eq!(results.len(), 1);
    match &results[0].outcome {
        RemoteInboundOutcome::Inlined { content, reason } => {
            assert_eq!(content, "fallback body");
            assert!(!reason.contains(&local_str));
            assert!(!reason.contains("/Users/alice"));
            assert!(reason.contains("<local>"));
        }
        other => panic!("expected Inlined, got {other:?}"),
    }
}

#[tokio::test]
async fn sync_inbound_rejects_invalid_prepared_root_and_falls_back_for_binary() {
    let dir = tempfile::tempdir().unwrap();
    let att = make_temp_attachment(&dir, "blob.bin", &[0, 1, 2, 3], "application/octet-stream");
    let mock = MockRemoteTransport::default();
    mock.push_ssh(Ok("/etc\n".to_string()));

    let results = sync_inbound_attachments_to_remote_with_transport(
        "dev@example.internal",
        &[att],
        0,
        Arc::new(mock.clone()),
    )
    .await;

    assert!(mock.scp_calls().is_empty());
    assert!(matches!(
        &results[0].outcome,
        RemoteInboundOutcome::Failed { .. }
    ));
}

#[tokio::test]
async fn fetch_remote_file_blocks_sensitive_paths_before_scp() {
    let mock = MockRemoteTransport::default();
    let res = fetch_remote_file_with_transport(
        "dev@example.internal",
        "/home/dev/.ssh/id_rsa",
        1024,
        Arc::new(mock.clone()),
    )
    .await;

    assert!(res.is_err());
    assert!(mock.scp_calls().is_empty());
}

#[test]
fn parse_remote_probe_output_ignores_motd_banner() {
    let stdout = "Welcome to Ubuntu!\nLast login: Mon\nuid=1001\nstate=ok\nmode=700\nowner=1001\n";
    let parsed = parse_remote_probe_output(stdout);
    assert_eq!(parsed, Some((1001, "ok".to_string(), "700".to_string())));
}

#[tokio::test]
async fn probe_remote_host_reports_ipv6_ok_and_permission_errors() {
    let mock = MockRemoteTransport::default();
    mock.push_ssh(Ok("uid=1000\nstate=ok\nmode=700\nowner=1000\n".to_string()));
    let ok_res = probe_remote_host_with_transport("dev@[::1]:2222", Arc::new(mock.clone())).await;
    assert_eq!(ok_res.status, "ok");
    assert!(ok_res.is_ipv6);
    assert!(ok_res.ssh_ok);
    assert_eq!(ok_res.inbox_state, "ok");

    mock.push_ssh(Ok("uid=1000\nstate=symlink\nmode=none\nowner=none\n".to_string()));
    let sym_res = probe_remote_host_with_transport("dev@host-a", Arc::new(mock.clone())).await;
    assert_eq!(sym_res.status, "error");
    assert_eq!(sym_res.inbox_state, "symlink");
    assert!(sym_res.hint.is_some());

    mock.push_ssh(Err("ssh 失败: Permission denied (publickey).".to_string()));
    let auth_res = probe_remote_host_with_transport("dev@host-b", Arc::new(mock)).await;
    assert_eq!(auth_res.status, "error");
    assert!(!auth_res.ssh_ok);
    assert!(auth_res.detail.contains("免密认证失败"));

    let bad_mock = MockRemoteTransport::default();
    let invalid = probe_remote_host_with_transport("bad host;rm -rf /", Arc::new(bad_mock.clone())).await;
    assert_eq!(invalid.status, "error");
    assert!(bad_mock.ssh_calls().is_empty());
}
