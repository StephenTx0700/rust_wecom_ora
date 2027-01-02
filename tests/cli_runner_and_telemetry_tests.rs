use futures_util::future::BoxFuture;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use wecom_orca_bridge::config::{OrcaBackend, OrcaConfig};
use wecom_orca_bridge::error::BridgeError;
use wecom_orca_bridge::orca::{DirectPending, OrcaClient};
use wecom_orca_bridge::telemetry::{generate_turn_id, BridgeMetrics};
use wecom_orca_bridge::transport::{CliRunner, CommandOutput};

struct RecordedCall {
    program: String,
    args: Vec<String>,
    env: Vec<(String, String)>,
}

#[derive(Default)]
struct MockCliState {
    calls: Vec<RecordedCall>,
    replies: VecDeque<std::io::Result<CommandOutput>>,
}

#[derive(Clone, Default)]
struct MockCliRunner {
    state: Arc<Mutex<MockCliState>>,
}

impl MockCliRunner {
    fn push_reply(&self, reply: std::io::Result<CommandOutput>) {
        self.state.lock().unwrap().replies.push_back(reply);
    }

    fn calls(&self) -> Vec<RecordedCall> {
        let st = self.state.lock().unwrap();
        st.calls
            .iter()
            .map(|c| RecordedCall {
                program: c.program.clone(),
                args: c.args.clone(),
                env: c.env.clone(),
            })
            .collect()
    }
}

impl CliRunner for MockCliRunner {
    fn run<'a>(
        &'a self,
        program: &'a str,
        args: &'a [String],
        env: &'a [(&'a str, &'a str)],
        _timeout: Duration,
    ) -> BoxFuture<'a, std::io::Result<CommandOutput>> {
        let recorded = RecordedCall {
            program: program.to_string(),
            args: args.to_vec(),
            env: env
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        };
        let reply = {
            let mut st = self.state.lock().unwrap();
            st.calls.push(recorded);
            st.replies.pop_front().unwrap_or_else(|| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "no mocked reply",
                ))
            })
        };
        Box::pin(async move { reply })
    }
}

fn test_orca_config() -> OrcaConfig {
    OrcaConfig {
        backend: OrcaBackend::CliOrchestration,
        reply_transport: Default::default(),
        cli_bin: "orca".to_string(),
        default_terminal: String::new(),
        default_bot_id: None,
        wait_timeout_ms: 5_000,
        read_limit: 100,
        reply_context_messages: 20,
        reply_context_max_chars: 500,
        system_prompt: String::new(),
        context_dir: String::new(),
        safety_mode: Default::default(),
        bridge_directives: true,
        followups_enabled: true,
        output_dir: String::new(),
        aggregate_turn_replies: true,
        group_collab: false,
        orchestration_wait_reply: true,
        orchestration_from: String::new(),
        orchestration_auto_create_mailbox: false,
        base_url: String::new(),
        token: String::new(),
        timeout_secs: 15,
        ack_delay_ms: 500,
        mcp_endpoint: String::new(),
    }
}

#[tokio::test]
async fn orca_client_retries_silent_failure_for_idempotent_cli_call() {
    let runner = MockCliRunner::default();
    runner.push_reply(Ok(CommandOutput {
        status_code: Some(5),
        success: false,
        stdout: Vec::new(),
        stderr: Vec::new(),
    }));
    runner.push_reply(Ok(CommandOutput {
        status_code: Some(0),
        success: true,
        stdout: br#"{"bots":[]}"#.to_vec(),
        stderr: Vec::new(),
    }));

    let client = OrcaClient::new(test_orca_config())
        .unwrap()
        .with_cli_runner(Arc::new(runner.clone()));
    let out = client.list_bots_raw().await.unwrap();
    assert_eq!(out, r#"{"bots":[]}"#);

    let calls = runner.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].program, "orca");
    assert_eq!(calls[0].args, vec!["bot", "list", "--json"]);
    assert!(calls[0].env.is_empty());
}

#[tokio::test]
async fn orca_client_maps_runner_timeout_to_504() {
    let runner = MockCliRunner::default();
    runner.push_reply(Err(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "timed out",
    )));

    let client = OrcaClient::new(test_orca_config())
        .unwrap()
        .with_cli_runner(Arc::new(runner));
    let err = client.list_bots_raw().await.unwrap_err();
    match err {
        BridgeError::OrcaApi { status, .. } => assert_eq!(status, 504),
        other => panic!("expected OrcaApi(504), got {other:?}"),
    }
}

#[test]
fn telemetry_computes_percentiles_failure_rates_and_window_wraparound() {
    let metrics = BridgeMetrics::with_window(5);
    let empty = metrics.snapshot();
    assert_eq!(empty.turns_total, 0);
    assert_eq!(empty.turn_p50_ms, 0);
    assert_eq!(empty.turn_failure_rate, 0.0);

    // 写入 6 个样本，最早的 1000ms 会被窗口（cap=5）淘汰
    metrics.record_turn_completed(1000);
    metrics.record_turn_completed(100);
    metrics.record_turn_completed(200);
    metrics.record_turn_completed(300);
    metrics.record_turn_failed(400);
    metrics.record_turn_completed(500);
    metrics.record_turn_cancelled();

    metrics.record_upload_synced(50);
    metrics.record_upload_inlined(150);
    metrics.record_upload_failed(250);

    metrics.record_delivery_result(true);
    metrics.record_delivery_result(false);

    let snap = metrics.snapshot();
    assert_eq!(snap.turns_total, 7);
    assert_eq!(snap.turns_succeeded, 5);
    assert_eq!(snap.turns_failed, 1);
    assert_eq!(snap.turns_cancelled, 1);
    assert_eq!(snap.turn_latency_samples, 5);
    assert_eq!(snap.turn_p50_ms, 300);
    assert_eq!(snap.turn_p95_ms, 500);
    assert_eq!(snap.turn_max_ms, 500);
    assert!((snap.turn_failure_rate - (1.0_f64 / 6.0_f64)).abs() < 0.001);

    assert_eq!(snap.upload_total, 3);
    assert_eq!(snap.upload_failed, 1);
    assert_eq!(snap.upload_p50_ms, 150);
    assert!((snap.upload_failure_rate - (1.0_f64 / 3.0_f64)).abs() < 0.001);

    assert_eq!(snap.delivery_total, 2);
    assert_eq!(snap.delivery_failed, 1);
    assert_eq!(snap.delivery_failure_rate, 0.5);
}

#[test]
fn generate_turn_id_produces_unique_prefixed_hex_ids() {
    let mut seen = HashSet::new();
    for _ in 0..100 {
        let id = generate_turn_id();
        assert!(id.starts_with("t-"));
        assert_eq!(id.len(), 10);
        assert!(id[2..].bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(seen.insert(id));
    }
}

fn cli_ok(stdout: &str) -> CommandOutput {
    CommandOutput {
        status_code: Some(0),
        success: true,
        stdout: stdout.as_bytes().to_vec(),
        stderr: Vec::new(),
    }
}

fn cli_exit(code: i32, stdout: &str) -> CommandOutput {
    CommandOutput {
        status_code: Some(code),
        success: code == 0,
        stdout: stdout.as_bytes().to_vec(),
        stderr: Vec::new(),
    }
}

/// `orca agent read --json` 形态：本轮 user 消息带 subject，其后有 assistant 最终输出。
fn agent_read_with_reply(subject: &str, reply: &str) -> String {
    format!(
        r#"{{"ok":true,"result":{{"orcaSessionId":"sid-1","agent":"hermes","state":"done","entries":[{{"kind":"message","role":"user","text":"Subject: {subject}\n本轮问题"}},{{"kind":"tool","name":"terminal","state":"completed"}},{{"kind":"message","role":"assistant","text":"{reply}"}}]}}}}"#
    )
}

fn direct_client(runner: &MockCliRunner) -> OrcaClient {
    OrcaClient::new(test_orca_config())
        .unwrap()
        .with_cli_runner(Arc::new(runner.clone()))
}

#[tokio::test]
async fn direct_prompt_and_file_policy_share_only_the_conversation_artifact_directory() {
    use wecom_orca_bridge::config::ReplyTransport;
    use wecom_orca_bridge::orca::{FileMarkPolicy,parse_file_marks_ordered};
    let temp=tempfile::tempdir().unwrap();
    // Use the real host temp path: macOS may expose it via a /var symlink.
    let base=std::fs::canonicalize(temp.path()).unwrap();
    let output=base.join("out");
    std::fs::create_dir(&output).unwrap();
    let id=format!("orca-{}",uuid::Uuid::new_v4());
    let expected=output.join("wecom-sessions").join(&id);
    let runner=MockCliRunner::default();
    runner.push_reply(Ok(cli_ok(r#"{"result":{"agents":[{"kind":"chat","title":"testbot","orcaSessionId":"home-session"}]}}"#)));
    runner.push_reply(Ok(cli_ok(r#"{"ok":true,"result":{"receipt":{"requestId":"request-1"}}}"#)));
    let mut cfg=test_orca_config();
    cfg.reply_transport=ReplyTransport::Direct;
    cfg.output_dir=output.to_string_lossy().into_owned();
    let client=OrcaClient::new(cfg).unwrap().with_cli_runner(Arc::new(runner.clone()));
    let (ack,pending)=client.send_turn_async("bot:testbot",&id,None,&[],"write a report",&[]).await.unwrap();
    assert_eq!(ack.text, "⏳ Orca Bot：`testbot` **正在处理** · 完成后自动回传");
    assert!(pending.unwrap().is_direct());
    let calls=runner.calls();
    assert_eq!(calls.len(),2);
    assert_eq!(calls[1].args[0..3],["agent","send","orca_session_id:home-session"]);
    assert!(calls[1].args[3].contains(&format!("`{}`",expected.display())));
    assert!(calls[1].args[3].contains("工具只能写入自身默认目录时"));
    assert!(calls[1].args[3].contains("将本轮生成的普通文件复制到该目录"));
    assert!(calls[1].args[3].contains("路径必须是交付后的真实绝对路径"));
    assert!(!calls[1].args[3].contains(&format!("`{}`",output.display())),"shared root must not be advertised");
    assert!(expected.is_dir());
    let file=expected.join("report.txt");
    std::fs::write(&file,b"report").unwrap();
    let policy=FileMarkPolicy::for_bridge(&base.join("attachments").join(&id),1024,&[])
        .with_session_output(output.to_str().unwrap(),&id);
    let marks=parse_file_marks_ordered(&format!("FILE: {}",file.display()),&policy,false);
    assert_eq!(marks.items.len(),1);
    assert_eq!(marks.blocked,0);
}

#[tokio::test]
async fn direct_prompt_invalid_output_root_never_advertises_unscoped_path() {
    use wecom_orca_bridge::config::ReplyTransport;
    let runner=MockCliRunner::default();
    runner.push_reply(Ok(cli_ok(r#"{"result":{"agents":[{"kind":"chat","title":"testbot","orcaSessionId":"home-session"}]}}"#)));
    runner.push_reply(Ok(cli_ok(r#"{"ok":true,"result":{"requestId":"request-1"}}"#)));
    let mut cfg=test_orca_config();
    cfg.reply_transport=ReplyTransport::Direct;
    cfg.output_dir="relative-output".into();
    let client=OrcaClient::new(cfg).unwrap().with_cli_runner(Arc::new(runner.clone()));
    let (_,pending)=client.send_turn_async("bot:testbot",&format!("orca-{}",uuid::Uuid::new_v4()),None,&[],"write",&[]).await.unwrap();
    assert!(pending.unwrap().is_direct());
    let msg=&runner.calls()[1].args[3];
    assert!(!msg.contains("relative-output"));
    assert!(msg.contains("产物目录不可用"));
}

#[tokio::test]
async fn direct_progress_reads_one_named_session_without_sending_commands() {
    let runner=MockCliRunner::default();
    runner.push_reply(Ok(cli_ok(r#"{"result":{"state":"working","entries":[{"kind":"message","role":"user","text":"Subject: wecom-a"},{"kind":"tool","name":"terminal","state":"running"}]}}"#)));
    let client=direct_client(&runner);
    let info=client.read_agent_turn_on("exact-session",None,Some("wecom-a")).await.unwrap();
    let progress=wecom_orca_bridge::orca::AgentProgress::from_turn(&info);
    assert_eq!(progress.state,"working");
    assert_eq!(progress.active_tool.as_deref(),Some("terminal"));
    assert_eq!(progress.observed_tools,Some(1));
    let calls=runner.calls();
    assert_eq!(calls.len(),1);
    assert_eq!(calls[0].args,["agent","read","orca_session_id:exact-session","--limit","60","--json"]);
}

#[tokio::test]
async fn direct_wait_reads_reply_after_turn_done() {
    let runner = MockCliRunner::default();
    runner.push_reply(Ok(cli_ok(
        r#"{"ok":true,"result":{"status":"done","turn":"own","outcome":"success"}}"#,
    )));
    runner.push_reply(Ok(cli_ok(&agent_read_with_reply("wecom-t1", "最终答案"))));

    let client = direct_client(&runner);
    let direct = DirectPending {
        chat_session_id: "sid-1".to_string(),
        request_id: Some("req-1".to_string()),
    };
    let got = client
        .wait_direct_reply(&direct, "wecom-t1", Duration::from_secs(10))
        .await;
    assert_eq!(got.map(|(b, _)| b).as_deref(), Some("最终答案"));

    let calls = runner.calls();
    assert_eq!(calls.len(), 2, "应为 agent wait + agent read 各一次");
    assert_eq!(calls[0].args[1], "wait");
    assert_eq!(calls[1].args[1], "read");
}

#[tokio::test]
async fn direct_wait_falls_back_to_polling_when_wait_times_out() {
    // 回归：agent wait 超时后不得直接放弃——长任务的最终输出仍要送达，且不得重复投递
    let runner = MockCliRunner::default();
    runner.push_reply(Ok(cli_exit(
        2,
        r#"{"ok":false,"result":{"status":"timed_out"}}"#,
    )));
    runner.push_reply(Ok(cli_ok(&agent_read_with_reply(
        "wecom-t2",
        "超时后仍送达的答案",
    ))));

    let client = direct_client(&runner);
    let direct = DirectPending {
        chat_session_id: "sid-1".to_string(),
        request_id: Some("req-2".to_string()),
    };
    let got = client
        .wait_direct_reply(&direct, "wecom-t2", Duration::from_secs(10))
        .await;
    assert_eq!(got.map(|(b, _)| b).as_deref(), Some("超时后仍送达的答案"));
    assert_eq!(runner.calls().len(), 2, "只应 wait + read，不得再次投递");
}

#[tokio::test]
async fn direct_wait_gives_up_on_refused_without_reading_session() {
    let runner = MockCliRunner::default();
    runner.push_reply(Ok(cli_exit(
        1,
        r#"{"ok":false,"result":{"status":"refused"}}"#,
    )));

    let client = direct_client(&runner);
    let direct = DirectPending {
        chat_session_id: "sid-1".to_string(),
        request_id: Some("req-3".to_string()),
    };
    let got = client
        .wait_direct_reply(&direct, "wecom-t3", Duration::from_secs(10))
        .await;
    assert!(got.is_none(), "拒绝类终态不应继续等待");
    assert_eq!(runner.calls().len(), 1, "拒绝后不应再读会话");
}

#[tokio::test]
async fn direct_wait_without_request_id_skips_agent_wait() {
    // 回归：agent send 已投递但回执缺 request-id 时，只读会话，不得回退邮件通道重复投递
    let runner = MockCliRunner::default();
    runner.push_reply(Ok(cli_ok(&agent_read_with_reply(
        "wecom-t4",
        "无 request-id 的答案",
    ))));

    let client = direct_client(&runner);
    let direct = DirectPending {
        chat_session_id: "sid-1".to_string(),
        request_id: None,
    };
    let got = client
        .wait_direct_reply(&direct, "wecom-t4", Duration::from_secs(10))
        .await;
    assert_eq!(got.map(|(b, _)| b).as_deref(), Some("无 request-id 的答案"));

    let calls = runner.calls();
    assert_eq!(calls.len(), 1, "无 request-id 时不应调用 agent wait");
    assert_eq!(calls[0].args[1], "read");
}

#[test]
fn wecom_media_upload_counts_are_separate_from_orca_sync() {
    let metrics = wecom_orca_bridge::telemetry::BridgeMetrics::new();
    metrics.record_upload_synced(10);
    metrics.record_wecom_media_upload_result(true);
    metrics.record_wecom_media_upload_result(false);
    metrics.record_wecom_media_upload_result(true);
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.upload_total, 1);
    assert_eq!(snapshot.upload_failed, 0);
    assert_eq!(snapshot.wecom_media_upload_total, 3);
    assert_eq!(snapshot.wecom_media_upload_succeeded, 2);
    assert_eq!(snapshot.wecom_media_upload_failed, 1);
    assert_eq!(snapshot.wecom_media_upload_failure_rate, 0.3333);
}
