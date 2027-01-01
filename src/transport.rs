use futures_util::future::BoxFuture;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;

/// 子进程执行结果（供 `CliRunner` 与测试替身共用）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    pub status_code: Option<i32>,
    pub success: bool,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// 可替换的 CLI 子进程执行抽象（隔离 `tokio::process::Command`，便于集成测试离线回归）。
pub trait CliRunner: Send + Sync {
    fn run<'a>(
        &'a self,
        program: &'a str,
        args: &'a [String],
        env: &'a [(&'a str, &'a str)],
        timeout: Duration,
    ) -> BoxFuture<'a, std::io::Result<CommandOutput>>;
}

/// 默认基于 `tokio::process::Command` 的真实子进程执行器。
#[derive(Debug, Default, Clone)]
pub struct TokioCliRunner;

impl CliRunner for TokioCliRunner {
    fn run<'a>(
        &'a self,
        program: &'a str,
        args: &'a [String],
        env: &'a [(&'a str, &'a str)],
        timeout: Duration,
    ) -> BoxFuture<'a, std::io::Result<CommandOutput>> {
        Box::pin(async move {
            let mut cmd = Command::new(program);
            cmd.args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            // Windows：以 CREATE_NO_WINDOW 启动子进程。
            // 桥接被 Orca 侧车（GUI 进程，无控制台）拉起时，若不显式隐藏，
            // 每次调用控制台程序（如 `orca orchestration inbox`）都会新弹一个
            // Windows Terminal 窗口；后台轮询间隔仅数秒，会造成窗口反复弹出。
            #[cfg(windows)]
            {
                const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                cmd.creation_flags(CREATE_NO_WINDOW);
            }
            for (k, v) in env {
                cmd.env(k, v);
            }
            let output = tokio::time::timeout(timeout, cmd.output())
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("command `{program}` timed out after {}s", timeout.as_secs()),
                    )
                })??;
            Ok(CommandOutput {
                status_code: output.status.code(),
                success: output.status.success(),
                stdout: output.stdout,
                stderr: output.stderr,
            })
        })
    }
}

/// 远端 SSH/SCP 传输抽象（便于离线验证 IPv6 参数、超时降级、权限检测与路径脱敏）。
pub trait RemoteTransport: Send + Sync {
    fn run_ssh<'a>(
        &'a self,
        args: &'a [String],
        timeout_secs: u64,
        capture_stdout: bool,
    ) -> BoxFuture<'a, std::result::Result<String, String>>;

    fn run_scp<'a>(
        &'a self,
        args: &'a [String],
        timeout_secs: u64,
    ) -> BoxFuture<'a, std::result::Result<(), String>>;
}

/// 默认基于 `CliRunner` 调用本机 OpenSSH `ssh` / `scp` 的传输实现。
#[derive(Clone)]
pub struct CliRemoteTransport {
    runner: Arc<dyn CliRunner>,
}

impl CliRemoteTransport {
    pub fn new(runner: Arc<dyn CliRunner>) -> Self {
        Self { runner }
    }
}

impl Default for CliRemoteTransport {
    fn default() -> Self {
        Self {
            runner: default_cli_runner(),
        }
    }
}

pub fn summarize_command_stderr(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .last()
        .unwrap_or("")
        .chars()
        .take(200)
        .collect()
}

async fn execute_remote_via_runner(
    runner: &dyn CliRunner,
    program: &str,
    args: &[String],
    timeout_secs: u64,
    capture_stdout: bool,
) -> std::result::Result<String, String> {
    let timeout = Duration::from_secs(timeout_secs);
    match runner.run(program, args, &[], timeout).await {
        Ok(o) if o.success => Ok(if capture_stdout {
            String::from_utf8_lossy(&o.stdout).to_string()
        } else {
            String::new()
        }),
        Ok(o) => {
            let err = summarize_command_stderr(&o.stderr);
            Err(if err.is_empty() {
                format!("{program} 退出码 {}", o.status_code.unwrap_or(-1))
            } else {
                format!("{program} 失败: {err}")
            })
        }
        Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {
            Err(format!("{program} 超时（{timeout_secs}s）"))
        }
        Err(e) => Err(format!("启动 {program} 失败: {e}")),
    }
}

impl RemoteTransport for CliRemoteTransport {
    fn run_ssh<'a>(
        &'a self,
        args: &'a [String],
        timeout_secs: u64,
        capture_stdout: bool,
    ) -> BoxFuture<'a, std::result::Result<String, String>> {
        Box::pin(async move {
            execute_remote_via_runner(
                self.runner.as_ref(),
                "ssh",
                args,
                timeout_secs,
                capture_stdout,
            )
            .await
        })
    }

    fn run_scp<'a>(
        &'a self,
        args: &'a [String],
        timeout_secs: u64,
    ) -> BoxFuture<'a, std::result::Result<(), String>> {
        Box::pin(async move {
            execute_remote_via_runner(self.runner.as_ref(), "scp", args, timeout_secs, false)
                .await
                .map(|_| ())
        })
    }
}

/// 构造默认 CLI 执行器。
pub fn default_cli_runner() -> Arc<dyn CliRunner> {
    Arc::new(TokioCliRunner)
}

/// 构造默认远端 SSH/SCP 传输层。
pub fn default_remote_transport() -> Arc<dyn RemoteTransport> {
    Arc::new(CliRemoteTransport::default())
}
