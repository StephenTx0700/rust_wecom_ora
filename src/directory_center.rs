
use crate::{config::OrcaBackend, detect::OrcaDetection, transport::RemoteTransport};
use serde::Serialize;
use std::{fs, path::{Path, PathBuf}, sync::Arc};

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub(crate) struct DirectoryRoute {
    pub target: String,
    pub location: &'static str,
    pub host: Option<String>,
    pub working_dir: Option<String>,
    pub directory_source: Option<&'static str>,
}

/// Display location only from the actual account route or matching Orca metadata.
/// A missing or ambiguous bare Bot is not silently treated as local.
pub(crate) fn route_view(target: &str, backend: OrcaBackend, report: &OrcaDetection) -> DirectoryRoute {
    let mut view = DirectoryRoute {
        target: target.to_string(), location: "unknown", host: None,
        working_dir: None, directory_source: None,
    };
    let (bot_target, chat) = if let Some((bot, id)) = crate::orca::parse_chat_target(target) {
        (Some(bot), Some(id))
    } else if target.starts_with("bot:") { (Some(target), None) } else { (None, None) };
    if let Some(raw) = bot_target {
        let (name, explicit) = crate::orca::split_bot_name_and_host(raw);
        if name.is_empty() { return view; }
        let candidates: Vec<_> = report.bots.iter().filter(|b| b.name == name).collect();
        if let Some(host) = explicit {
            view.host=Some(host.to_string());
            view.location=if crate::orca::is_valid_remote_host(host){"remote"}else{"remote_unavailable"};
        } else if candidates.iter().any(|b| b.server.is_none()) {
            view.location = "local";
        } else {
            let mut hosts: Vec<_> = candidates.iter().filter_map(|b| b.server.as_deref()).collect();
            hosts.sort_unstable(); hosts.dedup();
            if hosts.len() == 1 {
                view.host = Some(hosts[0].to_string());
                view.location=if crate::orca::is_valid_remote_host(hosts[0]){"remote"}else{"remote_unavailable"};
            }
        }
        if view.location != "unknown" {
            let host = view.host.as_deref();
            if let Some(id) = chat {
                if let Some(c) = report.chats.iter().find(|c| c.bot == name && c.server.as_deref() == host && c.chat_id == id) {
                    view.working_dir = c.working_dir.clone();
                    if view.working_dir.is_some() { view.directory_source = Some("orca_chat_metadata"); }
                }
            }
            if view.working_dir.is_none() {
                if let Some(b) = candidates.iter().find(|b| b.server.as_deref() == host) {
                    view.working_dir = b.working_dir.clone();
                    if view.working_dir.is_some() { view.directory_source = Some("orca_bot_metadata"); }
                }
            }
        }
    } else if backend == OrcaBackend::CliTerminal {
        if let Some(t) = report.terminals.iter().find(|t| t.handle == target) {
            match t.execution_host_id.as_deref() {
               Some("local") => view.location="local",
               Some(host) if !host.is_empty() => {view.location="remote_unavailable";view.host=Some(host.into());},
               _=>(),
            }
            if view.location!="unknown" {
                view.working_dir=t.working_dir.clone();
                if view.working_dir.is_some(){view.directory_source=Some("orca_terminal_metadata");}
            }
        }
    }
    // Metadata is not necessarily an absolute executable path. Never guess.
    if view.working_dir.as_deref().is_some_and(|p| match view.location {
        "local" => !Path::new(p).is_absolute(),
        "remote" | "remote_unavailable" => !p.starts_with('/'),
        _ => true,
    }) {
        view.working_dir = None;
        view.directory_source = None;
    }
    view
}


fn agent_worktree_id(raw: &str, bot_name: &str) -> Option<(String,String)> {
    let val:serde_json::Value=serde_json::from_str(raw).ok()?;
    let items=val.get("result")?.get("agents")?.as_array()?;
    let matches:Vec<_>=items.iter().filter(|a|a.get("kind").and_then(|v|v.as_str())==Some("chat")
        && a.get("title").and_then(|v|v.as_str())==Some(bot_name)).collect();
    // Never pick an arbitrary same-title chat; no fallback to an unrelated workspace.
    if matches.len()!=1 {return None;}
    let m=matches[0];
    let id=m.get("worktreeId")?.as_str()?;
    let host=m.get("hostId")?.as_str()?;
    if id.is_empty() || id.len()>4096 || id.starts_with('-') || id.chars().any(char::is_control)
        || host.is_empty() || host.chars().any(char::is_control) {return None;}
    Some((id.into(),host.into()))
}
fn reported_worktree_path(raw:&str,id:&str,host:&str)->Option<String>{
    let val:serde_json::Value=serde_json::from_str(raw).ok()?;
    let tree=val.get("result")?.get("worktree")?;
    if tree.get("id")?.as_str()?!=id || tree.get("hostId")?.as_str()?!=host {return None;}
    let path=tree.get("path")?.as_str()?.trim();
    if path.is_empty() || path.len()>4096 || path.chars().any(char::is_control){return None;}
    Some(path.into())
}

/// The installed Orca CLI reports Bot Home Chat workspace IDs even when bot list
/// has no cwd. Follow the exact unique title to worktree show (metadata only).
/// This is a workspace root, not proof of the Agent's current shell cwd.
pub(crate) async fn discover_bot_workspace(route:&mut DirectoryRoute, cli:&str,
    runner:Arc<dyn crate::transport::CliRunner>) {
    if route.working_dir.is_some() || !matches!(route.location,"local"|"remote") {return;}
    let raw=if let Some((bot,_))=crate::orca::parse_chat_target(&route.target){bot}
        else if route.target.starts_with("bot:"){route.target.as_str()} else{return;};
    let (name,_)=crate::orca::split_bot_name_and_host(raw);
    if name.is_empty(){return;}
    if cli.trim().is_empty(){return;}
    let bin=cli;
    let environment=route.host.as_deref().unwrap_or("local");
    let args=vec!["agent".into(),"list".into(),"--environment".into(),environment.into(),"--json".into()];
    let Ok(out)=runner.run(bin,&args,&[],std::time::Duration::from_secs(5)).await else{return;};
    if !out.success || out.stdout.len()>4*1024*1024{return;}
    let Some((id,host))=agent_worktree_id(&String::from_utf8_lossy(&out.stdout),name) else{return;};
    if route.location=="local" && host!="local"{return;}
    let selector=if id.starts_with("folder:")||id.starts_with("id:") {id.clone()} else{format!("id:{id}")};
    let args=vec!["worktree".into(),"show".into(),"--environment".into(),environment.into(),
        "--worktree".into(),selector,"--json".into()];
    let Ok(out)=runner.run(bin,&args,&[],std::time::Duration::from_secs(5)).await else{return;};
    if !out.success || out.stdout.len()>4*1024*1024{return;}
    if let Some(path)=reported_worktree_path(&String::from_utf8_lossy(&out.stdout),&id,&host) {
        if (route.location=="local" && Path::new(&path).is_absolute()) ||
            (route.location=="remote" && path.starts_with('/')){
            route.working_dir=Some(path);
            route.directory_source=Some("orca_bot_workspace");
        }
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub(crate) struct DirectoryCheck {
    pub path: String,
    pub canonical_path: Option<String>,
    pub exists: bool,
    pub safe: bool,
    pub readable: bool,
    /// None means not tested, not that the Agent has write access.
    pub writable: Option<bool>,
    pub write_check: &'static str,
    pub children: Vec<String>,
    pub children_truncated: bool,
    pub agent_permission: &'static str,
    pub detail: &'static str,
}

impl DirectoryCheck {
    fn unavailable(path: &str, detail: &'static str) -> Self {
        Self { path: path.into(), canonical_path: None, exists: false, safe: false, readable: false,
            writable: None, write_check: "not_tested", children: vec![], children_truncated: false,
            agent_permission: "unknown", detail }
    }
}

fn safe_local_root(path: &str) -> Option<PathBuf> {
    let canonical = crate::output_scope::configured_output_root(path)?;
    if crate::orca::is_sensitive_file_name(canonical.file_name()?.to_str()?) { return None; }
    Some(canonical)
}

pub(crate) fn inspect_local(path: &str, browse: bool, write_test: bool) -> DirectoryCheck {
    let mut result = DirectoryCheck::unavailable(path, "invalid_or_unsafe");
    let p = Path::new(path);
    if path.len() > 4096 || !p.is_absolute() || path.chars().any(char::is_control) { return result; }
    result.exists = p.exists();
    let Some(canonical) = safe_local_root(path) else {
        if !result.exists { result.detail = "missing_or_inaccessible"; }
        return result;
    };
    result.safe = true;
    result.canonical_path = Some(canonical.to_string_lossy().into_owned());
    result.detail = "checked";
    if let Ok(entries) = fs::read_dir(&canonical) {
        result.readable = true;
        if browse {
            for (i, e) in entries.enumerate() {
                if i >= 512 || result.children.len() >= 60 {
                    result.children_truncated = true; break;
                }
                let Ok(e) = e else { continue; };
                let candidate = e.path();
                let Some(name) = e.file_name().to_str().map(str::to_string) else { continue; };
                if name.starts_with('.') || crate::orca::is_sensitive_file_name(&name) { continue; }
                let Some(absolute) = candidate.to_str() else { continue; };
                if safe_local_root(absolute).is_some() { result.children.push(absolute.to_string()); }
            }
            result.children.sort_unstable();
        }
    }
    if write_test {
        // Validate again and only create a brand-new random marker. Never overwrite
        // an existing file, never open an arbitrary user file, never follow a link.
        result.write_check = "temporary_marker";
        if safe_local_root(path).as_ref() == Some(&canonical) {
            let marker = canonical.join(format!(".wecom-directory-check-{}", uuid::Uuid::new_v4()));
            result.writable = Some(match fs::OpenOptions::new().write(true).create_new(true).open(&marker) {
                Ok(f) => { drop(f); fs::remove_file(&marker).is_ok() }
                Err(_) => false,
            });
        }
    }
    result
}

/// Only a server-selected, safe, direct child of an existing ordinary directory.
pub(crate) fn prepare_local(path: &Path) -> DirectoryCheck {
    let raw = path.to_string_lossy();
    if path.exists() { return inspect_local(&raw, false, false); }
    let Some(parent) = path.parent().and_then(Path::to_str).and_then(safe_local_root) else {
        return DirectoryCheck::unavailable(&raw, "unsafe_parent");
    };
    let Some(name) = path.file_name() else { return DirectoryCheck::unavailable(&raw, "unsafe_parent"); };
    if name != "wecom-outputs" { return DirectoryCheck::unavailable(&raw, "invalid_recommendation"); }
    if fs::create_dir(parent.join(name)).is_err() && !path.is_dir() {
        return DirectoryCheck::unavailable(&raw, "create_failed");
    }
    inspect_local(&raw, false, false)
}

fn remote_directory_valid(path: &str) -> bool {
    !path.ends_with('/') && path.starts_with('/') && path.len() <= 950 &&
        !path.split('/').any(|x| x == "." || x == "..") &&
        crate::media::validate_remote_file_path(path).is_ok() &&
        crate::media::validate_remote_file_path(&format!("{path}/wecom-directory-check.txt")).is_ok()
}

fn ssh_args(host: &str, command: String) -> Option<Vec<String>> {
    let ssh = crate::media::parse_ssh_target(host)?;
    let mut args = vec!["-o".into(), "BatchMode=yes".into(), "-o".into(),
        "ConnectTimeout=8".into(), "-o".into(), "StrictHostKeyChecking=yes".into()];
    if let Some(port) = ssh.port { args.extend(["-p".into(), port.to_string()]); }
    args.extend([ssh.ssh_host_arg(), command]);
    Some(args)
}

pub(crate) async fn remote_home(host: &str, transport: Arc<dyn RemoteTransport>) -> Option<String> {
    let args = ssh_args(host, r#"home=$(cd -P "$HOME" 2>/dev/null && pwd -P) && printf 'WOC_HOME=%s\n' "$home""#.into())?;
    let stdout = transport.run_ssh(&args, 12, true).await.ok()?;
    let mut homes = stdout.lines().filter_map(|s| s.strip_prefix("WOC_HOME="));
    let home = homes.next()?;
    if homes.next().is_some() || !remote_directory_valid(home) { return None; }
    Some(home.to_string())
}

fn remote_probe_args(host: &str, path: &str, browse: bool, prepare: bool) -> Option<Vec<String>> {
    if !remote_directory_valid(path) { return None; }
    // The shared validator rejects quote, shell metacharacters, controls and traversal.
    // Shell source below is static; the validated absolute path is a quoted constant.
    let init = format!("dir='{path}'; ");
    let create = if prepare {
        r#"home=$(cd -P "$HOME" 2>/dev/null && pwd -P) || exit 1
[ "$dir" = "$home/wecom-outputs" ] || exit 1
if [ ! -e "$dir" ] && [ ! -L "$dir" ]; then (umask 077; mkdir -m 700 "$dir") || exit 1; fi
"#
    } else { "" };
    let probe = r#"if [ ! -d "$dir" ]; then printf 'WOC_STATE=missing\n'; exit 0; fi
physical=$(cd -P "$dir" 2>/dev/null && pwd -P) || { printf 'WOC_STATE=inaccessible\n'; exit 0; }
[ "$physical" = "$dir" ] && [ ! -L "$dir" ] || { printf 'WOC_STATE=unsafe\n'; exit 0; }
printf 'WOC_STATE=ok\n'
if [ -r "$dir" ] && [ -x "$dir" ]; then printf 'WOC_READ=1\n'; else printf 'WOC_READ=0\n'; fi
if [ -w "$dir" ] && [ -x "$dir" ]; then printf 'WOC_WRITE=1\n'; else printf 'WOC_WRITE=0\n'; fi
"#;
    let entries = if browse {
        r#"i=0
for child in "$dir"/*; do
  [ -d "$child" ] && [ ! -L "$child" ] || continue
  i=$((i+1))
  if [ "$i" -gt 60 ]; then printf 'WOC_TRUNCATED=1\n'; break; fi
  childphysical=$(cd -P "$child" 2>/dev/null && pwd -P) || continue
  [ "$childphysical" = "$child" ] || continue
  # Avoid line-based output ambiguity: names with control/newline bytes are excluded.
  case "$child" in *[![:print:]]*) continue;; esac
  printf 'WOC_CHILD=%s\n' "$child"
done
"#
    } else { "" };
    ssh_args(host, format!("{init}{create}{probe}{entries}"))
}

fn parse_remote_probe(path: &str, stdout: &str) -> DirectoryCheck {
    let mut result = DirectoryCheck::unavailable(path, "remote_unverified");
    let states: Vec<_> = stdout.lines().filter_map(|l| l.strip_prefix("WOC_STATE=")).collect();
    if states.len() != 1 { return result; }
    match states[0] {
        "missing" => {result.detail = "missing_or_inaccessible"; return result;},
        "unsafe" | "inaccessible" => {result.exists = true; result.detail = "invalid_or_unsafe"; return result;},
        "ok" => (),
        _ => return result,
    }
    result.exists = true;
    result.safe = true;
    result.canonical_path = Some(path.into());
    result.detail = "checked";
    result.readable = stdout.lines().any(|l| l == "WOC_READ=1");
    result.write_check = "ssh_permission_bits";
    result.writable = match (stdout.lines().any(|l|l=="WOC_WRITE=1"), stdout.lines().any(|l|l=="WOC_WRITE=0")) {
        (true,false) => Some(true), (false,true) => Some(false), _ => None
    };
    let prefix = format!("{path}/");
    for child in stdout.lines().filter_map(|l| l.strip_prefix("WOC_CHILD=")) {
        if child.strip_prefix(&prefix).is_some_and(|name| !name.contains('/') && !name.starts_with('.'))
            && remote_directory_valid(child) && result.children.len() < 60 {
            result.children.push(child.into());
        }
    }
    result.children.sort_unstable(); result.children.dedup();
    result.children_truncated = stdout.lines().any(|l|l=="WOC_TRUNCATED=1");
    result
}

pub(crate) async fn inspect_remote(host: &str, path: &str, browse: bool, prepare: bool,
    transport: Arc<dyn RemoteTransport>) -> DirectoryCheck {
    let Some(args) = remote_probe_args(host, path, browse, prepare) else {
        return DirectoryCheck::unavailable(path, "invalid_or_unsafe");
    };
    match transport.run_ssh(&args, 12, true).await {
        Ok(stdout) => parse_remote_probe(path, &stdout),
        Err(_) => DirectoryCheck::unavailable(path, "ssh_unavailable_or_permission_denied"),
    }
}

/// Session-facing output must not disclose account-wide allowlists or other sessions.
pub(crate) fn conversation_dirs(
    group: bool, host: Option<&str>, known_local: bool, working_dir: Option<&str>, output: Option<&Path>,
    local_count: usize, remote_count: usize, max_bytes: u64, can_auto_scope: bool,
) -> String {
    let location = if host.is_some() { "远程 Orca" } else if known_local { "本机 Orca" } else { "执行位置尚未确认" };
    let limit = if max_bytes == 0 { crate::orca::DEFAULT_OUTGOING_FILE_MAX_BYTES } else { max_bytes };
    let mut msg = format!("当前会话目录\n- 执行位置：{location}\n- Agent 工作目录：由 Orca/Agent 工作区决定，请在 Orca 查看实际权限。\n- 单文件回传上限：{:.1} MiB",limit as f64 / 1048576.0);
    if !group {
        if let Some(path) = working_dir {
            msg.push_str(&format!("\n- Orca 报告的目录（未核验 Agent 权限）：{path}"));
        }
    }
    if host.is_some() {
        msg.push_str(if remote_count == 0 { "\n- 远程文件：未授权，不能回传。" } else { "\n- 远程文件：仅限当前主机已授权目录。" });
    } else if known_local {
        if !group {
            if let Some(path) = output { msg.push_str(&format!("\n- 本会话专属产物目录：{}",path.display())); }
            else if can_auto_scope { msg.push_str("\n- 本会话专属产物目录将在符合条件的 Direct 任务中创建。"); }
            else { msg.push_str("\n- 未确认专属产物目录。"); }
        } else { msg.push_str("\n- 群聊不显示真实文件路径。"); }
        msg.push_str(if local_count == 0 { "\n- 文件回传：仅会话附件和已验证专属产物目录。" } else { "\n- 文件回传：会话目录和本账号已授权目录。" });
    } else {
        msg.push_str("\n- 暂不展示目录，避免将远程路径误认为本机路径。");
    }
    msg.push_str("\n管理员可在 WeCom Bridge → 工作目录与文件中检测和配置。此命令不创建目录、不执行 Agent 命令。");
    msg
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_browse_and_check_does_not_follow_untrusted_path() {
        let tmp = tempfile::tempdir().unwrap();
        let base = fs::canonicalize(tmp.path()).unwrap();
        fs::create_dir(base.join("reports")).unwrap();
        fs::create_dir(base.join(".ssh")).unwrap();
        fs::write(base.join("report.txt"),b"not listed").unwrap();
        let check = inspect_local(base.to_str().unwrap(), true, true);
        assert!(check.safe && check.readable && check.writable == Some(true));
        assert_eq!(check.children.len(),1);
        assert!(check.children[0].ends_with("reports"));
        assert!(!inspect_local(base.join(".ssh").to_str().unwrap(),true,true).safe);
        assert_eq!(fs::read_dir(&base).unwrap().count(),3);
        let rec = base.join("wecom-outputs");
        assert!(prepare_local(&rec).safe);
        assert!(rec.is_dir());
        assert!(!prepare_local(&base.join("any-other")).safe);
    }
    #[test]
    fn remote_probe_rejects_injection_and_filters_results() {
        for bad in ["/","/etc","/home/user/../x","/home/u/o'","/home/u/$HOME","/root","/home/u/.ssh"] {
            assert!(remote_probe_args("dev",bad,true,false).is_none(),"{bad}");
        }
        assert!(remote_probe_args("-bad","/srv/out",false,false).is_none());
        let args=remote_probe_args("dev@[::1]:2222","/srv/out",true,false).unwrap();
        assert!(args.contains(&"2222".to_string()));
        assert!(args.last().unwrap().contains("dir='/srv/out'"));
        let r=parse_remote_probe("/srv/out","banner\nWOC_STATE=ok\nWOC_READ=1\nWOC_WRITE=0\nWOC_CHILD=/srv/out/good\nWOC_CHILD=/srv/other\nWOC_CHILD=/srv/out/.ssh\nWOC_CHILD=/srv/out/x/y\n");
        assert!(r.safe && r.readable && r.writable == Some(false));
        assert_eq!(r.children, vec!["/srv/out/good"]);
        assert!(!parse_remote_probe("/srv/out","WOC_STATE=unsafe\n").safe);
        assert!(!parse_remote_probe("/srv/out","WOC_STATE=ok\nWOC_STATE=unsafe\n").safe);
    }

    #[test]
    fn route_metadata_never_guesses_remote_terminal_or_bare_bot() {
        let mut r=OrcaDetection::default();
        r.terminals=crate::detect::parse_worktree_terminals(r#"{"result":{"terminals":[
          {"handle":"term_local","worktreePath":"/work/local","executionHostId":"local"},
          {"handle":"term_remote","worktreePath":"/work/ssh","executionHostId":"paired"}
        ]}}"#);
        r.bots=crate::detect::parse_bot_list(r#"{"result":{"bots":[
          {"name":"same","server":{"on":"host1"}},{"name":"same","server":{"on":"host2"}},
          {"name":"remote","server":{"on":"dev"}},
          {"name":"paired","server":{"on":"Ubuntu (WSL)"}},
          {"name":"local"}
        ]}}"#);
        assert_eq!(route_view("term_local",OrcaBackend::CliTerminal,&r).location,"local");
        assert_eq!(route_view("term_remote",OrcaBackend::CliTerminal,&r).location,"remote_unavailable");
        assert_eq!(route_view("active",OrcaBackend::CliTerminal,&r).location,"unknown");
        assert_eq!(route_view("bot:same",OrcaBackend::CliOrchestration,&r).location,"unknown");
        assert_eq!(route_view("bot:remote",OrcaBackend::CliOrchestration,&r).host.as_deref(),Some("dev"));
        assert_eq!(route_view("bot:paired",OrcaBackend::CliOrchestration,&r).location,"remote_unavailable");
        assert_eq!(route_view("bot:local",OrcaBackend::CliOrchestration,&r).location,"local");
        assert_eq!(route_view("bot:missing",OrcaBackend::CliOrchestration,&r).location,"unknown");
    }
    #[tokio::test]
    async fn orca_workspace_follows_exact_worktree_identity() {
        use crate::transport::{CliRunner,CommandOutput};
        struct Mock { calls:std::sync::Mutex<Vec<Vec<String>>> }
        impl CliRunner for Mock {
            fn run<'a>(&'a self,_p:&'a str,a:&'a [String],_env:&'a [(&'a str,&'a str)],_timeout:std::time::Duration)
              -> futures_util::future::BoxFuture<'a,std::io::Result<CommandOutput>> {
                Box::pin(async move {
                    self.calls.lock().unwrap().push(a.to_vec());
                    let body=if a.first().map(String::as_str)==Some("agent") {
                        r#"{"result":{"agents":[{"kind":"chat","title":"devbot","worktreeId":"folder:abc","hostId":"host-id"},{"kind":"chat","title":"other","worktreeId":"folder:private","hostId":"host-id"}]}}"#
                    }else{
                        r#"{"result":{"worktree":{"id":"folder:abc","hostId":"host-id","path":"/home/u/work"}}}"#
                    };
                    Ok(CommandOutput{success:true,status_code:Some(0),stdout:body.as_bytes().to_vec(),stderr:vec![]})
                })
            }
        }
        let runner=Arc::new(Mock{calls:std::sync::Mutex::new(vec![])});
        let mut route=DirectoryRoute{target:"bot:devbot@dev".into(),location:"remote",host:Some("dev".into()),working_dir:None,directory_source:None};
        discover_bot_workspace(&mut route,"orca",runner.clone()).await;
        assert_eq!(route.working_dir.as_deref(),Some("/home/u/work"));
        assert_eq!(route.directory_source,Some("orca_bot_workspace"));
        assert_eq!(*runner.calls.lock().unwrap(),vec![
            vec!["agent","list","--environment","dev","--json"],
            vec!["worktree","show","--environment","dev","--worktree","folder:abc","--json"]
        ]);
        assert!(agent_worktree_id(r#"{"result":{"agents":[{"kind":"chat","title":"devbot","worktreeId":"folder:a","hostId":"x"},{"kind":"chat","title":"devbot","worktreeId":"folder:b","hostId":"x"}]}}"#,"devbot").is_none());
        assert!(reported_worktree_path(r#"{"result":{"worktree":{"id":"folder:private","hostId":"x","path":"/private"}}}"#,"folder:abc","x").is_none());
    }

    #[test]
    fn scoped_view_does_not_leak_paths_in_group() {
        let p=Path::new("/private/session");
        assert!(conversation_dirs(false,None,true,None,Some(p),1,0,0,true).contains("/private/session"));
        assert!(!conversation_dirs(true,None,true,None,Some(p),1,0,0,true).contains("/private/session"));
        assert!(conversation_dirs(false,Some("host"),false,None,None,0,0,0,false).contains("未授权"));
    }
}
