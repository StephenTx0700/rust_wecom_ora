//! Durable ingress and user-controlled recovery. Never automatically replay an ambiguous execution.
use super::*;
use crate::types::{IncomingMessage,OutgoingAttachment,OutgoingMessage,TransportKind};
#[derive(serde::Serialize,serde::Deserialize)]
struct Receipt {
    #[serde(default)]
    origins: std::collections::HashMap<std::path::PathBuf,(String,String)>,
    transport: TransportKind,
    text: String,
    files: Vec<(OutgoingAttachment,Option<(u64,std::time::SystemTime)>)>,
}

pub(crate) struct Restored {
    pub out: OutgoingMessage,
    pub complete: bool,
    _scratch: tempfile::TempDir,
}

impl std::ops::Deref for Restored {
    type Target = OutgoingMessage;
    fn deref(&self) -> &OutgoingMessage { &self.out }
}

fn fingerprint(att: &OutgoingAttachment) -> Option<(u64,std::time::SystemTime)> {
    let m = std::fs::metadata(&att.local_path).ok()?;
    Some((m.len(),m.modified().ok()?))
}

// Evict whole snapshots in task order. Keep the receipt for text and authorized originals.
fn trim_snapshots(tx: &rusqlite::Transaction<'_>, limit: u64) -> Result<()> {
    let used: u64 = tx.query_row(
        "SELECT COALESCE(SUM(length(content)),0) FROM task_artifacts", [], |r| r.get(0)
    )?;
    if used > limit {
        tx.execute(
            "DELETE FROM task_artifacts WHERE task <= (
                SELECT MIN(task) FROM (
                    SELECT task, SUM(SUM(length(content))) OVER (ORDER BY task) AS freed
                    FROM task_artifacts GROUP BY task
                ) WHERE freed >= ?1
            )", [used-limit],
        )?;
    }
    Ok(())
}

impl SessionStore {
    pub(super) async fn journal<T: Send + 'static>(&self, op: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static) -> Result<T> {
        let db = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = db.lock().map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            op(&mut conn)
        }).await.map_err(|e| BridgeError::Internal(e.to_string()))?
    }

    pub(crate) async fn attachment_session(&self, key: &str) -> Result<Option<String>> {
        let key = key.to_owned();
        self.journal(move |db| {
            Ok(db.query_row(
                "SELECT orca_session_id FROM sessions WHERE session_key=?1",
                [key], |row| row.get(0),
            ).optional()?)
        }).await
    }

    pub async fn cleanup_tasks(&self,ttl_hours:u64) -> Result<()> {
        let limit = self.archive_limit;
        let cutoff = Utc::now().timestamp().saturating_sub(i64::try_from(ttl_hours.saturating_mul(3600)).unwrap_or(i64::MAX));
        self.journal(move |db| {
            let tx = db.transaction()?;
            trim_snapshots(&tx, limit)?;
            tx.execute("DELETE FROM task_parts WHERE updated < ?1",[cutoff])?;
            tx.execute("DELETE FROM bridge_tasks WHERE updated < ?1 AND status NOT IN ('received','queued','waiting','running','approval')
                AND NOT EXISTS(SELECT 1 FROM task_runs r WHERE r.task=bridge_tasks.id AND r.stop_result=?2)",
                params![cutoff,LOCAL_STOP_REQUESTED])?;
            tx.execute("DELETE FROM processed_msgs WHERE created_at < ?1 AND NOT EXISTS (SELECT 1 FROM bridge_tasks t WHERE t.dedup=processed_msgs.msg_id)",[cutoff])?;
            tx.commit()?;
            Ok(())
        }).await
    }

    /// Durable ingress ordering is independent of worker/card-click scheduling.
    /// Shared-room groups are one conversation; private/per-user groups remain isolated.
    /// Queue transitions are additionally serialized under the router's pending-queue mutex.
    pub(crate) async fn ingress_order(
        &self, msg: &IncomingMessage, isolation: crate::config::GroupIsolation,
    ) -> Result<(Option<i64>, Option<i64>)> {
        let account = msg.account_id.clone();
        let message = msg.msg_id.clone();
        let scope = serde_json::to_string(&msg.scope)?;
        let shared_chat = match (&msg.scope, isolation) {
            (ChatScope::Group { chat_id, .. }, crate::config::GroupIsolation::SharedRoom) => Some(chat_id.clone()),
            _ => None,
        };
        self.journal(move |db| {
            let id: Option<i64> = db.query_row(
                "SELECT id FROM bridge_tasks WHERE account=?1 AND message=?2",
                params![account,message],|r| r.get(0),
            ).optional()?;
            let blocker = match id {
                Some(id) => db.query_row(
                    "SELECT MIN(id) FROM bridge_tasks WHERE account=?1 AND id<?2
                     AND status IN ('received','approval')
                     AND (scope=?3 OR (?4 IS NOT NULL AND
                          CASE WHEN json_valid(scope) THEN json_extract(scope,'$.group.chat_id') END=?4))",
                    params![account,id,scope,shared_chat],|r| r.get(0),
                )?,
                None => None,
            };
            Ok((id,blocker))
        }).await
    }

    /// On ingress errors that occur before submission, release later ordered tasks
    /// without losing the original payload or implying approval was granted.
    /// Admission claimed a durable record but a previous request's local-stop
    /// fence prevents submission. Restore the original payload for /resume.
    pub(crate) async fn defer_unsubmitted_after_fence(&self,msg:&IncomingMessage) -> Result<()> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        let payload=serde_json::to_string(msg)?;
        self.journal(move |db| {
            db.execute("UPDATE bridge_tasks SET status='recoverable',payload=?3,updated=unixepoch()
                WHERE account=?1 AND message=?2 AND status='running'",
                params![key.0,key.1,payload])?;
            Ok(())
        }).await
    }

    pub(crate) async fn recover_unsubmitted_ingress_error(&self, msg:&IncomingMessage) -> Result<()> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| {
            db.execute("UPDATE bridge_tasks SET status='recoverable',updated=unixepoch()
                WHERE account=?1 AND message=?2 AND status IN ('received','approval')",
                params![key.0,key.1])?;
            Ok(())
        }).await
    }

    pub(crate) async fn queued_message_id(&self, id:i64,account:&str,scope:&ChatScope) -> Result<Option<String>> {
        let account=account.to_owned();
        let scope=serde_json::to_string(scope)?;
        self.journal(move |db| Ok(db.query_row("SELECT message FROM bridge_tasks WHERE id=?1 AND account=?2 AND scope=?3 AND status='queued'",
            params![id,account,scope],|r|r.get(0)).optional()?)).await
    }

    pub async fn reconcile_interrupted_tasks(&self) -> Result<usize> {
        self.journal(|db| Ok(db.execute(
            "UPDATE bridge_tasks SET status=CASE WHEN status='running' THEN 'unknown' ELSE 'recoverable' END, updated=unixepoch()
             WHERE status IN ('received','queued','waiting','approval','running')", [])?)).await
    }

    pub(crate) async fn admin_cancel_waiter(&self, id: i64, account: String) -> Result<bool> {
        self.journal(move |db| Ok(db.execute(
            "UPDATE bridge_tasks SET status='cancelled',payload=NULL,updated=unixepoch()
             WHERE id=?1 AND account=?2 AND status='waiting'",
            params![id, account],
        )? == 1)).await
    }

    pub(crate) async fn cancel_waiter(&self, id: i64, account: &str, scope: &ChatScope) -> Result<bool> {
        let account = account.to_owned();
        let scope = serde_json::to_string(scope)?;
        self.journal(move |db| Ok(db.execute(
            "UPDATE bridge_tasks SET status='cancelled',payload=NULL,updated=unixepoch()
             WHERE id=?1 AND account=?2 AND scope=?3 AND status='waiting'",
            params![id, account, scope],
        )? == 1)).await
    }

    pub(crate) async fn is_waiting(&self, msg: &IncomingMessage) -> Result<bool> {
        let key = (msg.account_id.clone(), msg.msg_id.clone());
        self.journal(move |db| Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM bridge_tasks WHERE account=?1 AND message=?2 AND status='waiting')",
            params![key.0,key.1], |r| r.get(0),
        )?)).await
    }

    pub(crate) async fn expire_waiter(&self, msg: &IncomingMessage) -> Result<bool> {
        let key = (msg.account_id.clone(), msg.msg_id.clone());
        self.journal(move |db| Ok(db.execute(
            "UPDATE bridge_tasks SET status='recoverable',updated=unixepoch()
             WHERE account=?1 AND message=?2 AND status='waiting'",
            params![key.0,key.1],
        )? == 1)).await
    }

    pub(crate) async fn claim_waiter(&self, msg: &IncomingMessage) -> Result<bool> {
        let key = (msg.account_id.clone(), msg.msg_id.clone());
        self.journal(move |db| Ok(db.execute(
            "UPDATE bridge_tasks SET status='running',payload=NULL,updated=unixepoch()
             WHERE account=?1 AND message=?2 AND status='waiting'",
            params![key.0,key.1],
        )? == 1)).await
    }

    pub(crate) async fn task_state(&self, msg: &IncomingMessage, status: TaskState) -> Result<()> {
        let status = status.label();
        let key = (msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| {
            db.execute("UPDATE bridge_tasks SET status=?3, updated=?4,
                payload=CASE WHEN ?3 IN ('queued','waiting','approval','received','recoverable','rejected') THEN payload ELSE NULL END
                WHERE account=?1 AND message=?2 AND status NOT IN ('delivered','stopped','cancelled')
                AND (status!='delivery_failed' OR ?3='delivered')",
                params![key.0,key.1,status,Utc::now().timestamp()])?;
            Ok(())
        }).await
    }

    pub(crate) async fn archive_result(
        &self, msg:&IncomingMessage, text:&str, files:&[OutgoingAttachment],
        origins:std::collections::HashMap<std::path::PathBuf,(String,String)>,
    ) -> Result<()> {
        let account = msg.account_id.clone();
        let message = msg.msg_id.clone();
        let transport = msg.transport;
        let text = text.to_owned();
        let limit = self.archive_limit;
        let files = files.to_vec();
        // Read bounded snapshots outside the database mutex. Never follow paths at replay time.
        let (json, snapshots) = tokio::task::spawn_blocking(move || -> Result<_> {
            use std::io::Read;
            let mut budget = limit.min(32 << 20);
            let mut snapshots = Vec::new();
            let mut manifest = Vec::new();
            for (pos, file) in files.into_iter().enumerate() {
                let stamp = fingerprint(&file);
                if let Some((size,_)) = stamp {
                    if size <= budget {
                        if let Ok(handle) = std::fs::File::open(&file.local_path) {
                            let mut data = Vec::new();
                            if handle.take(size+1).read_to_end(&mut data).is_ok()
                                && data.len() as u64 == size && fingerprint(&file) == stamp {
                                budget -= size;
                                snapshots.push((pos as i64,data));
                            }
                        }
                    }
                }
                manifest.push((file,stamp));
            }
            Ok((serde_json::to_string(&Receipt{transport,text,files:manifest,origins})?,snapshots))
        }).await.map_err(|e|BridgeError::Internal(e.to_string()))??;
        self.journal(move |db| {
            let tx = db.transaction()?;
            let id:Option<i64> = tx.query_row("SELECT id FROM bridge_tasks WHERE account=?1 AND message=?2",
                params![account,message],|r|r.get(0)).optional()?;
            let Some(id) = id else {return Ok(())};
            tx.execute("UPDATE bridge_tasks SET result_json=?2 WHERE id=?1",params![id,json])?;
            tx.execute("DELETE FROM task_artifacts WHERE task=?1",[id])?;
            let added = !snapshots.is_empty();
            for (pos,data) in snapshots {
                tx.execute("INSERT INTO task_artifacts(task,position,content) VALUES(?1,?2,?3)",params![id,pos,data])?;
            }
            if added { trim_snapshots(&tx, limit)?; }
            tx.commit()?;
            Ok(())
        }).await
    }

    pub(crate) async fn receipt(
        &self,id:i64,msg:&IncomingMessage,policy:crate::orca::FileMarkPolicy,
        dispatch:crate::config::DispatchPolicy,
    ) -> Result<Option<Restored>> {
        let account = msg.account_id.clone();
        let scope = serde_json::to_string(&msg.scope)?;
        let transport = msg.transport;
        let data = self.journal(move |db| {
            let raw:Option<String> = db.query_row("SELECT result_json FROM bridge_tasks WHERE id=?1 AND account=?2 AND scope=?3 AND result_json IS NOT NULL",params![id,account,scope],|r|r.get(0)).optional()?;
            let Some(raw) = raw else {return Ok(None)};
            let saved:Receipt = serde_json::from_str(&raw)?;
            if transport != saved.transport {return Ok(None)}
            let mut q = db.prepare("SELECT position,content FROM task_artifacts WHERE task=?1")?;
            let map = q.query_map([id],|r|Ok((r.get::<_,usize>(0)?,r.get::<_,Vec<u8>>(1)?)))?
                .collect::<rusqlite::Result<std::collections::HashMap<_,_>>>()?;
            Ok(Some((saved,map)))
        }).await?;
        let Some((mut saved, mut data)) = data else {return Ok(None)};
        tokio::task::spawn_blocking(move || -> Result<_> {
            let dir = tempfile::tempdir()?;
            let count = saved.files.len();
            let mut attachments = Vec::new();
            for (pos,(mut file,stamp)) in saved.files.into_iter().enumerate() {
                let origin = saved.origins.get(&file.local_path);
                let allowed = if let Some((host,path)) = origin {
                    let roots = dispatch.host_dirs.get(host).unwrap_or(&policy.remote_roots);
                    crate::media::validate_remote_file_path(path).is_ok() && roots.iter().any(|root| {
                        let root = root.trim().trim_end_matches('/');
                        root.starts_with('/') && path.strip_prefix(root).is_some_and(|p|p.starts_with('/'))
                    })
                } else if file.local_path.exists() {
                    stamp.is_some() && fingerprint(&file) == stamp &&
                        crate::orca::validate_outgoing_file_path(&file.local_path,&policy).is_ok()
                } else {
                    policy.permits_missing_snapshot(&file.local_path)
                };
                if !allowed {continue}
                if let Some(bytes) = data.remove(&pos) {
                    if bytes.len() as u64 > policy.max_file_bytes {continue}
                    let path = dir.path().join(format!("{pos}-{}",crate::media::sanitize_filename(&file.file_name)));
                    std::fs::write(&path,bytes)?;
                    file.local_path = path;
                } else if origin.is_some() || !file.local_path.is_file() {continue}
                attachments.push(file);
            }
            let complete = attachments.len()==count;
            if !complete {saved.text.push_str("\n部分附件已更改、过期或不在授权目录，未重发。");}
            Ok(Some(Restored{out:OutgoingMessage{text:saved.text,attachments},complete,_scratch:dir}))
        }).await.map_err(|e|BridgeError::Internal(e.to_string()))?
    }

    pub(crate) async fn task_overview(&self,account:&str) -> Result<Vec<(i64,String,i64)>> {
        let account = account.to_owned();
        self.journal(move |db| {
            let mut q = db.prepare("SELECT id,status,updated FROM bridge_tasks WHERE account=?1 AND status NOT IN ('received','ignored','command') ORDER BY updated DESC,id DESC LIMIT 20")?;
            let rows = q.query_map([account],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    #[cfg(test)]
    pub(crate) async fn recent_tasks(&self, account: &str, scope: &ChatScope) -> Result<String> {
        self.tasks_page(account,scope,1).await
    }

    pub(crate) async fn tasks_page(&self, account: &str, scope: &ChatScope, page:u32) -> Result<String> {
        let page = page.max(1);
        let offset = i64::from(page-1)*12;
        let account = account.to_owned();
        let scope = serde_json::to_string(scope)?;
        self.journal(move |db| {
            let mut q = db.prepare("SELECT id,status FROM bridge_tasks WHERE account=?1 AND scope=?2 AND status NOT IN ('received','ignored','command') ORDER BY id DESC LIMIT 12 OFFSET ?3")?;
            let rows = q.query_map(params![account,scope,offset], |r| Ok((r.get::<_,i64>(0)?, r.get::<_,String>(1)?)))?;
            let mut out = format!("本会话中你的任务 · 第 {page} 页（/tasks 页码）");
            for row in rows {
                let (id,state) = row?;
                let label = match state.as_str() {
                    "recoverable" => "未提交，发送 /resume 编号 可按当前配置恢复",
                    "approval" => "等待确认（卡片有效期 10 分钟）",
                    "waiting" => "等待执行名额，可用 /cancel 编号 取消",
                    "queued" => "排队中",
                    "running" => "处理中",
                    "delivered" => "首轮已送达",
                    "delivery_failed" => "首轮回传失败",
                    "stopped" => "已停止等待，Orca 状态待核实",
                    "cancelled" => "已取消",
                    "rejected" => "未执行",
                    _ => "执行结果待核实，请先检查 Orca",
                };
                out.push_str(&format!("\n#{id}  {label}"));
            }
            Ok(out)
        }).await
    }

    pub(crate) async fn recover_task(&self, id: i64, account: &str, scope: &ChatScope) -> Result<Option<IncomingMessage>> {
        let account = account.to_owned();
        let scope = serde_json::to_string(scope)?;
        self.journal(move |db| {
            let tx = db.transaction()?;
            let raw: Option<String> = tx.query_row("SELECT payload FROM bridge_tasks WHERE id=?1 AND account=?2 AND scope=?3 AND status='recoverable' AND payload IS NOT NULL", params![id,account,scope], |r| r.get(0)).optional()?;
            let Some(raw) = raw else { return Ok(None) };
            let mut msg: IncomingMessage = serde_json::from_str(&raw)?;
            if msg.account_id != account || serde_json::to_string(&msg.scope)? != scope { return Ok(None); }
            msg.req_id = None;
            tx.execute("UPDATE bridge_tasks SET status='received',updated=?2 WHERE id=?1",params![id,Utc::now().timestamp()])?;
            tx.commit()?;
            Ok(Some(msg))
        }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example() -> IncomingMessage {
        IncomingMessage { account_id:"a".into(), msg_id:"m".into(), transport:TransportKind::WsBot, req_id:Some("stale".into()), mentioned:true, scope:ChatScope::Direct{user_id:"alice".into()}, text:"报告".into(), sender_name:None, attachments:vec![], unsupported_msg_type:None, created_at:0 }
    }

    #[tokio::test]
    async fn scoped_stop_exact_subject_fence_survives_restart_and_preserves_unsubmitted_payload() {
        let tmp=tempfile::tempdir().unwrap();
        let path=tmp.path().join("local-stop.db");
        let db=SessionStore::open(&path).unwrap();
        let msg=example();
        db.record_inbound("local-stop".into(),24,Some(msg.clone())).await.unwrap();
        db.task_state(&msg,TaskState::Running).await.unwrap();
        db.begin_run(&msg,"bot:fixture".into(),"session".into(),"cli".into()).await.unwrap();
        db.journal(|conn|{
            conn.execute("UPDATE task_runs SET subject='original-subject',request_id='original-request',
                direct_session='direct-session' WHERE task=1",[])?;
            Ok(())
        }).await.unwrap();
        let make_route=|subject:&str| super::OrcaReplyRoute{
            subject:subject.into(),request_id:Some("original-request".into()),account_id:"a".into(),
            chat_type:"direct".into(),chat_id:"alice".into(),scope_user_id:None,
            session_key:"session".into(),target_label:Some("bot:fixture".into()),sender_handle:None,
            canceled:false,last_sequence:0,delivery_mode:"direct".into(),direct_session_id:Some("direct-session".into()),
        };
        db.upsert_reply_route(make_route("other-subject")).await.unwrap();
        assert!(!db.request_local_stop("b",&msg.scope,"session",1).await.unwrap());
        assert!(!db.request_local_stop("a",&ChatScope::Direct{user_id:"bob".into()},"session",1).await.unwrap());
        assert!(!db.request_local_stop("a",&msg.scope,"other-session",1).await.unwrap());
        assert!(db.request_local_stop("a",&msg.scope,"session",1).await.unwrap());
        assert!(db.local_stop_requested(&msg).await.unwrap());
        assert!(!db.claim_reply_finalization(&msg).await.unwrap());
        // A late route registration (stop happened after bind_pending) cannot
        // reopen the stopped request for background recovery.
        db.upsert_reply_route(make_route("original-subject")).await.unwrap();
        assert!(db.get_reply_route("original-subject".into()).await.unwrap().unwrap().canceled);
        assert!(!db.get_reply_route("other-subject".into()).await.unwrap().unwrap().canceled);
        drop(db);
        let db=SessionStore::open(&path).unwrap();
        db.reconcile_interrupted_tasks().await.unwrap();
        db.journal(|conn|{conn.execute("UPDATE bridge_tasks SET updated=1 WHERE id=1",[])?;Ok(())}).await.unwrap();
        db.cleanup_tasks(0).await.unwrap();
        let fence=db.unresolved_stop_for_target("BOT:fixture","unrelated").await.unwrap().unwrap();
        assert_eq!(fence.task,1);
        assert_eq!(fence.request,"original-request");
        assert_eq!(fence.status,"unknown");
        assert!(db.get_reply_route("original-subject".into()).await.unwrap().unwrap().canceled);
        // Recoverability after capacity claim must retain original text.
        let mut later=msg.clone();later.msg_id="later".into();later.text="later original input".into();
        db.record_inbound("later".into(),24,Some(later.clone())).await.unwrap();
        db.task_state(&later,TaskState::Running).await.unwrap();
        db.defer_unsubmitted_after_fence(&later).await.unwrap();
        let resumed=db.recover_task(2,"a",&later.scope).await.unwrap().unwrap();
        assert_eq!(resumed.text,later.text);
        let mut stale=fence.clone();stale.request="different-request".into();
        assert!(!db.confirm_local_stop_finished(&stale).await.unwrap());
        assert!(db.confirm_local_stop_finished(&fence).await.unwrap());
        assert!(db.unresolved_stop_for_target("bot:fixture","session").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn approval_order_is_isolated_by_account_scope_and_shared_room_and_restart_releases_gate() {
        use crate::config::GroupIsolation;
        let db=SessionStore::open_in_memory().unwrap();
        let mut first=example();
        first.scope=ChatScope::Group{chat_id:"room".into(),user_id:"alice".into()};
        db.record_inbound("first".into(),24,Some(first.clone())).await.unwrap();
        db.task_state(&first,TaskState::Approval).await.unwrap();
        let mut second=first.clone();
        second.msg_id="second".into();
        second.scope=ChatScope::Group{chat_id:"room".into(),user_id:"bob".into()};
        db.record_inbound("second".into(),24,Some(second.clone())).await.unwrap();
        assert_eq!(db.ingress_order(&second,GroupIsolation::PerUser).await.unwrap(),(Some(2),None));
        assert_eq!(db.ingress_order(&second,GroupIsolation::SharedRoom).await.unwrap(),(Some(2),Some(1)));
        let mut other=second.clone();other.msg_id="other".into();other.account_id="b".into();
        db.record_inbound("other".into(),24,Some(other.clone())).await.unwrap();
        assert_eq!(db.ingress_order(&other,GroupIsolation::SharedRoom).await.unwrap().1,None);
        let mut different=second.clone();different.msg_id="different-room".into();
        different.scope=ChatScope::Group{chat_id:"room-two".into(),user_id:"bob".into()};
        db.record_inbound("different".into(),24,Some(different.clone())).await.unwrap();
        assert_eq!(db.ingress_order(&different,GroupIsolation::SharedRoom).await.unwrap().1,None);
        db.task_state(&second,TaskState::Queued).await.unwrap();
        assert_eq!(db.reconcile_interrupted_tasks().await.unwrap(),4);
        let rows=db.task_rows("a",None,None,1,None).await.unwrap();
        assert!(rows.iter().all(|r|r["status"]=="recoverable"));
        let mut after=second.clone();after.msg_id="after-restart".into();
        db.record_inbound("after".into(),24,Some(after.clone())).await.unwrap();
        assert_eq!(db.ingress_order(&after,GroupIsolation::SharedRoom).await.unwrap().1,None);
    }

    #[tokio::test]
    async fn restart_only_recovers_unsubmitted_work_once_for_original_owner() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("test.db");
        let msg = example();
        let db = SessionStore::open(&path).unwrap();
        assert!(db.record_inbound("k".into(),24,Some(msg.clone())).await.unwrap());
        assert!(!db.record_inbound("k".into(),24,Some(msg.clone())).await.unwrap());
        db.task_state(&msg,crate::session::TaskState::Queued).await.unwrap();
        drop(db);
        let db = SessionStore::open(path).unwrap();
        assert_eq!(db.reconcile_interrupted_tasks().await.unwrap(),1);
        assert!(db.recover_task(1,"b",&msg.scope).await.unwrap().is_none());
        assert!(db.recover_task(1,"a",&ChatScope::Direct{user_id:"bob".into()}).await.unwrap().is_none());
        assert!(db.recover_task(1,"a",&msg.scope).await.unwrap().unwrap().req_id.is_none());
        assert!(db.recover_task(1,"a",&msg.scope).await.unwrap().is_none());
        db.task_state(&msg,crate::session::TaskState::Running).await.unwrap();
        db.reconcile_interrupted_tasks().await.unwrap();
        assert!(db.recover_task(1,"a",&msg.scope).await.unwrap().is_none());
        assert!(db.recent_tasks("a",&msg.scope).await.unwrap().contains("待核实"));
    }

    #[tokio::test]
    async fn resend_is_scoped_and_rechecks_current_permissions() {
        let db = SessionStore::open_in_memory().unwrap();
        let mut msg=example();
        db.record_inbound("k".into(),24,Some(msg.clone())).await.unwrap();
        let dir=tempfile::tempdir().unwrap();
        let path=dir.path().join("report.txt");
        std::fs::write(&path,"report").unwrap();
        let file=OutgoingAttachment{file_name:"report.txt".into(),local_path:path.clone(),kind:crate::types::MediaKind::File};
        db.archive_result(&msg,"text",&[file],Default::default()).await.unwrap();
        let policy=crate::orca::FileMarkPolicy::for_bridge(dir.path(),1024,&[]);
        assert_eq!(db.receipt(1,&msg,policy.clone(),Default::default()).await.unwrap().unwrap().attachments.len(),1);
        let other=crate::orca::FileMarkPolicy::for_bridge(&dir.path().join("other"),1024,&[]);
        assert!(db.receipt(1,&msg,other,Default::default()).await.unwrap().unwrap().attachments.is_empty());
        std::fs::write(&path,"modified data").unwrap();
        assert!(db.receipt(1,&msg,policy.clone(),Default::default()).await.unwrap().unwrap().attachments.is_empty());
        std::fs::remove_file(&path).unwrap();
        let recovered = db.receipt(1,&msg,policy.clone(),Default::default()).await.unwrap().unwrap();
        assert_eq!(std::fs::read(&recovered.attachments[0].local_path).unwrap(),b"report");
        msg.account_id="another".into();
        assert!(db.receipt(1,&msg,policy,Default::default()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn scoped_output_snapshot_replay_rechecks_current_session_and_root() {
        let db=SessionStore::open_in_memory().unwrap();
        let msg=example();
        db.record_inbound("scoped-output".into(),24,Some(msg.clone())).await.unwrap();
        let tmp=tempfile::tempdir().unwrap();
        // The host temp directory may be reached through a symlink (macOS /var).
        let base=std::fs::canonicalize(tmp.path()).unwrap();
        let output=base.join("out");
        std::fs::create_dir(&output).unwrap();
        let id=format!("orca-{}",uuid::Uuid::new_v4());
        let other_id=format!("orca-{}",uuid::Uuid::new_v4());
        let scoped=crate::output_scope::ScopedOutputRoot::for_session(output.to_str().unwrap(),&id,true).unwrap();
        let _other=crate::output_scope::ScopedOutputRoot::for_session(output.to_str().unwrap(),&other_id,true).unwrap();
        let path=scoped.path().join("report.txt");
        std::fs::write(&path,b"artifact").unwrap();
        let att=OutgoingAttachment{file_name:"report.txt".into(),local_path:path.clone(),kind:crate::types::MediaKind::File};
        db.archive_result(&msg,"result",&[att],Default::default()).await.unwrap();
        let policy=crate::orca::FileMarkPolicy::for_bridge(&base.join("attachments").join(&id),1024,&[])
            .with_session_output(output.to_str().unwrap(),&id);
        let other=crate::orca::FileMarkPolicy::for_bridge(&base.join("attachments").join(&other_id),1024,&[])
            .with_session_output(output.to_str().unwrap(),&other_id);
        assert_eq!(db.receipt(1,&msg,policy.clone(),Default::default()).await.unwrap().unwrap().attachments.len(),1);
        assert!(db.receipt(1,&msg,other.clone(),Default::default()).await.unwrap().unwrap().attachments.is_empty());
        std::fs::remove_file(&path).unwrap();
        let saved=db.receipt(1,&msg,policy.clone(),Default::default()).await.unwrap().unwrap();
        assert_eq!(saved.attachments.len(),1);
        assert_eq!(std::fs::read(&saved.attachments[0].local_path).unwrap(),b"artifact");
        assert!(db.receipt(1,&msg,other,Default::default()).await.unwrap().unwrap().attachments.is_empty());
        let revoked=crate::orca::FileMarkPolicy::for_bridge(&base.join("attachments").join(&id),1024,&[]);
        assert!(db.receipt(1,&msg,revoked,Default::default()).await.unwrap().unwrap().attachments.is_empty());
    }

    #[tokio::test]
    async fn retry_only_reissues_rejected_work_and_retains_parent() {
        let db = SessionStore::open_in_memory().unwrap();
        let msg = example();
        db.record_inbound("k".into(),24,Some(msg.clone())).await.unwrap();
        let mut cmd = msg.clone();
        cmd.msg_id = "new".into();
        cmd.text = "/retry 1".into();
        db.record_inbound("k2".into(),24,Some(cmd.clone())).await.unwrap();
        db.task_state(&cmd,TaskState::Command).await.unwrap();
        assert!(db.child_request(1,&cmd,"session",None).await.unwrap().is_none());
        db.task_state(&msg,TaskState::Rejected).await.unwrap();
        let child = db.child_request(1,&cmd,"session",None).await.unwrap().unwrap();
        assert_eq!(child.text,msg.text);
        assert!(db.child_request(1,&cmd,"session",None).await.unwrap().is_none());
        db.task_state(&child,TaskState::Running).await.unwrap();
        db.begin_run(&child,"bot:X".into(),"session".into(),"mail".into()).await.unwrap();
        db.task_state(&child,TaskState::DeliveryFailed).await.unwrap();
        let rows=db.task_rows("a",Some(&msg.scope),Some(2),1,None).await.unwrap();
        assert_eq!(rows[0]["parent"],1);
        assert_eq!(rows[0]["execution"],"completed");
        assert_eq!(rows[0]["delivery"],"delivery_failed");
        assert!(db.task_rows("other",None,None,1,None).await.unwrap().is_empty());
        db.manual_delivery(&child,2,true).await.unwrap();
        assert!(db.task_rows("a",None,None,1,Some("delivered".into())).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cleanup_keeps_active_work_but_removes_old_results() {
        let db=SessionStore::open_in_memory().unwrap();
        let msg=example();
        db.record_inbound("k".into(),24,Some(msg.clone())).await.unwrap();
        db.task_state(&msg,crate::session::TaskState::Queued).await.unwrap();
        db.journal(|conn| {conn.execute("UPDATE bridge_tasks SET updated=1",[])?;Ok(())}).await.unwrap();
        db.cleanup_tasks(24).await.unwrap();
        assert_eq!(db.queued_message_id(1,"a",&msg.scope).await.unwrap(),Some("m".into()));
        db.task_state(&msg,crate::session::TaskState::Delivered).await.unwrap();
        db.journal(|conn| {conn.execute("UPDATE bridge_tasks SET updated=1",[])?;Ok(())}).await.unwrap();
        db.cleanup_tasks(24).await.unwrap();
        assert!(db.task_overview("a").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn waiting_claim_cancel_and_timeout_are_exclusive() {
        let db = SessionStore::open_in_memory().unwrap();
        let mut msg = example();
        for id in 1..=100 {
            msg.msg_id = format!("wait-{id}");
            assert!(db.record_inbound(msg.msg_id.clone(),24,Some(msg.clone())).await.unwrap());
            db.task_state(&msg,TaskState::Waiting).await.unwrap();
            assert!(!db.admin_cancel_waiter(id,"other".into()).await.unwrap());
            assert!(!db.cancel_waiter(id,"a",&ChatScope::Direct{user_id:"bob".into()}).await.unwrap());
            let (claimed,cancelled,expired) = tokio::join!(
                db.claim_waiter(&msg), db.cancel_waiter(id,"a",&msg.scope), db.expire_waiter(&msg)
            );
            assert_eq!([claimed.unwrap(),cancelled.unwrap(),expired.unwrap()].into_iter().filter(|v|*v).count(),1);
            assert!(!db.is_waiting(&msg).await.unwrap());
        }
    }

    #[tokio::test]
    async fn restart_and_late_updates_preserve_terminal_states() {
        let db = SessionStore::open_in_memory().unwrap();
        let msg = example();
        db.record_inbound("wait".into(),24,Some(msg.clone())).await.unwrap();
        db.task_state(&msg,TaskState::Waiting).await.unwrap();
        assert_eq!(db.reconcile_interrupted_tasks().await.unwrap(),1);
        assert!(!db.claim_waiter(&msg).await.unwrap());
        assert!(db.recover_task(1,"a",&msg.scope).await.unwrap().is_some());
        db.task_state(&msg,TaskState::Delivered).await.unwrap();
        db.task_state(&msg,TaskState::Unknown).await.unwrap();
        assert_eq!(db.task_rows("a",None,None,1,None).await.unwrap()[0]["status"],"delivered");
    }

    #[tokio::test]
    async fn target_stop_is_refused_when_shared_across_accounts() {
        let db = SessionStore::open_in_memory().unwrap();
        let mut msg = example();
        for account in ["a","b"] {
            msg.account_id = account.into();
            db.record_inbound(account.into(),24,Some(msg.clone())).await.unwrap();
            db.task_state(&msg,TaskState::Running).await.unwrap();
            db.begin_run(&msg,"bot:X".into(),account.into(),"mail".into()).await.unwrap();
            assert_eq!(db.can_interrupt(1,"bot:x").await.unwrap(),account=="a");
        }
        assert!(!db.can_interrupt(1,"bot:y").await.unwrap());
        assert!(!db.can_interrupt(2,"bot:x").await.unwrap());
    }

    #[tokio::test]
    async fn quota_evicts_whole_oldest_task() {
        let db = SessionStore::open_in_memory().unwrap();
        db.journal(|db| {
            let tx = db.transaction()?;
            tx.execute_batch("INSERT INTO task_artifacts VALUES(1,0,zeroblob(3)),(1,1,zeroblob(2)),(2,0,zeroblob(4))")?;
            trim_snapshots(&tx,7)?;
            assert_eq!(tx.query_row("SELECT SUM(length(content)) FROM task_artifacts",[],|r|r.get::<_,i64>(0))?,4);
            trim_snapshots(&tx,0)?;
            assert_eq!(tx.query_row("SELECT COUNT(*) FROM task_artifacts",[],|r|r.get::<_,i64>(0))?,0);
            Ok(())
        }).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires local config and a readable bridge database"]
    async fn verify_installed_database_copy() {
        let cfg = crate::config::AppConfig::load("config.toml").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("copy.db");
        let src = Connection::open_with_flags(&cfg.sqlite.path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        src.execute("VACUUM INTO ?1",[path.to_str().unwrap()]).unwrap();
        drop(src);
        for _ in 0..2 {
            let db = SessionStore::open(&path).unwrap();
            db.reconcile_interrupted_tasks().await.unwrap();
            db.journal(|conn| {
                assert_eq!(conn.query_row("PRAGMA integrity_check",[],|r|r.get::<_,String>(0))?,"ok");
                Ok(())
            }).await.unwrap();
        }
    }

    #[tokio::test]
    async fn enqueue_rollback_allows_retry() {
        let db = SessionStore::open_in_memory().unwrap();
        assert!(db.record_inbound("k".into(),24,Some(example())).await.unwrap());
        db.remove_processed_msg("k".into()).await.unwrap();
        assert!(db.record_inbound("k".into(),24,Some(example())).await.unwrap());
    }
}
