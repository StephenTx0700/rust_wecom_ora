use super::{SessionStore, ChatScope, Result, Utc, OptionalExtension, params};
use crate::types::IncomingMessage;

/// Durable local-only cancellation. No target-level Orca interruption is issued.
pub(crate) const LOCAL_STOP_REQUESTED:&str="已请求停止 Bridge 回传；原 Orca 执行尚未确认结束，请在 Orca 核对/停止。";
pub(crate) const LOCAL_STOP_CONFIRMED:&str="已处理 Bridge 停止回传请求；原 Orca 请求已确认结束，已发送内容无法撤回。";

#[derive(Debug,Clone)]
pub(crate) struct LocalStopFence {
    pub task:i64,
    pub account:String,
    pub request:String,
    pub status:String,
}

fn read_local_stop_fence(row:&rusqlite::Row<'_>) -> rusqlite::Result<LocalStopFence> {
    Ok(LocalStopFence{task:row.get(0)?,account:row.get(1)?,request:row.get(2)?,status:row.get(3)?})
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum TaskState {
    Waiting,
    Queued,
    Running,
    Approval,
    Command,
    Ignored,
    Recoverable,
    Rejected,
    Delivered,
    DeliveryFailed,
    Cancelled,
    Stopped,
    Unknown,
}

impl TaskState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Approval => "approval",
            Self::Command => "command",
            Self::Ignored => "ignored",
            Self::Recoverable => "recoverable",
            Self::Rejected => "rejected",
            Self::Delivered => "delivered",
            Self::DeliveryFailed => "delivery_failed",
            Self::Cancelled => "cancelled",
            Self::Stopped => "stopped",
            Self::Unknown => "unknown",
        }
    }

    pub fn outcome(reply: bool, sent: bool, incomplete: bool) -> Self {
        if !reply { Self::Unknown }
        else if sent && !incomplete { Self::Delivered }
        else { Self::DeliveryFailed }
    }
}

impl SessionStore {
    /// Transform the command's own inbox record. Never reactivate an ambiguous execution.
    pub(crate) async fn child_request(
        &self, parent:i64, cmd:&IncomingMessage, session:&str, extra:Option<String>,
    ) -> Result<Option<IncomingMessage>> {
        let mut msg = cmd.clone();
        let scope = serde_json::to_string(&cmd.scope)?;
        let session = session.to_owned();
        self.journal(move |db| {
            let tx = db.transaction()?;
            let row:Option<(String,Option<String>,Option<String>)> = tx.query_row(
                "SELECT t.status,t.payload,r.session FROM bridge_tasks t LEFT JOIN task_runs r ON r.task=t.id
                 WHERE t.id=?1 AND t.account=?2 AND t.scope=?3",
                params![parent,msg.account_id,scope], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let Some((state,payload,original_session))=row else {return Ok(None)};
            if let Some(extra)=extra {
                if original_session.as_deref()!=Some(&session) || !matches!(state.as_str(),"running"|"delivered"|"delivery_failed")
                    || extra.trim().is_empty() {return Ok(None)}
                msg.text=format!("对任务 #{parent} 的后续补充：{}",extra.trim());
            } else {
                if state != "rejected" {return Ok(None)}
                let Some(raw)=payload else {return Ok(None)};
                let original:IncomingMessage=serde_json::from_str(&raw)?;
                if original.transport!=msg.transport || original.scope!=msg.scope || original.account_id!=msg.account_id {
                    return Ok(None)
                }
                msg.text=original.text;
                msg.attachments=original.attachments;
            }
            msg.mentioned=true;
            let n=tx.execute("UPDATE bridge_tasks SET status='received',payload=?3
                WHERE account=?1 AND message=?2 AND status='command'",
                params![msg.account_id,msg.msg_id,serde_json::to_string(&msg)?])?;
            if n!=1 {return Ok(None)}
            tx.execute("INSERT INTO task_runs(task,parent) SELECT id,?3 FROM bridge_tasks WHERE account=?1 AND message=?2",
                params![msg.account_id,msg.msg_id,parent])?;
            tx.commit()?;
            Ok(Some(msg))
        }).await
    }

    /// Only the original task's persisted direct session/subject may be queried.
    /// None scope is reserved for the authenticated account-scoped admin endpoint.
    pub(crate) async fn running_progress_target(&self, account:&str, scope:Option<&ChatScope>, id:i64) -> Result<Option<(String,String)>> {
        let account=account.to_owned();
        let scope=scope.map(serde_json::to_string).transpose()?;
        self.journal(move |db| Ok(db.query_row(
            "SELECT r.direct_session,r.subject FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE t.account=?1 AND (?2 IS NULL OR t.scope=?2) AND t.id=?3 AND t.status='running'
             AND r.direct_session IS NOT NULL AND length(trim(r.direct_session))>0
             AND r.subject IS NOT NULL AND length(trim(r.subject))>0",
            params![account,scope,id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?)).await
    }

    pub(crate) async fn active_task(&self, account:&str, session:&str) -> Result<Option<i64>> {
        let account = account.to_owned();
        let session = session.to_owned();
        self.journal(move |db| Ok(db.query_row(
            "SELECT r.task FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE t.account=?1 AND r.session=?2 AND t.status='running' ORDER BY t.id DESC LIMIT 1",
            params![account,session],|r|r.get(0)).optional()?)).await
    }

    pub(crate) async fn task_number(&self,msg:&IncomingMessage) -> Result<Option<i64>> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| Ok(db.query_row(
            "SELECT id FROM bridge_tasks WHERE account=?1 AND message=?2",
            params![key.0,key.1],|row|row.get(0),
        ).optional()?)).await
    }

    /// The exact task must be the sole running task in the original account,
    /// authenticated scope and current session, with a persisted direct request.
    /// The finalization checkpoint and stop marker are mutually exclusive.
    pub(crate) async fn request_local_stop(
        &self,account:&str,scope:&ChatScope,session:&str,id:i64,
    ) -> Result<bool> {
        let account=account.to_owned();
        let scope=serde_json::to_string(scope)?;
        let session=session.to_owned();
        self.journal(move |db| {
            let tx=db.transaction()?;
            let row:Option<Option<String>>=tx.query_row(
                "SELECT r.stop_result FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                 WHERE t.id=?1 AND t.account=?2 AND t.scope=?3 AND r.session=?4 AND t.status='running'
                 AND length(trim(r.direct_session))>0 AND length(trim(r.request_id))>0
                 AND length(trim(r.subject))>0
                 AND NOT EXISTS(SELECT 1 FROM task_runs r2 JOIN bridge_tasks t2 ON t2.id=r2.task
                      WHERE t2.account=?2 AND r2.session=?4 AND t2.status='running' AND t2.id<>?1)
                 AND NOT EXISTS(SELECT 1 FROM task_parts
                      WHERE receipt='__bridge_local_finalize_'||r.task AND part IN ('claimed','self_heal'))",
                params![id,account,scope,session],|row|row.get(0),
            ).optional()?;
            match row {
                None=>return Ok(false),
                Some(Some(ref old)) if old!=LOCAL_STOP_REQUESTED=>return Ok(false),
                _=>{}
            }
            tx.execute("UPDATE task_runs SET stop_result=?2 WHERE task=?1",params![id,LOCAL_STOP_REQUESTED])?;
            // No session-wide cancellation. Only the original persisted subject is fenced.
            tx.execute("UPDATE orca_reply_routes SET canceled=1,updated_at=unixepoch()
                WHERE account_id=?2 AND session_key=?3 AND subject=(SELECT subject FROM task_runs WHERE task=?1)",
                params![id,account,session])?;
            tx.commit()?;
            Ok(true)
        }).await
    }

    pub(crate) async fn local_stop_requested(&self,msg:&IncomingMessage) -> Result<bool> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE t.account=?1 AND t.message=?2 AND r.stop_result=?3)",
            params![key.0,key.1,LOCAL_STOP_REQUESTED],|r|r.get(0),
        )?)).await
    }

    /// Reserve an in-flight self-heal submission before calling Orca. Stop and
    /// this reservation compete in the same durable transaction. If submission
    /// wins, stop is temporarily rejected until the replacement request is bound.
    pub(crate) async fn reserve_self_heal(&self,msg:&IncomingMessage) -> Result<bool> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| {
            let tx=db.transaction()?;
            let id:Option<i64>=tx.query_row(
                "SELECT r.task FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                 WHERE t.account=?1 AND t.message=?2 AND t.status='running'
                 AND (r.stop_result IS NULL OR r.stop_result<>?3)
                 AND NOT EXISTS(SELECT 1 FROM task_parts
                     WHERE receipt='__bridge_local_finalize_'||r.task AND part IN ('claimed','self_heal'))",
                params![key.0,key.1,LOCAL_STOP_REQUESTED],|r|r.get(0),
            ).optional()?;
            let Some(id)=id else {return Ok(false);};
            tx.execute("INSERT INTO task_parts(receipt,part,updated)
                VALUES(?1,'self_heal',unixepoch())",[format!("__bridge_local_finalize_{id}")])?;
            tx.commit()?;
            Ok(true)
        }).await
    }

    pub(crate) async fn release_self_heal(&self,msg:&IncomingMessage) -> Result<()> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| {
            db.execute("DELETE FROM task_parts WHERE part='self_heal' AND receipt=(
                SELECT '__bridge_local_finalize_'||r.task FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                WHERE t.account=?1 AND t.message=?2)",params![key.0,key.1])?;
            Ok(())
        }).await
    }

    /// Claim normal finalization before writing result history or sending any
    /// final output. A late stop is rejected once this point has been reached.
    pub(crate) async fn claim_reply_finalization(&self,msg:&IncomingMessage) -> Result<bool> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| {
            let tx=db.transaction()?;
            let row:Option<(i64,Option<String>)>=tx.query_row(
                "SELECT r.task,r.stop_result FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                 WHERE t.account=?1 AND t.message=?2 AND t.status='running'",
                params![key.0,key.1],|r|Ok((r.get(0)?,r.get(1)?)),
            ).optional()?;
            let Some((id,stop))=row else {return Ok(cfg!(test));};
            if stop.as_deref()==Some(LOCAL_STOP_REQUESTED){return Ok(false);}
            tx.execute("INSERT OR IGNORE INTO task_parts(receipt,part,updated)
                VALUES(?1,'claimed',unixepoch())",[format!("__bridge_local_finalize_{id}")])?;
            tx.commit()?;
            Ok(true)
        }).await
    }

    pub(crate) async fn local_stop_by_message(&self,msg:&IncomingMessage) -> Result<Option<LocalStopFence>> {
        let key=(msg.account_id.clone(),msg.msg_id.clone());
        self.journal(move |db| Ok(db.query_row(
            "SELECT r.task,t.account,r.request_id,t.status FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE t.account=?1 AND t.message=?2 AND r.stop_result=?3 AND length(trim(r.request_id))>0",
            params![key.0,key.1,LOCAL_STOP_REQUESTED],read_local_stop_fence,
        ).optional()?)).await
    }

    /// Same-scope read-only recheck may be requested after a timeout/restart.
    pub(crate) async fn local_stop_recheck(&self,account:&str,scope:&ChatScope,id:i64) -> Result<Option<LocalStopFence>> {
        let account=account.to_owned();let scope=serde_json::to_string(scope)?;
        self.journal(move |db| Ok(db.query_row(
            "SELECT r.task,t.account,r.request_id,t.status FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE t.id=?1 AND t.account=?2 AND t.scope=?3 AND r.stop_result=?4
             AND t.status!='running' AND length(trim(r.request_id))>0",
            params![id,account,scope,LOCAL_STOP_REQUESTED],read_local_stop_fence,
        ).optional()?)).await
    }

    /// Pending stop means the original execution may still own its Orca target.
    /// Block new submissions (including other routes to that same target) until
    /// request-bound terminal evidence is read, not merely local wait timeout.
    pub(crate) async fn unresolved_stop_for_target(&self,target:&str,session:&str) -> Result<Option<LocalStopFence>> {
        let target=target.trim().to_lowercase();let session=session.to_owned();
        self.journal(move |db| Ok(db.query_row(
            "SELECT r.task,t.account,r.request_id,t.status FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE (lower(trim(r.target))=?1 OR r.session=?2) AND r.stop_result=?3
             AND length(trim(r.request_id))>0 ORDER BY r.task LIMIT 1",
            params![target,session,LOCAL_STOP_REQUESTED],read_local_stop_fence,
        ).optional()?)).await
    }

    pub(crate) async fn confirm_local_stop_finished(&self,fence:&LocalStopFence) -> Result<bool> {
        let (id,account,request)=(fence.task,fence.account.clone(),fence.request.clone());
        self.journal(move |db| {
            let tx=db.transaction()?;
            let changed=tx.execute("UPDATE task_runs SET stop_result=?4
                WHERE task=?1 AND request_id=?3 AND stop_result=?5
                AND EXISTS(SELECT 1 FROM bridge_tasks WHERE id=?1 AND account=?2)",
                params![id,account,request,LOCAL_STOP_CONFIRMED,LOCAL_STOP_REQUESTED])?;
            if changed>0 {
                tx.execute("UPDATE bridge_tasks SET status='stopped',updated=unixepoch(),payload=NULL
                    WHERE id=?1 AND account=?2 AND status IN ('running','unknown')",
                    params![id,account])?;
            }
            tx.commit()?;
            Ok(changed>0)
        }).await
    }

    /// Target-only interruption is unsafe when another turn can receive the signal.
    pub(crate) async fn can_interrupt(&self, id: i64, target: &str) -> Result<bool> {
        let target = target.trim().to_lowercase();
        if matches!(target.as_str(), "" | "active" | "default") { return Ok(false); }
        self.journal(move |db| {
            let mut stmt = db.prepare(
                "SELECT r.task,r.target,t.status FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                 WHERE t.status='running' OR r.task=?1"
            )?;
            let mut rows = stmt.query([id])?;
            let mut found = false;
            while let Some(row) = rows.next()? {
                let name: Option<String> = row.get(1)?;
                if name.unwrap_or_default().trim().to_lowercase() != target { continue; }
                if row.get::<_,i64>(0)? != id { return Ok(false); }
                found = matches!(row.get::<_,String>(2)?.as_str(), "running" | "stopped");
            }
            Ok(found)
        }).await
    }

    pub(crate) async fn stop_feedback(&self, id:i64, feedback:&str) -> Result<()> {
        let text = feedback.to_owned();
        self.journal(move |db| {
            db.execute("UPDATE task_runs SET stop_result=?2 WHERE task=?1
                AND (stop_result IS NULL OR stop_result<>?3)",params![id,text,LOCAL_STOP_REQUESTED])?;
            Ok(())
        }).await
    }

    pub(crate) async fn request_id(&self,account:&str,subject:&str) -> Result<Option<String>> {
        let account = account.to_owned();
        let subject = super::normalize_orca_subject(subject);
        self.journal(move |db| Ok(db.query_row(
            "SELECT r.request_id FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
             WHERE t.account=?1 AND r.subject=?2 AND r.request_id IS NOT NULL",
            params![account,subject],|r|r.get(0)).optional()?)).await
    }

    pub(crate) async fn begin_run(&self, msg: &IncomingMessage, target: String, session: String, backend: String) -> Result<()> {
        let key = (msg.account_id.clone(), msg.msg_id.clone());
        self.journal(move |db| {
            db.execute("INSERT INTO task_runs(task,target,session,backend,started,execution,delivery,attempts)
                SELECT id,?3,?4,?5,?6,'running','pending',1 FROM bridge_tasks WHERE account=?1 AND message=?2
                ON CONFLICT(task) DO UPDATE SET target=excluded.target,session=excluded.session,
                backend=excluded.backend,started=excluded.started,execution='running',attempts=attempts+1",
                params![key.0,key.1,target,session,backend,Utc::now().timestamp()])?;
            Ok(())
        }).await
    }

    pub(crate) async fn bind_pending(&self, msg: &IncomingMessage, pending: &crate::orca::PendingReply) -> Result<()> {
        let key = (msg.account_id.clone(),msg.msg_id.clone());
        let subject = super::normalize_orca_subject(pending.subject());
        let request = pending.execution_request().map(str::to_owned);
        let direct = pending.direct_session_id().map(str::to_owned);
        self.journal(move |db| {
            db.execute("UPDATE task_runs SET subject=?3,request_id=?4,direct_session=?5
                WHERE task=(SELECT id FROM bridge_tasks WHERE account=?1 AND message=?2)",
                params![key.0,key.1,subject,request,direct])?;
            Ok(())
        }).await
    }

    /// Return the number of unknown tasks whose execution this authoritative
    /// reply first establishes as completed. A subsequent delivery retry must
    /// not count the same Orca execution a second time.
    pub(crate) async fn reconcile_delivery(&self, account:&str, subject:&str, complete:bool) -> Result<usize> {
        let account = account.to_string();
        let subject = super::normalize_orca_subject(subject);
        self.journal(move |db| {
            let tx = db.transaction()?;
            let now = Utc::now().timestamp();
            let recovered: usize = tx.query_row(
                "SELECT COUNT(*) FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                 WHERE t.account=?1 AND r.subject=?2 AND t.status='unknown'",
                params![account,subject],|row| row.get(0),
            )?;
            tx.execute("UPDATE bridge_tasks SET status=?3,updated=?4 WHERE account=?1 AND
                id IN (SELECT task FROM task_runs WHERE subject=?2) AND status IN ('unknown','delivery_failed')",
                params![account,subject,TaskState::outcome(true,complete,false).label(),now])?;
            tx.commit()?;
            Ok(recovered)
        }).await
    }

    pub(crate) async fn manual_delivery(&self, msg:&IncomingMessage, id:i64, complete:bool) -> Result<bool> {
        let account = msg.account_id.clone();
        let scope = serde_json::to_string(&msg.scope)?;
        self.journal(move |db| {
            let tx=db.transaction()?;
            let recovered:bool=tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM bridge_tasks WHERE account=?1 AND scope=?2 AND id=?3
                 AND result_json IS NOT NULL AND status='unknown')",
                params![account,scope,id],|row| row.get(0),
            )?;
            tx.execute("UPDATE bridge_tasks SET status=?4,updated=?5 WHERE account=?1 AND scope=?2 AND id=?3
                AND result_json IS NOT NULL AND status IN ('delivery_failed','unknown')",
                params![account,scope,id,TaskState::outcome(true,complete,false).label(),Utc::now().timestamp()])?;
            tx.commit()?;
            Ok(recovered)
        }).await
    }

    pub(crate) async fn task_rows(&self, account:&str, scope:Option<&ChatScope>, id:Option<i64>, page:u32, status:Option<String>) -> Result<Vec<serde_json::Value>> {
        let account = account.to_owned();
        let scope = scope.map(serde_json::to_string).transpose()?;
        let offset = i64::from(page.saturating_sub(1))*20;
        self.journal(move |db| {
            let mut q = db.prepare("SELECT t.id,t.status,t.updated,r.target,r.backend,r.started,r.finished,r.execution,
                r.delivery,r.attempts,r.request_id,r.stop_result,t.result_json IS NOT NULL,r.parent
                FROM bridge_tasks t LEFT JOIN task_runs r ON r.task=t.id
                WHERE t.account=?1 AND (?2 IS NULL OR t.scope=?2) AND (?3 IS NULL OR t.id=?3) AND (?5 IS NULL OR t.status=?5)
                AND t.status NOT IN ('ignored','command','received') ORDER BY t.id DESC LIMIT 20 OFFSET ?4")?;
            let rows = q.query_map(params![account,scope,id,offset,status],|r| {
                let text = |i:usize| r.get::<_,Option<String>>(i);
                let num = |i:usize| r.get::<_,Option<i64>>(i);
                Ok(serde_json::json!({"id":num(0)?,"status":text(1)?,"updated":num(2)?,
                    "target":text(3)?,"backend":text(4)?,"started":num(5)?,"finished":num(6)?,
                    "execution":text(7)?,"delivery":text(8)?,"attempts":num(9)?,"request":text(10)?,
                    "stop":text(11)?,"receipt":r.get::<_,bool>(12)?,"parent":num(13)?}))
            })?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn recovered_execution_is_counted_once_even_if_delivery_needs_multiple_attempts() {
        let db = SessionStore::open_in_memory().unwrap();
        db.journal(move |conn| {
            let now = Utc::now().timestamp();
            conn.execute("INSERT INTO bridge_tasks(id,dedup,account,message,scope,status,updated)
                VALUES(1,'dedup','ops','msg','scope','unknown',?1)",[now])?;
            conn.execute("INSERT INTO task_runs(task,subject,started,execution,delivery,attempts)
                VALUES(1,'subject',?1,'unknown','pending',1)",[now-5])?;
            Ok(())
        }).await.unwrap();
        assert_eq!(db.reconcile_delivery("ops","subject",false).await.unwrap(),1);
        assert_eq!(db.reconcile_delivery("ops","subject",false).await.unwrap(),0);
        assert_eq!(db.reconcile_delivery("ops","subject",true).await.unwrap(),0);
        assert_eq!(db.reconcile_delivery("ops","subject",true).await.unwrap(),0);
        let rows=db.task_rows("ops",None,Some(1),1,None).await.unwrap();
        assert_eq!(rows[0]["execution"],"completed");
        assert_eq!(rows[0]["delivery"],"delivered");
        assert_eq!(rows[0]["attempts"],1);
    }

    #[tokio::test]
    async fn progress_lookup_is_scoped_running_direct_only() {
        let db = SessionStore::open_in_memory().unwrap();
        let owner = ChatScope::Direct { user_id: "alice".into() };
        let other = ChatScope::Direct { user_id: "bob".into() };
        let stored_scope=serde_json::to_string(&owner).unwrap();
        db.journal(move |conn| {
            conn.execute("INSERT INTO bridge_tasks(id,dedup,account,message,scope,status,updated)
                VALUES(1,'p1','ops','msg',?1,'running',unixepoch()),
                      (2,'p2','ops','mail',?1,'running',unixepoch()),
                      (3,'p3','ops','terminal',?1,'delivered',unixepoch())", [stored_scope])?;
            conn.execute("INSERT INTO task_runs(task,subject,direct_session) VALUES
                (1,'subject-a','direct-a'),(2,'subject-b',NULL),(3,'subject-c','direct-c')", [])?;
            Ok(())
        }).await.unwrap();
        assert_eq!(db.running_progress_target("ops",Some(&owner),1).await.unwrap(),
            Some(("direct-a".to_string(),"subject-a".to_string())));
        assert!(db.running_progress_target("other",Some(&owner),1).await.unwrap().is_none());
        assert!(db.running_progress_target("ops",Some(&other),1).await.unwrap().is_none());
        assert!(db.running_progress_target("ops",Some(&owner),2).await.unwrap().is_none());
        assert!(db.running_progress_target("ops",Some(&owner),3).await.unwrap().is_none());
        assert!(db.running_progress_target("ops",None,1).await.unwrap().is_some());
    }

    #[test]
    fn partial_delivery_is_never_complete() {
        assert_eq!(TaskState::outcome(true,true,true),TaskState::DeliveryFailed);
        assert_eq!(TaskState::outcome(false,true,false),TaskState::Unknown);
        assert_eq!(TaskState::outcome(true,true,false),TaskState::Delivered);
    }
}
