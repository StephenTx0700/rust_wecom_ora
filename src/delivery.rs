//! Delivery checkpoints are keyed by upstream message, never by recipient alone.
use super::{SessionStore, Result, Utc, params};
use std::collections::HashSet;

impl SessionStore {
    pub(crate) async fn note_part(&self, keys: &[String], part: &str) {
        if keys.is_empty() { return; }
        let keys = keys.to_vec();
        let part = part.to_string();
        if let Err(e) = self.journal(move |db| {
            let tx = db.transaction()?;
            for key in keys {
                tx.execute("INSERT OR IGNORE INTO task_parts(receipt,part,updated) VALUES(?1,?2,?3)",
                    params![key,part,Utc::now().timestamp()])?;
            }
            tx.commit()?;
            Ok(())
        }).await {
            tracing::warn!(error=%e,"保存分段回执失败");
        }
    }

    /// Persist a received assistant result and its history checkpoints atomically.
    /// All upstream receipt aliases for one aggregate reply share a transaction.
    /// Equal text from distinct receipts remains distinct history.
    pub(crate) async fn append_reply_history(
        &self,
        keys: &[String],
        session_key: String,
        content: String,
        increment_turn: bool,
    ) -> Result<()> {
        let keys = keys.to_vec();
        self.journal(move |db| {
            let tx = db.transaction()?;
            let now = Utc::now().timestamp();
            let mut already_recorded = false;
            for key in &keys {
                let found: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_parts WHERE receipt=?1 AND part='history')",
                    [key], |row| row.get(0),
                )?;
                already_recorded |= found;
            }
            if !already_recorded {
                tx.execute(
                    "INSERT INTO messages(session_key,role,content,attachments_json,created_at)
                     VALUES(?1,'assistant',?2,NULL,?3)",
                    params![session_key,content,now],
                )?;
                tx.execute(
                    "UPDATE sessions SET turn_count=turn_count+?1,updated_at=?2 WHERE session_key=?3",
                    params![if increment_turn { 1 } else { 0 },now,session_key],
                )?;
            }
            for key in &keys {
                tx.execute(
                    "INSERT OR IGNORE INTO task_parts(receipt,part,updated) VALUES(?1,'history',?2)",
                    params![key,now],
                )?;
            }
            tx.commit()?;
            Ok(())
        }).await
    }

    pub(crate) async fn delivered_parts(&self, key: String) -> Result<HashSet<String>> {
        self.journal(move |db| {
            let mut q = db.prepare("SELECT part FROM task_parts WHERE receipt=?1")?;
            let parts = q.query_map([key],|r| r.get(0))?;
            Ok(parts.collect::<rusqlite::Result<_>>()?)
        }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn assistant_history_checkpoints_survive_restart_and_distinct_turns_are_not_merged() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("history.db");
        let db = SessionStore::open(&path).unwrap();
        db.get_or_create_session("s".into(),"bot".into(),"bot".into()).await.unwrap();
        db.append_reply_history(&["ops:direct-recover:one".into(), "ops:direct-recover:one-alias".into()],
            "s".into(),"same answer".into(),true).await.unwrap();
        // First delivery can fail before any wire acknowledgement. Receipt
        // history nevertheless survives process restart without turn inflation.
        drop(db);
        let db = SessionStore::open(path).unwrap();
        db.append_reply_history(&["ops:direct-recover:one-alias".into()],
            "s".into(),"same answer".into(),true).await.unwrap();
        db.append_reply_history(&["ops:direct-recover:one".into()],
            "s".into(),"same answer".into(),true).await.unwrap();
        assert_eq!(db.recent_messages("s".into(),10).await.unwrap().len(), 1);
        db.append_reply_history(&["ops:direct-recover:two".into()],
            "s".into(),"same answer".into(),true).await.unwrap();
        assert_eq!(db.recent_messages("s".into(),10).await.unwrap().len(), 2);
        assert_eq!(db.list_all_sessions().await.unwrap()[0].turn_count, 2);
        assert!(db.delivered_parts("ops:direct-recover:one".into()).await.unwrap().contains("history"));
    }

    #[tokio::test]
    async fn checkpoints_survive_restart_and_do_not_suppress_unrelated_replies() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("journal.db");
        let db = SessionStore::open(&path).unwrap();
        db.note_part(&["a".into()],"chunk:0").await;
        db.note_part(&["a".into()],"chunk:0").await;
        drop(db);
        let db = SessionStore::open(path).unwrap();
        assert_eq!(db.delivered_parts("a".into()).await.unwrap().len(),1);
        assert!(db.delivered_parts("b".into()).await.unwrap().is_empty());
    }
}
