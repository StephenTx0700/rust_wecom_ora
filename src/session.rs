use crate::config::GroupIsolation;
use crate::error::{BridgeError, Result};
use crate::types::{ChatScope, HistoryEntry, SessionRecord};
use chrono::{TimeZone, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;
#[path = "task_journal.rs"]
mod task_journal;
#[path = "task_run.rs"]
mod task_run;
#[path = "delivery.rs"]
mod delivery;
pub(crate) use task_run::{TaskState, LocalStopFence, LOCAL_STOP_REQUESTED};

/// 基于 SQLite 的多轮会话与消息幂等去重存储
///
/// 通过 `Arc<Mutex<Connection>>` + `tokio::task::spawn_blocking` 保证并发安全且不阻塞 Tokio 线程。
#[derive(Clone)]
pub struct SessionStore {
    conn: Arc<Mutex<Connection>>,
    archive_limit: u64,
}

impl SessionStore {
    pub fn with_archive_limit(mut self, mib: u32) -> Self {
        self.archive_limit = u64::from(mib) << 20;
        self
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
            archive_limit: 512 << 20,
        };
        store.init_schema()?;
        Ok(store)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
            archive_limit: 512 << 20,
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS bridge_tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dedup TEXT NOT NULL UNIQUE,
                account TEXT NOT NULL,
                message TEXT NOT NULL,
                scope TEXT NOT NULL,
                status TEXT NOT NULL,
                payload TEXT,
                result_json TEXT,
                updated INTEGER NOT NULL,
                UNIQUE(account, message)
            );
            CREATE TABLE IF NOT EXISTS task_runs (
                task INTEGER PRIMARY KEY, target TEXT, session TEXT, subject TEXT,
                request_id TEXT, direct_session TEXT, backend TEXT, started INTEGER,
                finished INTEGER, execution TEXT, delivery TEXT, attempts INTEGER DEFAULT 0,
                stop_result TEXT, parent INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_runs_subject ON task_runs(subject);
            CREATE TABLE IF NOT EXISTS task_parts (
                receipt TEXT, part TEXT, updated INTEGER, PRIMARY KEY(receipt,part)
            );
            CREATE TABLE IF NOT EXISTS task_artifacts (
                task INTEGER, position INTEGER, content BLOB NOT NULL,
                PRIMARY KEY(task,position)
            );
            CREATE TRIGGER IF NOT EXISTS purge_task AFTER DELETE ON bridge_tasks BEGIN
                DELETE FROM task_runs WHERE task=OLD.id;
                DELETE FROM task_artifacts WHERE task=OLD.id;
            END;
            CREATE TRIGGER IF NOT EXISTS task_finish AFTER UPDATE OF status ON bridge_tasks
            WHEN NEW.status IN ('delivered','delivery_failed','unknown','stopped','cancelled','rejected')
            BEGIN
                UPDATE task_runs SET
                execution=CASE WHEN NEW.status IN ('delivered','delivery_failed') THEN 'completed' ELSE NEW.status END,
                delivery=CASE WHEN NEW.status IN ('delivered','delivery_failed') THEN NEW.status ELSE delivery END,
                finished=COALESCE(finished,NEW.updated) WHERE task=NEW.id;
            END;
            CREATE INDEX IF NOT EXISTS idx_bridge_tasks_scope ON bridge_tasks(account, scope, id);
            CREATE INDEX IF NOT EXISTS idx_bridge_tasks_updated ON bridge_tasks(updated);
            CREATE TABLE IF NOT EXISTS sessions (
                session_key     TEXT PRIMARY KEY,
                orca_session_id TEXT NOT NULL,
                bot_alias       TEXT NOT NULL,
                bot_id          TEXT NOT NULL,
                summary         TEXT,
                turn_count      INTEGER NOT NULL DEFAULT 0,
                updated_at      INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS messages (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                session_key      TEXT NOT NULL,
                role             TEXT NOT NULL,
                content          TEXT NOT NULL,
                attachments_json TEXT,
                created_at       INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_messages_session_id
                ON messages (session_key, id DESC);

            CREATE TABLE IF NOT EXISTS processed_msgs (
                msg_id     TEXT PRIMARY KEY,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_processed_msgs_created_at
                ON processed_msgs (created_at);

            CREATE TABLE IF NOT EXISTS route_prefs (
                route_key  TEXT PRIMARY KEY,
                bot_alias  TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            "#,
        )?;
        Self::migrate_route_bot_id(&conn)?;
        Self::migrate_reply_route_last_sequence(&conn)?;
        // delayed follow-up reply routes + delivered message dedup (idempotent)
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS orca_reply_routes (
                subject       TEXT PRIMARY KEY,
                request_id    TEXT,
                account_id    TEXT NOT NULL,
                chat_type     TEXT NOT NULL,
                chat_id       TEXT NOT NULL,
                scope_user_id TEXT,
                session_key   TEXT NOT NULL,
                target_label  TEXT,
                sender_handle TEXT,
                canceled      INTEGER NOT NULL DEFAULT 0,
                created_at    INTEGER NOT NULL,
                updated_at    INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_orca_reply_routes_session
                ON orca_reply_routes (session_key);
            CREATE INDEX IF NOT EXISTS idx_orca_reply_routes_request
                ON orca_reply_routes (request_id);

            CREATE TABLE IF NOT EXISTS orca_delivered_messages (
                message_id   TEXT PRIMARY KEY,
                delivered_at INTEGER NOT NULL
            );
            "#,
        )?;
        Self::migrate_reply_route_delivery(&conn)?;
        Ok(())
    }

    /// 幂等为 orca_reply_routes 增加 delivery_mode / direct_session_id 列（旧库平滑升级；旧记录按 mail 处理）。
    fn migrate_reply_route_delivery(conn: &Connection) -> Result<()> {
        let mut stmt = conn.prepare("PRAGMA table_info(orca_reply_routes)")?;
        let cols: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(|c| c.ok())
            .collect();
        drop(stmt);
        if !cols.iter().any(|c| c == "delivery_mode") {
            conn.execute(
                "ALTER TABLE orca_reply_routes ADD COLUMN delivery_mode TEXT NOT NULL DEFAULT 'mail'",
                [],
            )?;
        }
        if !cols.iter().any(|c| c == "direct_session_id") {
            conn.execute(
                "ALTER TABLE orca_reply_routes ADD COLUMN direct_session_id TEXT",
                [],
            )?;
        }
        Ok(())
    }

    /// 计算隔离后的 session_key（确保私聊、群聊与多 Bot 之间互不串线；兼容旧版单账号）
    pub fn build_session_key(
        scope: &ChatScope,
        group_isolation: GroupIsolation,
        bot_alias: &str,
    ) -> String {
        Self::build_session_key_for_account("default", scope, group_isolation, bot_alias)
    }

    /// 按企微账号隔离的 session_key（多账号间彻底不串联；旧版 `"default"` 保持原格式零迁移）
    pub fn build_session_key_for_account(
        account_id: &str,
        scope: &ChatScope,
        group_isolation: GroupIsolation,
        bot_alias: &str,
    ) -> String {
        let prefix = if account_id == "default" || account_id.is_empty() {
            "wecom".to_string()
        } else {
            format!("wecom:{account_id}")
        };
        match scope {
            ChatScope::Direct { user_id } => format!("{prefix}:dm:{user_id}:{bot_alias}"),
            ChatScope::Group { chat_id, user_id } => match group_isolation {
                GroupIsolation::PerUser => {
                    format!("{prefix}:group:{chat_id}:{user_id}:{bot_alias}")
                }
                GroupIsolation::SharedRoom => format!("{prefix}:group:{chat_id}:{bot_alias}"),
            },
        }
    }

    /// 查询用户当前绑定的基础路由Key（不含 bot_alias，用于 `/use <bot>` 记忆；兼容旧版单账号）
    pub fn route_scope_key(scope: &ChatScope, group_isolation: GroupIsolation) -> String {
        Self::route_scope_key_for_account("default", scope, group_isolation)
    }

    /// 按企微账号隔离的基础路由Key
    pub fn route_scope_key_for_account(
        account_id: &str,
        scope: &ChatScope,
        group_isolation: GroupIsolation,
    ) -> String {
        let prefix = if account_id == "default" || account_id.is_empty() {
            "wecom".to_string()
        } else {
            format!("wecom:{account_id}")
        };
        match scope {
            ChatScope::Direct { user_id } => format!("{prefix}:dm:{user_id}"),
            ChatScope::Group { chat_id, user_id } => match group_isolation {
                GroupIsolation::PerUser => format!("{prefix}:group:{chat_id}:{user_id}"),
                GroupIsolation::SharedRoom => format!("{prefix}:group:{chat_id}"),
            },
        }
    }

    /// 按企微账号隔离的 MsgId 去重键（防止不同企微账号撞 MsgId 误丢消息）
    pub fn dedup_key(account_id: &str, msg_id: &str) -> String {
        if account_id == "default" || account_id.is_empty() {
            msg_id.to_string()
        } else {
            format!("acct:{account_id}:{msg_id}")
        }
    }

    /// 原子性幂等判重：若 `msg_id` 已处理则返回 `false`，否则记录并返回 `true`
    pub async fn mark_msg_if_new(&self, msg_id: String, ttl_hours: u64) -> Result<bool> {
        self.record_inbound(msg_id, ttl_hours, None).await
    }

    pub async fn record_inbound(&self, msg_id: String, ttl_hours: u64, incoming: Option<crate::types::IncomingMessage>) -> Result<bool> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let expire_before = now.saturating_sub(i64::try_from(ttl_hours.saturating_mul(3600)).unwrap_or(i64::MAX));
            let mut db = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let conn = db.transaction()?;
            // 在同一事务内按 key 检查过期，批量清理由定时任务负责。
            conn.execute("DELETE FROM bridge_tasks WHERE dedup=?1 AND updated < ?2 AND status NOT IN ('received','queued','waiting','running','approval')
                    AND NOT EXISTS(SELECT 1 FROM task_runs r WHERE r.task=bridge_tasks.id AND r.stop_result=?3)",
                    params![msg_id,expire_before,LOCAL_STOP_REQUESTED])?;
            conn.execute("DELETE FROM processed_msgs WHERE msg_id=?1 AND created_at < ?2 AND NOT EXISTS (SELECT 1 FROM bridge_tasks WHERE dedup=?1)",params![msg_id,expire_before])?;
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO processed_msgs (msg_id, created_at) VALUES (?1, ?2)",
                params![msg_id, now],
            )?;
            if inserted > 0 {
                if let Some(msg) = incoming {
                    conn.execute("INSERT INTO bridge_tasks(dedup,account,message,scope,status,payload,updated)
                        VALUES(?1,?2,?3,?4,'received',?5,?6)",
                        params![msg_id,msg.account_id,msg.msg_id,serde_json::to_string(&msg.scope)?,serde_json::to_string(&msg)?,now])?;
                }
            }
            conn.commit()?;
            Ok(inserted > 0)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 当入站队列已满导致 `try_send` 失败时回滚 `msg_id`，确保企微重试不会被误丢弃
    pub async fn remove_processed_msg(&self, msg_id: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let tx = conn.unchecked_transaction()?;
            tx.execute("DELETE FROM bridge_tasks WHERE dedup=?1 AND status='received'", params![msg_id])?;
            tx.execute("DELETE FROM processed_msgs WHERE msg_id=?1 AND NOT EXISTS (SELECT 1 FROM bridge_tasks WHERE dedup=?1)", params![msg_id])?;
            tx.commit()?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 获取或创建会话记录
    pub async fn get_or_create_session(
        &self,
        session_key: String,
        bot_alias: String,
        bot_id: String,
    ) -> Result<SessionRecord> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let existing = conn
                .query_row(
                    "SELECT session_key, orca_session_id, bot_alias, bot_id, summary, turn_count, updated_at
                     FROM sessions WHERE session_key = ?1",
                    params![session_key],
                    |row| {
                        Ok(SessionRecord {
                            session_key: row.get(0)?,
                            orca_session_id: row.get(1)?,
                            bot_alias: row.get(2)?,
                            bot_id: row.get(3)?,
                            summary: row.get(4)?,
                            turn_count: row.get::<_, i64>(5)? as u64,
                            updated_at: row.get(6)?,
                        })
                    },
                )
                .optional()?;

            if let Some(record) = existing {
                return Ok(record);
            }

            let now = Utc::now().timestamp();
            let orca_session_id = format!("orca-{}", Uuid::new_v4());
            conn.execute(
                "INSERT INTO sessions (session_key, orca_session_id, bot_alias, bot_id, summary, turn_count, updated_at)
                 VALUES (?1, ?2, ?3, ?4, NULL, 0, ?5)",
                params![session_key, orca_session_id, bot_alias, bot_id, now],
            )?;
            Ok(SessionRecord {
                session_key,
                orca_session_id,
                bot_alias,
                bot_id,
                summary: None,
                turn_count: 0,
                updated_at: now,
            })
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 重置会话（生成全新 `orca_session_id` 并清空历史与摘要）
    pub async fn reset_session(
        &self,
        session_key: String,
        bot_alias: String,
        bot_id: String,
    ) -> Result<SessionRecord> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let new_orca_id = format!("orca-{}", Uuid::new_v4());
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute("DELETE FROM messages WHERE session_key = ?1", params![session_key])?;
            conn.execute(
                "INSERT INTO sessions (session_key, orca_session_id, bot_alias, bot_id, summary, turn_count, updated_at)
                 VALUES (?1, ?2, ?3, ?4, NULL, 0, ?5)
                 ON CONFLICT(session_key) DO UPDATE SET
                   orca_session_id = excluded.orca_session_id,
                   bot_alias = excluded.bot_alias,
                   bot_id = excluded.bot_id,
                   summary = NULL,
                   turn_count = 0,
                   updated_at = excluded.updated_at",
                params![session_key, new_orca_id, bot_alias, bot_id, now],
            )?;
            Ok(SessionRecord {
                session_key,
                orca_session_id: new_orca_id,
                bot_alias,
                bot_id,
                summary: None,
                turn_count: 0,
                updated_at: now,
            })
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 切换会话路由到的 Orca Bot（同步生成新 Orca 会话绑定）
    pub async fn switch_bot(
        &self,
        session_key: String,
        bot_alias: String,
        bot_id: String,
    ) -> Result<SessionRecord> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let existing = conn
                .query_row(
                    "SELECT orca_session_id, summary, turn_count FROM sessions WHERE session_key = ?1",
                    params![session_key],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, i64>(2)?)),
                )
                .optional()?;

            let (orca_session_id, summary, turn_count) = match existing {
                Some((id, s, t)) => (id, s, t as u64),
                None => (format!("orca-{}", Uuid::new_v4()), None, 0),
            };

            conn.execute(
                "INSERT INTO sessions (session_key, orca_session_id, bot_alias, bot_id, summary, turn_count, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(session_key) DO UPDATE SET
                   bot_alias = excluded.bot_alias,
                   bot_id = excluded.bot_id,
                   updated_at = excluded.updated_at",
                params![session_key, orca_session_id, bot_alias, bot_id, summary, turn_count as i64, now],
            )?;
            Ok(SessionRecord {
                session_key,
                orca_session_id,
                bot_alias,
                bot_id,
                summary,
                turn_count,
                updated_at: now,
            })
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 追加一条消息（`increment_turn = true` 时轮次 +1，通常在 assistant 回复完成时递增）
    pub async fn append_message(
        &self,
        session_key: String,
        role: String,
        content: String,
        attachments_json: Option<String>,
        increment_turn: bool,
    ) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "INSERT INTO messages (session_key, role, content, attachments_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![session_key, role, content, attachments_json, now],
            )?;
            let delta = if increment_turn { 1 } else { 0 };
            conn.execute(
                "UPDATE sessions SET turn_count = turn_count + ?1, updated_at = ?2 WHERE session_key = ?3",
                params![delta, now, session_key],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 列出所有会话记录（按 updated_at 倒序），供面板「会话记录」页展示。
    pub async fn list_all_sessions(&self) -> Result<Vec<SessionRecord>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut stmt = conn.prepare(
                "SELECT session_key, orca_session_id, bot_alias, bot_id, summary, turn_count, updated_at
                 FROM sessions
                 ORDER BY updated_at DESC",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(SessionRecord {
                        session_key: row.get(0)?,
                        orca_session_id: row.get(1)?,
                        bot_alias: row.get(2)?,
                        bot_id: row.get(3)?,
                        summary: row.get(4)?,
                        turn_count: row.get::<_, i64>(5)? as u64,
                        updated_at: row.get(6)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 读取滑动窗口内的最近 `limit` 条消息（按时间正序返回）
    pub async fn recent_messages(&self, session_key: String, limit: usize) -> Result<Vec<HistoryEntry>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut stmt = conn.prepare(
                "SELECT role, content, attachments_json, created_at
                 FROM messages
                 WHERE session_key = ?1
                 ORDER BY id DESC
                 LIMIT ?2",
            )?;
            let rows = stmt
                .query_map(params![session_key, limit as i64], |row| {
                    Ok(HistoryEntry {
                        role: row.get(0)?,
                        content: row.get(1)?,
                        attachments_json: row.get(2)?,
                        created_at: row.get(3)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let mut items = rows;
            items.reverse();
            Ok(items)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 查询某会话当前总消息条数
    pub async fn message_count(&self, session_key: String) -> Result<usize> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE session_key = ?1",
                params![session_key],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 读取最早需要压缩的 `overflow_count` 条消息
    pub async fn oldest_messages(&self, session_key: String, overflow_count: usize) -> Result<Vec<(i64, HistoryEntry)>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut stmt = conn.prepare(
                "SELECT id, role, content, attachments_json, created_at
                 FROM messages
                 WHERE session_key = ?1
                 ORDER BY id ASC
                 LIMIT ?2",
            )?;
            let rows = stmt
                .query_map(params![session_key, overflow_count as i64], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        HistoryEntry {
                            role: row.get(1)?,
                            content: row.get(2)?,
                            attachments_json: row.get(3)?,
                            created_at: row.get(4)?,
                        },
                    ))
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 保存压缩后的摘要并删除已归档的早期消息（截止 `max_id`）
    pub async fn apply_summary(&self, session_key: String, summary: String, max_id: i64) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "UPDATE sessions SET summary = ?1, updated_at = ?2 WHERE session_key = ?3",
                params![summary, now, session_key],
            )?;
            conn.execute(
                "DELETE FROM messages WHERE session_key = ?1 AND id <= ?2",
                params![session_key, max_id],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 读取某个路由作用域（私聊 / 群聊）持久化的 Bot 别名
    pub async fn get_route_bot(&self, route_key: String) -> Result<Option<String>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let alias = conn
                .query_row(
                    "SELECT bot_alias FROM route_prefs WHERE route_key = ?1",
                    params![route_key],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            Ok(alias)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 持久化保存 `/use <bot>` 选择的路由偏好
    pub async fn set_route_bot(&self, route_key: String, bot_alias: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "INSERT INTO route_prefs (route_key, bot_alias, updated_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(route_key) DO UPDATE SET
                   bot_alias = excluded.bot_alias,
                   bot_id = NULL,
                   updated_at = excluded.updated_at",
                params![route_key, bot_alias, now],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 清除所有会话级 `/use` 路由覆盖（在管理面板修改全局默认目标时调用，避免旧覆盖导致新设置不生效）
    pub async fn clear_route_prefs(&self) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute("DELETE FROM route_prefs", [])?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 仅清除指定企微账号的 `/use` 路由覆盖（不影响其他账号的路由记忆）
    pub async fn clear_route_prefs_for_account(&self, account_id: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            if account_id == "default" || account_id.is_empty() {
                conn.execute(
                    "DELETE FROM route_prefs WHERE route_key LIKE 'wecom:dm:%' OR route_key LIKE 'wecom:group:%'",
                    [],
                )?;
            } else {
                let prefix = format!("wecom:{account_id}:");
                conn.execute(
                    "DELETE FROM route_prefs WHERE substr(route_key, 1, length(?1)) = ?1",
                    params![prefix],
                )?;
            }
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 幂等迁移：route_prefs 增加 bot_id（记录绑定时 Orca Bot 的稳定 UUID）
    fn migrate_route_bot_id(conn: &Connection) -> Result<()> {
        let mut stmt = conn.prepare("PRAGMA table_info(route_prefs)")?;
        let cols: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(|c| c.ok())
            .collect();
        drop(stmt);
        if !cols.iter().any(|c| c == "bot_id") {
            conn.execute("ALTER TABLE route_prefs ADD COLUMN bot_id TEXT", [])?;
        }
        Ok(())
    }

    /// 幂等为 orca_reply_routes 增加 last_sequence 列（旧库平滑升级）。
    fn migrate_reply_route_last_sequence(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS orca_reply_routes (
                subject       TEXT PRIMARY KEY,
                request_id    TEXT,
                account_id    TEXT NOT NULL,
                chat_type     TEXT NOT NULL,
                chat_id       TEXT NOT NULL,
                scope_user_id TEXT,
                session_key   TEXT NOT NULL,
                target_label  TEXT,
                sender_handle TEXT,
                canceled      INTEGER NOT NULL DEFAULT 0,
                created_at    INTEGER NOT NULL,
                updated_at    INTEGER NOT NULL
            );",
        )?;
        let mut stmt = conn.prepare("PRAGMA table_info(orca_reply_routes)")?;
        let cols: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(|c| c.ok())
            .collect();
        drop(stmt);
        if !cols.iter().any(|c| c == "last_sequence") {
            conn.execute(
                "ALTER TABLE orca_reply_routes ADD COLUMN last_sequence INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        Ok(())
    }

    /// 列出全部 /use 路由偏好：(route_key, bot_alias, bot_id)
    pub async fn list_route_prefs(&self) -> Result<Vec<(String, String, Option<String>)>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut stmt = conn
                .prepare("SELECT route_key, bot_alias, bot_id FROM route_prefs ORDER BY route_key")?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 记录某条 /use 路由绑定的 Orca Bot UUID
    pub async fn set_route_bot_id(&self, route_key: String, bot_id: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "UPDATE route_prefs SET bot_id = ?2 WHERE route_key = ?1",
                params![route_key, bot_id],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// Bot 改名后同步一条路由：bot_alias 由 old 改为 new，并迁移对应会话键（保留历史）。
    pub async fn rename_route_target(
        &self,
        route_key: &str,
        old_alias: &str,
        new_alias: &str,
        bot_id: &str,
    ) -> Result<usize> {
        let store = self.clone();
        let route_key = route_key.to_string();
        let old_alias = old_alias.to_string();
        let new_alias = new_alias.to_string();
        let bot_id = bot_id.to_string();
        tokio::task::spawn_blocking(move || {
            let mut conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let tx = conn.transaction()?;
            let n = tx.execute(
                "UPDATE route_prefs SET bot_alias = ?3, bot_id = ?4 WHERE route_key = ?1 AND bot_alias = ?2",
                params![route_key, old_alias, new_alias, bot_id],
            )?;
            let old_key = format!("{route_key}:{old_alias}");
            let new_key = format!("{route_key}:{new_alias}");
            let new_exists: bool = tx
                .query_row(
                    "SELECT 1 FROM sessions WHERE session_key = ?1",
                    params![new_key],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);
            if !new_exists {
                tx.execute(
                    "UPDATE sessions SET session_key = ?2, bot_alias = ?3,
                       bot_id = CASE WHEN bot_id = ?4 THEN ?5 ELSE bot_id END
                     WHERE session_key = ?1",
                    params![old_key, new_key, new_alias, old_alias, new_alias],
                )?;
                tx.execute(
                    "UPDATE messages SET session_key = ?2 WHERE session_key = ?1",
                    params![old_key, new_key],
                )?;
                tx.execute(
                    "UPDATE orca_reply_routes SET session_key = ?2 WHERE session_key = ?1",
                    params![old_key, new_key],
                )?;
            }
            tx.commit()?;
            Ok(n)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 按 bot_id 批量把路由别名中的旧 Bot 名替换为新名（bot:<old> / chat:<old>/<cid>），返回更新条数。
    pub async fn rename_routes_by_bot_id(
        &self,
        bot_id: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<usize> {
        let routes = self.list_route_prefs().await?;
        let mut count = 0;
        for (route_key, alias, stored) in routes {
            if stored.as_deref() != Some(bot_id) {
                continue;
            }
            let new_alias = if alias == format!("bot:{old_name}") {
                format!("bot:{new_name}")
            } else if let Some(cid) = alias.strip_prefix(&format!("chat:{old_name}/")) {
                format!("chat:{new_name}/{cid}")
            } else {
                continue;
            };
            count += self
                .rename_route_target(&route_key, &alias, &new_alias, bot_id)
                .await?;
        }
        Ok(count)
    }

    // ===== 延迟后续回信：主题路由与已送达消息去重 =====

    /// 登记一条编排请求的回信路由（同一规范化 subject 重复登记时覆盖并重置 canceled）。
    pub async fn upsert_reply_route(&self, route: OrcaReplyRoute) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let subject = normalize_orca_subject(&route.subject);
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "INSERT INTO orca_reply_routes
                   (subject, request_id, account_id, chat_type, chat_id, scope_user_id, session_key,
                    target_label, sender_handle, canceled, created_at, updated_at,
                    delivery_mode, direct_session_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9,
                     (SELECT EXISTS(SELECT 1 FROM task_runs r JOIN bridge_tasks t ON t.id=r.task
                         WHERE r.subject=?1 AND r.session=?7 AND t.account=?3 AND r.stop_result=?13)),
                     ?10, ?10, ?11, ?12)
                 ON CONFLICT(subject) DO UPDATE SET
                   request_id = excluded.request_id,
                   account_id = excluded.account_id,
                   chat_type = excluded.chat_type,
                   chat_id = excluded.chat_id,
                   scope_user_id = excluded.scope_user_id,
                   session_key = excluded.session_key,
                   target_label = excluded.target_label,
                   sender_handle = excluded.sender_handle,
                   canceled = excluded.canceled,
                   updated_at = excluded.updated_at,
                   delivery_mode = excluded.delivery_mode,
                   direct_session_id = excluded.direct_session_id",
                params![
                    subject,
                    route.request_id,
                    route.account_id,
                    route.chat_type,
                    route.chat_id,
                    route.scope_user_id,
                    route.session_key,
                    route.target_label,
                    route.sender_handle,
                    now,
                    route.delivery_mode,
                    route.direct_session_id,
                     LOCAL_STOP_REQUESTED
                ],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 列出仍在保留期内（ttl_hours）的全部回信路由（含已取消的，由调用方决定是否跳过）。
    pub async fn list_reply_routes(&self, ttl_hours: u64) -> Result<Vec<OrcaReplyRoute>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let cutoff = Utc::now()
                .timestamp()
                .saturating_sub(ttl_hours.saturating_mul(3600) as i64);
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut stmt = conn.prepare(
                "SELECT subject, request_id, account_id, chat_type, chat_id, scope_user_id, session_key,
                        target_label, sender_handle, canceled, last_sequence,
                        delivery_mode, direct_session_id
                 FROM orca_reply_routes WHERE created_at >= ?1 ORDER BY created_at ASC",
            )?;
            let rows = stmt.query_map(params![cutoff], |row| {
                Ok(OrcaReplyRoute {
                    subject: row.get(0)?,
                    request_id: row.get(1)?,
                    account_id: row.get(2)?,
                    chat_type: row.get(3)?,
                    chat_id: row.get(4)?,
                    scope_user_id: row.get(5)?,
                    session_key: row.get(6)?,
                    target_label: row.get(7)?,
                    sender_handle: row.get(8)?,
                    canceled: row.get::<_, i64>(9)? != 0,
                    last_sequence: row.get::<_, i64>(10).unwrap_or(0),
                    delivery_mode: row
                        .get::<_, Option<String>>(11)?
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| "mail".to_string()),
                    direct_session_id: row.get(12)?,
                })
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            Ok(out)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 聚合任务统计：会话 / 轮次 / 每日趋势 / 回复时延 / 回传路由（供 GET /api/stats）。
    pub async fn stats_snapshot(&self, days: u32) -> Result<StatsSnapshot> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);

            let (sessions, total_turns) = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(turn_count), 0) FROM sessions",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )?;

            let turns_24h = conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE role = 'user' AND created_at >= ?1",
                params![now - 86_400],
                |row| row.get::<_, i64>(0),
            )?;

            // received = 已接收（幂等去重后）；processed = 实际进入会话处理的轮次
            let received_total = conn.query_row(
                "SELECT COUNT(*) FROM processed_msgs",
                [],
                |row| row.get::<_, i64>(0),
            )?;
            let processed_total = conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE role = 'user'",
                [],
                |row| row.get::<_, i64>(0),
            )?;

            // 每日趋势：窗口内消息按本地日期分桶（预填 days 天，图表恒定 7 格）
            let window_start = now - i64::from(days) * 86_400;
            let mut stmt_msg = conn.prepare(
                "SELECT role, created_at FROM messages WHERE created_at >= ?1",
            )?;
            let mut rows_msg = stmt_msg.query(params![window_start])?;
            let mut buckets: std::collections::BTreeMap<chrono::NaiveDate, (i64, i64)> =
                std::collections::BTreeMap::new();
            let today = chrono::Local::now().date_naive();
            for i in (0..i64::from(days)).rev() {
                buckets.insert(today - chrono::Duration::days(i), (0, 0));
            }
            while let Some(row) = rows_msg.next()? {
                let role: String = row.get(0)?;
                let created: i64 = row.get(1)?;
                let date = chrono::Local
                    .timestamp_opt(created, 0)
                    .single()
                    .map(|t| t.date_naive());
                if let Some((recv, reply)) = date.and_then(|d| buckets.get_mut(&d)) {
                    if role == "assistant" {
                        *reply += 1;
                    } else {
                        *recv += 1;
                    }
                }
            }
            drop(rows_msg);
            drop(stmt_msg);
            let daily = buckets
                .into_iter()
                .map(|(d, (received, replies))| StatsDaily {
                    day: d.format("%m/%d").to_string(),
                    received,
                    replies,
                })
                .collect::<Vec<_>>();

            // 回复时延说明：messages 表的 user/assistant 行是回传时一并落库的（created_at 相同），
            // 无法从该表推导真实时延；回传路由存活时间仅对中断轮次有意义。故 v1 不提供时延指标。

            let (routes_total, routes_canceled) = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(canceled), 0) FROM orca_reply_routes",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )?;
            let delivered_replies = conn.query_row(
                "SELECT COUNT(*) FROM orca_delivered_messages",
                [],
                |row| row.get::<_, i64>(0),
            )?;

            let mut stmt_rt = conn.prepare(
                "SELECT subject, account_id, updated_at FROM orca_reply_routes
                 WHERE canceled = 1 ORDER BY updated_at DESC LIMIT 5",
            )?;
            let recent_canceled = stmt_rt
                .query_map([], |row| {
                    Ok(StatsCanceled {
                        subject: row.get(0)?,
                        account_id: row.get(1)?,
                        updated_at: row.get(2)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;

            Ok(StatsSnapshot {
                sessions,
                total_turns,
                turns_24h,
                received_total,
                processed_total,
                daily,
                routes_total,
                routes_canceled,
                delivered_replies,
                recent_canceled,
            })
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 把某会话下所有未取消的回信路由标记为已取消（/stop、/cancel、/new、/reset），返回更新条数。
    pub async fn cancel_reply_routes_for_session(&self, session_key: String) -> Result<usize> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let n = conn.execute(
                "UPDATE orca_reply_routes SET canceled = 1, updated_at = ?2
                 WHERE session_key = ?1 AND canceled = 0",
                params![session_key, now],
            )?;
            Ok(n)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 记录一条 Orca 消息已送达企微（幂等）。
    pub async fn mark_orca_message_delivered(&self, message_id: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "INSERT OR IGNORE INTO orca_delivered_messages (message_id, delivered_at) VALUES (?1, ?2)",
                params![message_id, now],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 返回给定 Orca 消息 ID 中已送达过的集合。
    pub async fn delivered_orca_messages(
        &self,
        ids: Vec<String>,
    ) -> Result<std::collections::HashSet<String>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut out = std::collections::HashSet::new();
            let mut stmt =
                conn.prepare("SELECT 1 FROM orca_delivered_messages WHERE message_id = ?1")?;
            for id in ids {
                if stmt.exists(params![id])? {
                    out.insert(id);
                }
            }
            Ok(out)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 完全未发送成功时回滚去重记录，允许后续重试。
    pub async fn unmark_orca_message_delivered(&self, message_id: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "DELETE FROM orca_delivered_messages WHERE message_id = ?1",
                params![message_id],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    pub async fn get_reply_route(&self, subject: String) -> Result<Option<OrcaReplyRoute>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let subject = normalize_orca_subject(&subject);
            let cutoff = Utc::now()
                .timestamp()
                .saturating_sub(48i64.saturating_mul(3600));
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let mut stmt = conn.prepare(
                "SELECT subject, request_id, account_id, chat_type, chat_id, scope_user_id, session_key,
                        target_label, sender_handle, canceled, last_sequence,
                        delivery_mode, direct_session_id
                 FROM orca_reply_routes WHERE subject = ?1 AND created_at >= ?2 LIMIT 1",
            )?;
            let mut rows = stmt.query_map(params![subject, cutoff], |row| {
                Ok(OrcaReplyRoute {
                    subject: row.get(0)?,
                    request_id: row.get(1)?,
                    account_id: row.get(2)?,
                    chat_type: row.get(3)?,
                    chat_id: row.get(4)?,
                    scope_user_id: row.get(5)?,
                    session_key: row.get(6)?,
                    target_label: row.get(7)?,
                    sender_handle: row.get(8)?,
                    canceled: row.get::<_, i64>(9)? != 0,
                    last_sequence: row.get::<_, i64>(10).unwrap_or(0),
                    delivery_mode: row
                        .get::<_, Option<String>>(11)?
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| "mail".to_string()),
                    direct_session_id: row.get(12)?,
                })
            })?;
            match rows.next() {
                Some(r) => Ok(Some(r?)),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 只取消指定主题，避免影响同一会话中后来创建的新请求。
    pub async fn cancel_reply_route(&self, subject: String) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "UPDATE orca_reply_routes SET canceled = 1, updated_at = ?2 WHERE subject = ?1",
                params![normalize_orca_subject(&subject), Utc::now().timestamp()],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    /// 清理超过保留期的回信路由与已送达记录。
    /// 已送达记录保留期取路由保留期的两倍，确保路由仍有效期间其已送达消息不会被清掉而重复推送。
    /// 推进某回信路由的 last_sequence 游标（只增不减）。
    pub async fn advance_reply_route_sequence(&self, subject: String, sequence: i64) -> Result<()> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let subject = normalize_orca_subject(&subject);
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            conn.execute(
                "UPDATE orca_reply_routes SET last_sequence = ?2 WHERE subject = ?1 AND last_sequence < ?2",
                params![subject, sequence],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }

    pub async fn cleanup_reply_routes(&self, ttl_hours: u64) -> Result<usize> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = Utc::now().timestamp();
            let route_cutoff = now.saturating_sub(ttl_hours.saturating_mul(3600) as i64);
            let delivered_cutoff = now.saturating_sub(ttl_hours.saturating_mul(2 * 3600) as i64);
            let conn = store
                .conn
                .lock()
                .map_err(|_| BridgeError::Internal("SQLite 锁已损坏".into()))?;
            let n = conn.execute(
                "DELETE FROM orca_reply_routes WHERE created_at < ?1",
                params![route_cutoff],
            )?;
            conn.execute(
                "DELETE FROM orca_delivered_messages WHERE delivered_at < ?1",
                params![delivered_cutoff],
            )?;
            Ok(n)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("SQLite 任务异常: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn list_all_sessions_returns_records_ordered_by_updated_at() {
        let store = SessionStore::open_in_memory().unwrap();
        store
            .get_or_create_session("wecom:dm:alice".into(), "code".into(), "orca-1".into())
            .await
            .unwrap();
        store
            .get_or_create_session("wecom:dm:bob".into(), "code".into(), "orca-1".into())
            .await
            .unwrap();
        let all = store.list_all_sessions().await.unwrap();
        assert_eq!(all.len(), 2);
        // 每个记录都带出 orca_session_id 与 bot_alias
        assert!(all.iter().all(|r| !r.orca_session_id.is_empty()));
        assert!(all.iter().all(|r| r.bot_alias == "code"));
    }

    #[tokio::test]
    async fn dedup_and_session_lifecycle() {
        let store = SessionStore::open_in_memory().unwrap();
        assert!(store.mark_msg_if_new("m-1".into(), 24).await.unwrap());
        assert!(!store.mark_msg_if_new("m-1".into(), 24).await.unwrap());

        let key = SessionStore::build_session_key(
            &ChatScope::Group {
                chat_id: "g1".into(),
                user_id: "alice".into(),
            },
            GroupIsolation::PerUser,
            "code",
        );
        assert_eq!(key, "wecom:group:g1:alice:code");

        let s1 = store
            .get_or_create_session(key.clone(), "code".into(), "orca-codex".into())
            .await
            .unwrap();
        store
            .append_message(key.clone(), "user".into(), "第一轮".into(), None, false)
            .await
            .unwrap();
        store
            .append_message(key.clone(), "assistant".into(), "收到".into(), None, true)
            .await
            .unwrap();
        let history = store.recent_messages(key.clone(), 10).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].content, "第一轮");

        let s2 = store
            .reset_session(key.clone(), "code".into(), "orca-codex".into())
            .await
            .unwrap();
        assert_ne!(s1.orca_session_id, s2.orca_session_id);
        assert_eq!(store.message_count(key).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn clear_route_prefs_exact_prefix_with_underscore() {
        let store = SessionStore::open_in_memory().unwrap();
        store
            .set_route_bot("wecom:a_1:group:g1".into(), "term-a".into())
            .await
            .unwrap();
        store
            .set_route_bot("wecom:ab1:group:g1".into(), "term-b".into())
            .await
            .unwrap();
        store
            .clear_route_prefs_for_account("a_1".into())
            .await
            .unwrap();
        assert_eq!(
            store.get_route_bot("wecom:a_1:group:g1".into()).await.unwrap(),
            None
        );
        assert_eq!(
            store.get_route_bot("wecom:ab1:group:g1".into()).await.unwrap(),
            Some("term-b".into())
        );
    }
}

/// 单日趋势（统计页柱状图）
#[derive(Debug, Serialize)]
pub struct StatsDaily {
    /// 本地日期标签，如 "12/26"
    pub day: String,
    pub received: i64,
    pub replies: i64,
}

/// 最近取消的回信路由（统计页异常列表）
#[derive(Debug, Serialize)]
pub struct StatsCanceled {
    pub subject: String,
    pub account_id: String,
    pub updated_at: i64,
}

/// 任务统计快照（供面板「统计」页与流程图）
#[derive(Debug, Serialize)]
pub struct StatsSnapshot {
    pub sessions: i64,
    pub total_turns: i64,
    pub turns_24h: i64,
    /// 已接收消息数（幂等去重后）
    pub received_total: i64,
    /// 实际进入会话处理的轮次
    pub processed_total: i64,
    pub daily: Vec<StatsDaily>,
    pub routes_total: i64,
    pub routes_canceled: i64,
    pub delivered_replies: i64,
    pub recent_canceled: Vec<StatsCanceled>,
}

/// 一条编排请求对应的企微会话回信路由
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrcaReplyRoute {
    /// 规范化后的主题（去掉 Re: / Fwd: 前缀）
    pub subject: String,
    /// 投递时 Orca 返回的请求消息 ID（回复的 thread_id 指向它）
    pub request_id: Option<String>,
    pub account_id: String,
    /// direct / group
    pub chat_type: String,
    pub chat_id: String,
    /// 群聊发言人（还原 ChatScope 用）
    pub scope_user_id: Option<String>,
    pub session_key: String,
    pub target_label: Option<String>,
    /// 桥接投递所用的邮箱终端句柄（回复的 to_handle 应与之一致）
    pub sender_handle: Option<String>,
    pub canceled: bool,
    /// 该路由已处理过的最大 inbox sequence（M4 自适应窗口游标）
    pub last_sequence: i64,
    /// 回信通道：`mail`（编排邮箱回信）/ `direct`（直投会话读取）。旧库记录默认 `mail`。
    pub delivery_mode: String,
    /// 直投模式目标 Bot 的 Home Chat 会话 ID：进程中断后重启据此接续读取最终回复
    pub direct_session_id: Option<String>,
}

impl OrcaReplyRoute {
    pub fn scope(&self) -> ChatScope {
        if self.chat_type == "group" {
            ChatScope::Group {
                chat_id: self.chat_id.clone(),
                user_id: self.scope_user_id.clone().unwrap_or_default(),
            }
        } else {
            ChatScope::Direct {
                user_id: self.chat_id.clone(),
            }
        }
    }
}

/// 规范化编排邮件主题：反复去掉开头大小写不敏感的 Re: / Fwd: / Fw: 前缀并 trim。
pub fn normalize_orca_subject(subject: &str) -> String {
    let mut s = subject.trim();
    loop {
        let lower = s.to_ascii_lowercase();
        let cut = if lower.starts_with("re:") {
            3
        } else if lower.starts_with("fwd:") {
            4
        } else if lower.starts_with("fw:") {
            3
        } else {
            break;
        };
        s = s[cut..].trim_start();
    }
    s.trim().to_string()
}
