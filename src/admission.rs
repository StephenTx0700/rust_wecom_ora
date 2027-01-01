//! Bounded background capacity waits and session-lock handoff.
use std::sync::Arc;
use super::{intake_open, AccountContext, BridgeRouter, IncomingMessage, Instant, Result};

impl BridgeRouter {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn process_with_session_lock(
        &self,
        account_id: String,
        turn_id: String,
        ctx: AccountContext,
        msg: IncomingMessage,
        cleaned_text: String,
        route_key: String,
        session_key: String,
        active_alias: String,
        bot_id: String,
        session_guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<()> {
        let target = if matches!(bot_id.as_str(), "" | "active" | "default") {
            ctx.orca.runtime_default_terminal().await
        } else { bot_id.clone() };
        let args = &self.cfg.dispatch;
        if let Some(permits) = self.limits.acquire(args, &account_id, &target) {
            if let Err(e) = self.store.task_state(&msg, crate::session::TaskState::Running).await {
                drop(session_guard);
                self.schedule_next_pending(&route_key).await;
                return Err(e);
            }
            return self.run_admitted(account_id, turn_id, ctx, msg, cleaned_text, route_key,
                session_key, active_alias, bot_id, session_guard, permits).await;
        }
        let wait = args.wait_secs;
        let slot = self.wait_slots.clone().try_acquire_owned().ok().filter(|_| wait > 0);
        let Some(slot) = slot else {
            drop(session_guard);
            self.schedule_next_pending(&route_key).await;
            self.store.task_state(&msg, crate::session::TaskState::Recoverable).await?;
            return self.send_text_reply(&ctx,&msg,"执行名额已满，未提交。请稍后用 /tasks 查看并恢复。").await;
        };
        let generation = self.current_session_generation(&session_key).await;
        let prefs = ctx.prefs.read().await.clone();
        let runtime = ctx.orca.runtime_prefs_snapshot();
        if let Err(e) = self.store.task_state(&msg, crate::session::TaskState::Waiting).await {
            drop(session_guard);
            self.schedule_next_pending(&route_key).await;
            return Err(e);
        }
        let router = self.clone();
        let tracked = self.in_flight.track();
        tokio::spawn(async move {
            let _tracked = tracked;
            let start = Instant::now();
            let mut reason = "等待执行名额超时，未提交。请用 /tasks 查看并恢复。";
            let mut last_check = start;
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                if start.elapsed().as_secs() >= u64::from(wait) { break; }
                if !intake_open().await || router.current_session_generation(&session_key).await != generation {
                    reason = "会话已变化，未提交。请用 /tasks 核对。";
                    break;
                }
                let Some(permits) = router.limits.acquire(&router.cfg.dispatch, &account_id, &target) else {
                    // A successful claim below also checks cancellation atomically. Poll SQLite
                    // only once per second when no capacity is available.
                    if last_check.elapsed().as_secs() >= 1 {
                        last_check = Instant::now();
                        match router.store.is_waiting(&msg).await {
                            Ok(true) => {}
                            Ok(false) => break,
                            Err(e) => {
                                tracing::warn!(error=%e,"查询等待状态失败");
                                reason = "无法核对等待状态，未提交。请用 /tasks 核对。";
                                break;
                            }
                        }
                    }
                    continue;
                };
                let current = router.accounts.read().await.get(&account_id).cloned();
                if !current.is_some_and(|c| Arc::ptr_eq(&c.prefs, &ctx.prefs))
                    || *ctx.prefs.read().await != prefs || ctx.orca.runtime_prefs_snapshot() != runtime
                    || router.current_bot_alias(&route_key).await != active_alias {
                    reason = "等待期间配置已变化，未提交。请用 /tasks 核对。";
                    break;
                }
                match router.store.claim_waiter(&msg).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => {
                        tracing::warn!(error=%e,"领取等待任务失败");
                        reason = "无法领取等待任务，未提交。请用 /tasks 核对。";
                        break;
                    }
                }
                drop(slot);
                if let Err(e) = router.run_admitted(account_id, turn_id, ctx, msg, cleaned_text,
                    route_key, session_key, active_alias, bot_id, session_guard, permits).await {
                    tracing::warn!(error=%e, "等待名额后执行失败");
                }
                return;
            }
            drop(slot);
            drop(session_guard);
            router.schedule_next_pending(&route_key).await;
            match router.store.expire_waiter(&msg).await {
                Ok(true) if intake_open().await => {
                    let _ = router.send_text_reply(&ctx,&msg,reason).await;
                }
                Err(e) => tracing::error!(error=%e,"等待任务未能转为可恢复状态"),
                _ => {}
            }
        });
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_admitted(
        &self,
        account_id: String,
        turn_id: String,
        ctx: AccountContext,
        msg: IncomingMessage,
        cleaned_text: String,
        route_key: String,
        session_key: String,
        active_alias: String,
        bot_id: String,
        session_guard: tokio::sync::OwnedMutexGuard<()>,
        permits: [tokio::sync::OwnedSemaphorePermit; 3],
    ) -> Result<()> {
        let journal_msg = msg.clone();
        let target=if matches!(bot_id.as_str(),""|"active"|"default") {
            ctx.orca.runtime_default_terminal().await
        }else{bot_id.clone()};
        match self.blocking_local_stop(&target,&session_key).await {
            Ok(None)=>{},
            blocked=>{
                let detail=match blocked {
                    Ok(Some(id))=>format!("原任务 #{id} 的 Orca 执行尚未确认结束"),
                    Err(e)=>{tracing::warn!(error=%e,"核对停止任务隔离闸失败");"无法核对原任务执行状态".into()},
                    Ok(None)=>unreachable!(),
                };
                // No request was submitted. Restore the payload cleared by the running claim.
                // /resume still goes through normal confirmation and admission.
                self.store.defer_unsubmitted_after_fence(&msg).await?;
                drop(permits);
                drop(session_guard);
                self.schedule_next_pending(&route_key).await;
                return self.send_text_reply(&ctx,&msg,&format!("{detail}，为防止错投，本任务未提交。请在 Orca 核对/停止后用 /tasks 查看并 /resume 恢复。")).await;
            }
        }
        let mut guard_slot = Some(session_guard);
        let res = self
            .execute_turn_with_lock(
                account_id,
                turn_id,
                ctx,
                msg,
                cleaned_text,
                route_key.clone(),
                session_key,
                active_alias,
                bot_id,
                permits,
                &mut guard_slot,
            )
            .await;
        // 若会话锁未移交给后台异步回复任务（同步完成或提前出错），立即释放并驱动队列下一条
        if let Some(g) = guard_slot.take() {
            if res.is_err() {
                let _ = self.store.task_state(&journal_msg, crate::session::TaskState::Unknown).await;
            }
            drop(g);
            self.schedule_next_pending(&route_key).await;
        }
        res
    }
}
