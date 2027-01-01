use crate::config::DispatchPolicy;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Permits follow the executing turn, including its background reply listener.
/// Never wait inside an ingress worker, so control commands remain responsive.
pub(crate) struct Limits {
    global: Arc<Semaphore>,
    pools: Mutex<HashMap<String, Weak<Semaphore>>>,
}

impl Limits {
    pub fn new(cfg: &DispatchPolicy) -> Self {
        Self { global: Arc::new(Semaphore::new(cfg.global_limit)), pools: Mutex::default() }
    }

    fn scoped(&self, key: String, limit: usize) -> Arc<Semaphore> {
        let mut pools = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        if pools.len() > 256 {
            pools.retain(|_, v| v.strong_count() > 0);
        }
        if let Some(pool) = pools.get(&key).and_then(Weak::upgrade) {
            return pool;
        }
        let pool = Arc::new(Semaphore::new(limit));
        pools.insert(key, Arc::downgrade(&pool));
        pool
    }

    pub fn acquire(&self, cfg: &DispatchPolicy, account: &str, target: &str)
        -> Option<[OwnedSemaphorePermit; 3]> {
        Some([
            self.global.clone().try_acquire_owned().ok()?,
            self.scoped(format!("account:{account}"), cfg.account_limit).try_acquire_owned().ok()?,
            self.scoped(format!("target:{}",target.trim().to_lowercase()), cfg.agent_limit).try_acquire_owned().ok()?,
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_claims_never_exceed_capacity_or_leak_permits() {
        let cfg = DispatchPolicy { global_limit: 4, account_limit: 2, ..Default::default() };
        let limits = Arc::new(Limits::new(&cfg));
        let mut workers = tokio::task::JoinSet::new();
        for n in 0..1000 {
            let limits = limits.clone();
            let cfg = cfg.clone();
            workers.spawn(async move {
                let account = format!("acct-{}", n % 3);
                let target = format!("bot:{}", n % 7);
                loop {
                    if let Some(permits) = limits.acquire(&cfg,&account,&target) {
                        tokio::task::yield_now().await;
                        assert!(limits.acquire(&cfg,"extra",&target).is_none());
                        drop(permits);
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            });
        }
        while let Some(result) = workers.join_next().await { result.unwrap(); }
        assert_eq!(limits.global.available_permits(),4);
    }

    #[test]
    fn limits_are_shared_across_accounts_and_released() {
        let cfg = DispatchPolicy { global_limit: 2, account_limit: 1, ..Default::default() };
        let limits = Limits::new(&cfg);
        let a = limits.acquire(&cfg,"a","bot:X").unwrap();
        assert!(limits.acquire(&cfg,"b","bot:x").is_none());
        assert!(limits.acquire(&cfg,"a","bot:y").is_none());
        let _b = limits.acquire(&cfg,"b","bot:y").unwrap();
        assert!(limits.acquire(&cfg,"c","bot:z").is_none());
        drop(a);
        assert!(limits.acquire(&cfg,"c","bot:x").is_some());
    }
}
