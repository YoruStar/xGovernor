//! Local intent drivers under the deployment's exclusive writer ownership.
use crate::{DeploymentGuard, SessionDomainError};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

type Registry = Mutex<BTreeMap<String, Weak<Slot>>>;
struct Slot {
    key: String,
    registry: Weak<Registry>,
    lock: Arc<AsyncMutex<()>>,
}
impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut entries) = registry.lock() {
                if entries
                    .get(&self.key)
                    .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
                {
                    entries.remove(&self.key);
                }
            }
        }
    }
}
#[derive(Default)]
pub(crate) struct Drivers(Arc<Registry>);
struct Lease {
    _lock: OwnedMutexGuard<()>,
    _slot: Arc<Slot>,
    _deployment: Arc<DeploymentGuard>,
}
tokio::task_local! {
    static DRIVER: Arc<Lease>;
}
/// Keeps an already submitted SQL closure inside its original driver's lifetime.
pub(crate) fn transaction_lifetime() -> Option<impl Send + 'static> {
    DRIVER.try_with(Clone::clone).ok()
}
fn unavailable() -> SessionDomainError {
    SessionDomainError::Unavailable {
        message: "joint intent driver unavailable".into(),
    }
}
impl DeploymentGuard {
    /// Runs one bounded driver. Dropping the waiter does not cancel admitted work.
    /// `None` is a nonblocking recovery attempt; a busy intent stays pending.
    pub async fn drive_joint<T, F>(
        self: &Arc<Self>,
        intent: String,
        wait: Option<Duration>,
        budget: Duration,
        work: F,
    ) -> Result<Option<T>, SessionDomainError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, SessionDomainError>> + Send + 'static,
    {
        self.validate()?;
        if intent.is_empty() || budget.is_zero() {
            return Err(unavailable());
        }
        let lock = {
            let mut registry = self.drivers.0.lock().map_err(|_| unavailable())?;
            registry.retain(|_, entry| entry.strong_count() != 0);
            if let Some(lock) = registry.get(&intent).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(Slot {
                    key: intent.clone(),
                    registry: Arc::downgrade(&self.drivers.0),
                    lock: Arc::new(AsyncMutex::new(())),
                });
                registry.insert(intent, Arc::downgrade(&lock));
                lock
            }
        };
        let held = match wait {
            Some(wait) => tokio::time::timeout(wait, lock.lock.clone().lock_owned())
                .await
                .map_err(|_| unavailable())?,
            None => match lock.lock.clone().try_lock_owned() {
                Ok(held) => held,
                Err(_) => return Ok(None),
            },
        };
        let lease = Arc::new(Lease {
            _lock: held,
            _slot: lock,
            _deployment: self.clone(),
        });
        let task = tokio::spawn(DRIVER.scope(lease, async move {
            tokio::time::timeout(budget, work)
                .await
                .map_err(|_| unavailable())?
        }));
        task.await.map_err(|_| unavailable())?.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JointBudgetPolicy, JointResourceBudget, SqliteSessionRepository};
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicBool, Ordering},
    };
    fn fixture() -> (
        tempfile::TempDir,
        Arc<DeploymentGuard>,
        Arc<SqliteSessionRepository>,
        Arc<SqliteSessionRepository>,
    ) {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let db = root.path().join("db");
        drop(SqliteSessionRepository::open(&db).unwrap());
        let locks = root.path().join("locks");
        std::fs::create_dir(&locks).unwrap();
        std::fs::set_permissions(&locks, std::fs::Permissions::from_mode(0o700)).unwrap();
        let resources: Vec<PathBuf> = vec![root.path().join("managed")];
        std::fs::create_dir(&resources[0]).unwrap();
        let policy = JointBudgetPolicy::from([(
            "record_bytes".into(),
            JointResourceBudget {
                total: 1_000_000,
                recovery_reserve: 1000,
            },
        )]);
        let guard = DeploymentGuard::acquire(&db, "local", &locks, &resources, &policy).unwrap();
        let a = Arc::new(guard.repository(policy.clone()).unwrap());
        let b = Arc::new(guard.repository(policy).unwrap());
        (root, guard, a, b)
    }
    #[tokio::test]
    async fn cancelled_waiters_do_not_cancel_drivers_or_accumulate_registry_entries() {
        let (_root, guard, _, _) = fixture();
        for i in 0..25 {
            let id = format!("intent-{i}");
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (release, gate) = tokio::sync::oneshot::channel();
            let g = guard.clone();
            let key = id.clone();
            let waiter = tokio::spawn(async move {
                g.drive_joint(
                    key,
                    Some(Duration::from_secs(1)),
                    Duration::from_secs(2),
                    async move {
                        entered.send(()).unwrap();
                        gate.await.unwrap();
                        Ok(())
                    },
                )
                .await
            });
            ready.await.unwrap();
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            let called = Arc::new(AtomicBool::new(false));
            let flag = called.clone();
            assert!(guard
                .drive_joint(id.clone(), None, Duration::from_secs(1), async move {
                    flag.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
                .unwrap()
                .is_none());
            assert!(!called.load(Ordering::SeqCst));
            {
                let mut queued = Box::pin(guard.drive_joint(
                    id.clone(),
                    Some(Duration::from_secs(1)),
                    Duration::from_secs(1),
                    async { Ok(()) },
                ));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(queued.as_mut().poll(&mut context).is_pending());
                drop(queued);
            }
            assert!(matches!(
                guard
                    .drive_joint(
                        id.clone(),
                        Some(Duration::from_millis(10)),
                        Duration::from_secs(1),
                        async { Ok(()) }
                    )
                    .await,
                Err(SessionDomainError::Unavailable { .. })
            ));
            assert_eq!(
                guard
                    .drive_joint(
                        format!("independent-{i}"),
                        None,
                        Duration::from_secs(1),
                        async { Ok(7) }
                    )
                    .await
                    .unwrap(),
                Some(7)
            );
            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if guard
                        .drive_joint(id.clone(), None, Duration::from_secs(1), async { Ok(()) })
                        .await
                        .unwrap()
                        .is_some()
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(guard.drivers.0.lock().unwrap().is_empty());
        }
    }
    #[tokio::test]
    async fn sql_closures_hold_the_driver_through_timeout_cancellation_and_panic() {
        for mode in ["timeout", "cancel", "panic"] {
            for rollback in [false, true] {
                let (_root, guard, repo, reader) = fixture();
                repo.joint_transaction(|tx| {
                    tx.execute_batch("CREATE TABLE driver_probe(id INTEGER PRIMARY KEY)")?;
                    Ok(())
                })
                .await
                .unwrap();
                let (started, ready) = tokio::sync::oneshot::channel();
                let (release, gate) = std::sync::mpsc::channel();
                let (panic_now, panic_gate) = tokio::sync::oneshot::channel::<()>();
                let g = guard.clone();
                let budget = if mode == "timeout" {
                    Duration::from_millis(100)
                } else {
                    Duration::from_secs(2)
                };
                let waiter = tokio::spawn(async move {
                    g.drive_joint("original".into(),Some(Duration::from_secs(1)),budget,async move {
                    let transaction=repo.joint_transaction(move |tx| {
                        tx.execute("INSERT INTO driver_probe VALUES(1)",[])?;
                        started.send(()).unwrap();
                        gate.recv_timeout(Duration::from_secs(5)).unwrap();
                        if rollback {return Err(SessionDomainError::Unavailable{message:"injected rollback".into()}.into());}
                        Ok(())
                    });
                    tokio::select! { result=transaction=>result, _=panic_gate=>panic!("injected driver exit") }
                }).await
                });
                ready.await.unwrap();
                match mode {
                    "timeout" => {
                        assert!(matches!(
                            waiter.await.unwrap(),
                            Err(SessionDomainError::Unavailable { .. })
                        ));
                    }
                    "cancel" => {
                        waiter.abort();
                        assert!(waiter.await.unwrap_err().is_cancelled());
                    }
                    _ => {
                        panic_now.send(()).unwrap();
                        assert!(matches!(
                            waiter.await.unwrap(),
                            Err(SessionDomainError::Unavailable { .. })
                        ));
                    }
                }
                assert!(guard
                    .drive_joint("original".into(), None, Duration::from_secs(1), async {
                        Ok(())
                    })
                    .await
                    .unwrap()
                    .is_none());
                release.send(()).unwrap();
                let count = tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        let r = reader.clone();
                        if let Some(n) = guard
                            .drive_joint(
                                "original".into(),
                                None,
                                Duration::from_secs(1),
                                async move {
                                    r.joint_transaction(|tx| {
                                        Ok(tx.query_row(
                                            "SELECT count(*) FROM driver_probe",
                                            [],
                                            |r| r.get::<_, u64>(0),
                                        )?)
                                    })
                                    .await
                                },
                            )
                            .await
                            .unwrap()
                        {
                            break n;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(count, if rollback { 0 } else { 1 });
                assert!(guard.drivers.0.lock().unwrap().is_empty());
                eprintln!("late SQL mode={mode} rollback={rollback} retained_until_settled=true rows={count}");
            }
        }
    }
}
