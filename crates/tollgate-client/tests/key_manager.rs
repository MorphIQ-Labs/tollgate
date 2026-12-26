use jiff::{SignedDuration, Timestamp};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tollgate_auth::{CredentialVerifier, HmacRegistry, SessionCredential};
use tollgate_client::{
    KeyManager, KeyManagerConfig, KeyManagerHealth, KeyManagerMonitor, KeyManagerReport,
};
use tollgate_core::KeyId;
#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;
use delegating::{DelegatingStore, RejectingStore, rejecting};

use tollgate_store::{Clock, CredentialRecord, CredentialSet, KeySource, ManualClock, StoreError};

const SECRET: &[u8] = b"fixture-key-manager-hmac-secret-108";
fn t(second: i64) -> Timestamp {
    Timestamp::from_second(second).unwrap()
}
fn config() -> KeyManagerConfig {
    KeyManagerConfig {
        refresh_interval: Duration::from_secs(5),
        fetch_timeout: Duration::from_secs(2),
        pass_timeout: Duration::from_secs(5),
        max_age: Duration::from_secs(20),
        shutdown_timeout: Duration::from_secs(1),
        ..KeyManagerConfig::default()
    }
}

#[derive(Clone)]
enum Reply {
    Keys(CredentialSet),
    AdvanceClock(CredentialSet, Arc<ManualClock>, Timestamp),
    Error,
    Hung,
    Panic,
}
/// The scripted reply and what the test observes about in-flight calls.
struct Source {
    reply: Mutex<Reply>,
    active: AtomicUsize,
    cancelled: AtomicUsize,
}

impl Source {
    /// The handle and the source to hand [`KeyManager::spawn`].
    fn new(keys: Vec<CredentialRecord>) -> (Arc<Self>, Arc<DelegatingStore<RejectingStore>>) {
        let source = Arc::new(Self {
            reply: Mutex::new(Reply::Keys(CredentialSet::try_new(keys).unwrap())),
            active: AtomicUsize::new(0),
            cancelled: AtomicUsize::new(0),
        });
        (Arc::clone(&source), scripted_source(&source))
    }

    fn set(&self, reply: Reply) {
        *self.reply.lock().unwrap() = reply;
    }
}

fn scripted_source(source: &Arc<Source>) -> Arc<DelegatingStore<RejectingStore>> {
    let source = Arc::clone(source);
    Arc::new(
        rejecting("a key-source fixture answers pages and nothing else").on_active_keys_page(
            move |_, now, after, limit| {
                let source = Arc::clone(&source);
                async move {
                    let reply = source.reply.lock().unwrap().clone();
                    match reply {
                        Reply::Keys(keys) => page(keys, now, after, limit),
                        Reply::AdvanceClock(keys, clock, now) => {
                            clock.set(now);
                            page(keys, now, after, limit)
                        }
                        Reply::Error => Err(StoreError("fixture outage".into())),
                        Reply::Panic => panic!("fixture task death"),
                        Reply::Hung => {
                            struct Pending(Arc<Source>);
                            impl Drop for Pending {
                                fn drop(&mut self) {
                                    self.0.active.fetch_sub(1, Ordering::SeqCst);
                                    self.0.cancelled.fetch_add(1, Ordering::SeqCst);
                                }
                            }
                            source.active.fetch_add(1, Ordering::SeqCst);
                            let _pending = Pending(Arc::clone(&source));
                            std::future::pending().await
                        }
                    }
                }
            },
        ),
    )
}

fn page(
    keys: CredentialSet,
    now: Timestamp,
    after: Option<KeyId>,
    limit: std::num::NonZeroUsize,
) -> Result<tollgate_store::KeyPage, StoreError> {
    let mut records: Vec<_> = keys
        .into_records()
        .into_iter()
        .filter(|key| after.is_none_or(|cursor| key.key_id > cursor))
        .filter(|key| key.not_after.is_none_or(|end| now < end))
        .take(limit.get() + 1)
        .collect();
    let next = if records.len() > limit.get() {
        records.pop();
        records.last().map(|key| key.key_id)
    } else {
        None
    };
    tollgate_store::KeyPage::try_new(1, now, after, limit, records, next)
}
fn minted(id: u128, until: Option<Timestamp>) -> (Vec<u8>, CredentialRecord) {
    let minted = HmacRegistry::new(SECRET).mint(KeyId(id)).unwrap();
    (
        minted.secret.to_vec(),
        CredentialRecord {
            key_id: minted.key_id,
            account_id: tollgate_core::AccountId(1),
            principal: minted.principal,
            digest: minted.digest,
            not_after: until,
        },
    )
}
async fn wait_for(
    monitor: &mut KeyManagerMonitor,
    now: Timestamp,
    condition: impl Fn(&KeyManagerReport) -> bool,
) -> KeyManagerReport {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let report = monitor.report(now);
            if condition(&report) {
                return report;
            }
            monitor
                .changed()
                .await
                .expect("task must remain alive until the expected progress");
        }
    })
    .await
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn projected_owners_follow_verified_keys_and_their_deadlines() {
    use tollgate_core::AccountId;
    let (first, a) = minted(1, None);
    let (second, b) = minted(2, Some(t(103)));
    let (third, mut c) = minted(3, None);
    c.account_id = AccountId(u128::MAX);
    let (source, pages) = Source::new(vec![a, b, c]);
    let clock = Arc::new(ManualClock::new(t(100)));
    let manager = KeyManager::spawn(pages, SECRET, clock.clone(), config()).unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    assert_eq!(verifier.verify_account(&first, t(100)), None);
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    assert_eq!(verifier.verify_account(b"unknown", t(100)), None);
    for (secret, key) in [(&first, a), (&second, b), (&third, c)] {
        assert_eq!(
            verifier.verify_account(secret, t(103) - SignedDuration::from_nanos(1)),
            Some((key.principal, key.account_id))
        );
    }
    assert_eq!(verifier.verify_account(&second, t(103)), None);
    assert_eq!(verifier.verify_account(&first, t(120)), None);
    source.set(Reply::Keys(CredentialSet::try_new(vec![c]).unwrap()));
    clock.set(t(105));
    tokio::time::advance(Duration::from_secs(5)).await;
    wait_for(&mut monitor, t(105), |r| r.stats.refreshes == 2).await;
    assert_eq!(verifier.verify_account(&first, t(105)), None);
    assert_eq!(
        verifier.verify_account(&third, t(105)),
        Some((c.principal, c.account_id))
    );
    manager.shutdown().await;
    assert_eq!(verifier.verify_account(&third, t(105)), None);
}

#[tokio::test(start_paused = true)]
async fn complete_refresh_replaces_keys_and_cached_proofs_keep_their_original_deadline() {
    let (first, a) = minted(1, None);
    let (second, b) = minted(2, Some(t(113)));
    let (source, pages) = Source::new(vec![a]);
    let clock = Arc::new(ManualClock::new(t(100)));
    let manager = KeyManager::spawn(pages.clone(), SECRET, clock.clone(), config()).unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    assert!(!monitor.report(t(100)).ready);
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    let session = SessionCredential::new();
    assert_eq!(
        session.authenticate(Some(&first), &verifier, t(100)),
        Some(a.principal)
    );
    assert_eq!(
        verifier.verify(&first).unwrap().reusable_until,
        Some(t(120))
    );
    source.set(Reply::Keys(CredentialSet::try_new(vec![b]).unwrap()));
    clock.set(t(105));
    tokio::time::advance(Duration::from_secs(5)).await;
    wait_for(&mut monitor, t(105), |r| r.stats.refreshes == 2).await;
    assert!(verifier.verify(&first).is_none());
    assert_eq!(
        verifier.verify(&second).unwrap().reusable_until,
        Some(t(113))
    );
    assert_eq!(
        session.authenticate(Some(&first), &verifier, t(119)),
        Some(a.principal)
    );
    assert!(
        session
            .authenticate(Some(&first), &verifier, t(120))
            .is_none()
    );
    let new_session = SessionCredential::new();
    assert!(
        new_session
            .authenticate(Some(&second), &verifier, t(113))
            .is_none()
    );
    source.set(Reply::Keys(CredentialSet::try_new(vec![]).unwrap()));
    clock.set(t(110));
    tokio::time::advance(Duration::from_secs(5)).await;
    let report = wait_for(&mut monitor, t(110), |r| r.stats.refreshes == 3).await;
    assert!(
        report.ready,
        "an authoritative empty feed is a healthy read"
    );
    assert_eq!(report.projected_keys, 0);
    assert!(verifier.verify(&second).is_none());
    assert!(!manager.shutdown().await.task_failed);
    assert!(!monitor.report(t(110)).ready);
}

#[tokio::test(start_paused = true)]
async fn an_outage_never_extends_projection_validity_and_recovery_replaces_it() {
    let (token, key) = minted(1, None);
    let (source, pages) = Source::new(vec![key]);
    let clock = Arc::new(ManualClock::new(t(100)));
    let manager = KeyManager::spawn(pages.clone(), SECRET, clock.clone(), config()).unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    source.set(Reply::Error);
    clock.set(t(105));
    tokio::time::advance(Duration::from_secs(5)).await;
    let report = wait_for(&mut monitor, t(105), |r| r.stats.failures == 1).await;
    assert_eq!(report.health, KeyManagerHealth::Degraded);
    assert!(report.ready);
    assert_eq!(report.usable_until, Some(t(120)));
    let session = SessionCredential::new();
    assert!(
        session
            .authenticate(Some(&token), &verifier, t(119))
            .is_some()
    );
    assert!(!monitor.report(t(120)).ready);
    assert!(
        session
            .authenticate(Some(&token), &verifier, t(120))
            .is_none()
    );
    source.set(Reply::Keys(CredentialSet::try_new(vec![key]).unwrap()));
    clock.set(t(120));
    tokio::time::advance(Duration::from_secs(5)).await;
    let report = wait_for(&mut monitor, t(120), |r| r.stats.refreshes == 2).await;
    assert!(report.ready);
    assert_eq!(report.usable_until, Some(t(140)));
    assert!(
        session
            .authenticate(Some(&token), &verifier, t(120))
            .is_some()
    );
    assert!(!manager.shutdown().await.task_failed);
}

#[tokio::test(start_paused = true)]
async fn hung_fetches_timeout_retry_and_shutdown_interrupts_the_pending_read() {
    let (source, pages) = Source::new(vec![]);
    source.set(Reply::Hung);
    let clock = Arc::new(ManualClock::new(t(100)));
    let manager = KeyManager::spawn(pages.clone(), SECRET, clock, config()).unwrap();
    let mut monitor = manager.monitor();
    tokio::task::yield_now().await;
    assert_eq!(source.active.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(2)).await;
    let report = wait_for(&mut monitor, t(100), |r| r.stats.timeouts == 1).await;
    assert!(!report.ready);
    assert_eq!(report.stats.failures, 1);
    assert_eq!(source.cancelled.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    assert_eq!(source.active.load(Ordering::SeqCst), 1);
    let start = tokio::time::Instant::now();
    let shutdown = manager.shutdown().await;
    assert_eq!(start, tokio::time::Instant::now());
    assert!(!shutdown.task_failed && !shutdown.deadline_expired);
    assert_eq!(source.active.load(Ordering::SeqCst), 0);
    assert_eq!(source.cancelled.load(Ordering::SeqCst), 2);
    assert_eq!(monitor.report(t(100)).health, KeyManagerHealth::Stopped);
    assert!(!monitor.report(t(100)).ready);
}

#[tokio::test(start_paused = true)]
async fn dropping_an_unpolled_shutdown_future_aborts_the_owned_refresh() {
    let (source, pages) = Source::new(vec![]);
    source.set(Reply::Hung);
    let manager = KeyManager::spawn(
        pages.clone(),
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        config(),
    )
    .unwrap();
    let monitor = manager.monitor();
    tokio::task::yield_now().await;
    assert_eq!(source.active.load(Ordering::SeqCst), 1);
    drop(manager.shutdown());
    tokio::task::yield_now().await;
    assert_eq!(source.active.load(Ordering::SeqCst), 0);
    assert_eq!(monitor.report(t(100)).health, KeyManagerHealth::Failed);
}

#[tokio::test(start_paused = true)]
async fn task_death_withdraws_new_verification_and_is_visible_to_the_monitor() {
    let (token, key) = minted(1, None);
    let (source, pages) = Source::new(vec![key]);
    let manager = KeyManager::spawn(
        pages.clone(),
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        config(),
    )
    .unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    source.set(Reply::Panic);
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    assert_eq!(monitor.report(t(100)).health, KeyManagerHealth::Failed);
    assert!(!monitor.report(t(100)).ready);
    assert!(verifier.verify(&token).is_none());
    assert!(manager.shutdown().await.task_failed);
}

#[test]
fn unusable_key_refresh_configuration_is_rejected_before_starting() {
    for bad in [
        Duration::ZERO,
        Duration::MAX,
        Duration::from_secs(i64::MAX as u64),
    ] {
        for field in 0..5 {
            let mut config = config();
            match field {
                0 => config.refresh_interval = bad,
                1 => config.fetch_timeout = bad,
                2 => config.max_age = bad,
                3 => config.shutdown_timeout = bad,
                _ => config.pass_timeout = bad,
            }
            assert!(config.validate().is_err());
        }
    }
    let mut config = config();
    config.max_age = config.refresh_interval + config.pass_timeout * 2;
    assert!(config.validate().is_err());
    config.max_age += Duration::from_nanos(1);
    assert!(config.validate().is_ok());
    config.fetch_timeout = config.pass_timeout;
    assert!(config.validate().is_ok());
    config.fetch_timeout += Duration::from_nanos(1);
    assert!(config.validate().is_err());
}

#[tokio::test(start_paused = true)]
async fn a_large_legitimate_projection_is_installed_without_truncation() {
    let records = (0..20_000u128)
        .map(|id| {
            let mut digest = [0; 32];
            digest[..16].copy_from_slice(&id.to_be_bytes());
            CredentialRecord {
                key_id: KeyId(id),
                account_id: tollgate_core::AccountId(1),
                principal: tollgate_core::Principal(id),
                digest,
                not_after: None,
            }
        })
        .collect();
    let manager = KeyManager::spawn(
        Source::new(records).1,
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        config(),
    )
    .unwrap();
    let mut monitor = manager.monitor();
    let report = wait_for(&mut monitor, t(100), |r| r.ready).await;
    assert_eq!(report.projected_keys, 20_000);
    assert_eq!(report.fetched_at, Some(t(100)));
    assert_eq!(
        report.usable_until,
        Some(t(100).checked_add(SignedDuration::from_secs(20)).unwrap())
    );
    assert!(!manager.shutdown().await.task_failed);
}

#[tokio::test(start_paused = true)]
async fn fetch_time_consumes_freshness_and_expired_responses_cannot_replace_the_table() {
    for completed in [119, 120, 121] {
        let (token, key) = minted(1, None);
        let clock = Arc::new(ManualClock::new(t(100)));
        let (source, pages) = Source::new(vec![]);
        source.set(Reply::AdvanceClock(
            CredentialSet::try_new(vec![key]).unwrap(),
            clock.clone(),
            t(completed),
        ));
        let manager = KeyManager::spawn(pages, SECRET, clock, config()).unwrap();
        let mut monitor = manager.monitor();
        let report = wait_for(&mut monitor, t(completed), |r| {
            r.stats.refreshes + r.stats.failures == 1
        })
        .await;
        assert_eq!(report.ready, completed < 120);
        if completed < 120 {
            assert_eq!(
                manager.verifier().verify(&token).unwrap().reusable_until,
                Some(t(120))
            );
            assert_eq!(report.fetched_at, Some(t(100)));
        } else {
            assert!(manager.verifier().verify(&token).is_none());
            assert_eq!(report.stats.failures, 1);
        }
        assert!(!manager.shutdown().await.task_failed);
    }
}

#[tokio::test(start_paused = true)]
async fn timestamp_overflow_cannot_renew_a_previously_valid_projection() {
    let (token, key) = minted(1, None);
    let clock = Arc::new(ManualClock::new(t(100)));
    let (_source, pages) = Source::new(vec![key]);
    assert!(KeyManager::spawn(pages.clone(), b"short", clock.clone(), config()).is_err());
    assert!(
        KeyManager::spawn(
            pages.clone(),
            SECRET,
            Arc::new(ManualClock::new(Timestamp::MAX)),
            config()
        )
        .is_err()
    );
    let manager = KeyManager::spawn(pages, SECRET, clock.clone(), config()).unwrap();
    let mut monitor = manager.monitor();
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    clock.set(Timestamp::MAX);
    tokio::time::advance(Duration::from_secs(5)).await;
    let report = wait_for(&mut monitor, Timestamp::MAX, |r| r.stats.failures == 1).await;
    assert!(!report.ready);
    assert_eq!(report.usable_until, Some(t(120)));
    assert_eq!(
        manager.verifier().verify(&token).unwrap().reusable_until,
        Some(t(120))
    );
    assert!(!manager.shutdown().await.task_failed);
}

/// A queue of replies and the cursors the manager asked for.
struct Scripted {
    replies: Mutex<std::collections::VecDeque<Result<tollgate_store::KeyPage, StoreError>>>,
    cursors: Mutex<Vec<Option<KeyId>>>,
}

fn scripted(
    replies: Vec<tollgate_store::KeyPage>,
) -> (Arc<Scripted>, Arc<DelegatingStore<RejectingStore>>) {
    let script = Arc::new(Scripted {
        replies: Mutex::new(replies.into_iter().map(Ok).collect()),
        cursors: Mutex::new(vec![]),
    });
    (Arc::clone(&script), scripted_pages(&script))
}

fn scripted_pages(script: &Arc<Scripted>) -> Arc<DelegatingStore<RejectingStore>> {
    let script = Arc::clone(script);
    Arc::new(
        rejecting("a scripted-page fixture answers pages and nothing else").on_active_keys_page(
            move |_, _now, after, _limit| {
                let script = Arc::clone(&script);
                async move {
                    script.cursors.lock().unwrap().push(after);
                    script
                        .replies
                        .lock()
                        .unwrap()
                        .pop_front()
                        .unwrap_or_else(|| Err(StoreError("script exhausted".into())))
                }
            },
        ),
    )
}

fn one_page(
    revision: u64,
    after: Option<KeyId>,
    record: CredentialRecord,
    more: bool,
) -> tollgate_store::KeyPage {
    tollgate_store::KeyPage::try_new(
        revision,
        t(100),
        after,
        std::num::NonZeroUsize::new(1).unwrap(),
        vec![record],
        more.then_some(record.key_id),
    )
    .unwrap()
}
fn paged_config(max_pages: usize) -> KeyManagerConfig {
    KeyManagerConfig {
        page_limit: std::num::NonZeroUsize::new(1).unwrap(),
        max_pages: std::num::NonZeroUsize::new(max_pages).unwrap(),
        ..config()
    }
}

#[tokio::test(start_paused = true)]
async fn revision_change_restarts_from_the_beginning_instead_of_omitting_a_new_key() {
    let (early, a) = minted(1, None);
    let (retired, b) = minted(2, None);
    let (last, c) = minted(3, None);
    // Between pages: revoke 2, insert 1 behind the cursor. Never publish 2+3.
    let (script, source) = scripted(vec![
        one_page(1, None, b, true),
        one_page(2, Some(b.key_id), c, false),
        one_page(2, None, a, true),
        one_page(2, Some(a.key_id), c, false),
    ]);
    let manager = KeyManager::spawn(
        source.clone(),
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        paged_config(4),
    )
    .unwrap();
    let verifier = manager.verifier();
    let report = wait_for(&mut manager.monitor(), t(100), |r| r.ready).await;
    assert_eq!(
        (
            report.stats.pages,
            report.stats.revision_conflicts,
            report.projected_keys
        ),
        (4, 1, 2)
    );
    assert_eq!(report.revision, Some(2));
    assert!(verifier.verify(&retired).is_none());
    assert!(verifier.verify(&early).is_some() && verifier.verify(&last).is_some());
    assert_eq!(
        *script.cursors.lock().unwrap(),
        vec![None, Some(KeyId(2)), None, Some(KeyId(1))]
    );
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn page_budget_and_revision_regression_preserve_the_previous_table_and_deadline() {
    let (old, a) = minted(1, None);
    let (new, b) = minted(2, None);
    let (_script, source) = scripted(vec![
        one_page(3, None, a, false),
        one_page(4, None, a, true),
        one_page(5, Some(a.key_id), b, false),
        one_page(2, None, b, false),
    ]);
    let clock = Arc::new(ManualClock::new(t(100)));
    let manager = KeyManager::spawn(source, SECRET, clock.clone(), paged_config(2)).unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    for failures in 1..=2 {
        clock.set(t(100 + failures * 5));
        tokio::time::advance(Duration::from_secs(5)).await;
        let r = wait_for(&mut monitor, clock.now(), |r| {
            r.stats.failures == failures as u64
        })
        .await;
        assert_eq!(r.health, KeyManagerHealth::Degraded);
        assert_eq!(r.stats.page_budget_exceeded, 1);
        assert_eq!(r.revision, Some(3));
        assert_eq!(r.usable_until, Some(t(120)));
        assert!(verifier.verify(&new).is_none());
        assert_eq!(verifier.verify(&old).unwrap().reusable_until, Some(t(120)));
    }
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn page_budget_cannot_publish_an_incomplete_first_table() {
    let (_, a) = minted(1, None);
    let manager = KeyManager::spawn(
        scripted(vec![one_page(1, None, a, true)]).1,
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        paged_config(1),
    )
    .unwrap();
    let r = wait_for(&mut manager.monitor(), t(100), |r| r.stats.failures == 1).await;
    assert!(!r.ready);
    assert_eq!(r.projected_keys, 0);
    assert_eq!(r.stats.page_budget_exceeded, 1);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_instance_clock_narrows_the_server_set_at_publication() {
    let (secret, a) = minted(1, Some(t(105)));
    let manager = KeyManager::spawn(
        scripted(vec![one_page(1, None, a, false)]).1,
        SECRET,
        Arc::new(ManualClock::new(t(105))),
        paged_config(1),
    )
    .unwrap();
    let r = wait_for(&mut manager.monitor(), t(105), |r| r.ready).await;
    assert_eq!(r.projected_keys, 0);
    assert!(manager.verifier().verify(&secret).is_none());
    manager.shutdown().await;
}

/// A source that does not withhold sharing across its pages: the records reach
/// the manager, which installs neither and counts both, and the rest of the
/// catalogue replaces the table that held one of them.
#[tokio::test(start_paused = true)]
async fn a_principal_shared_across_pages_is_withheld_from_the_whole_drain() {
    let (shared, a) = minted(1, None);
    let (kept, b) = minted(2, None);
    let copy = CredentialRecord {
        key_id: KeyId(3),
        ..a
    };
    let (_script, source) = scripted(vec![
        one_page(1, None, a, true),
        one_page(1, Some(a.key_id), b, false),
        one_page(2, None, a, true),
        one_page(2, Some(a.key_id), b, true),
        one_page(2, Some(b.key_id), copy, false),
    ]);
    let clock = Arc::new(ManualClock::new(t(100)));
    let manager = KeyManager::spawn(source, SECRET, clock.clone(), paged_config(3)).unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    wait_for(&mut monitor, t(100), |r| r.ready).await;
    assert!(verifier.verify(&shared).is_some());

    clock.set(t(105));
    tokio::time::advance(Duration::from_secs(5)).await;
    let report = wait_for(&mut monitor, t(105), |r| r.revision == Some(2)).await;
    assert!(report.ready);
    assert_eq!(report.projected_keys, 1);
    assert_eq!(report.stats.unreadable_credentials, 2);
    assert_eq!(report.stats.failures, 0);
    assert!(verifier.verify(&shared).is_none());
    assert!(verifier.verify(&kept).is_some());
    manager.shutdown().await;
}

/// A copy of a record lands behind the cursor between two pages of a real
/// store's drain. The revision moves, so the pass starts again, and the table
/// it publishes holds neither holder of the principal.
#[tokio::test(start_paused = true)]
async fn a_principal_shared_between_two_pages_is_never_installed() {
    use tollgate_store::{AccountConfig, AdminStore, GrantPolicy, KeyDirectory, MemoryStore};
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    let account = tollgate_core::AccountId(120);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: account,
            initial_balance: tollgate_core::CostUnits(1),
            status: tollgate_core::AccountStatus::Active,
            capacity_class: tollgate_core::CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    let keys: Vec<_> = (1..=3).map(|id| minted(id, None)).collect();
    for (_, key) in &keys {
        store
            .insert_key(tollgate_store::KeyRecord {
                key_id: key.key_id,
                account_id: account,
                principal: key.principal,
                digest: key.digest,
                not_after: None,
            })
            .await
            .unwrap();
    }
    let reads = Arc::new(AtomicUsize::new(0));
    let damaged = Arc::clone(&store);
    let source = DelegatingStore::wrapping(Arc::clone(&store)).on_active_keys_page(
        move |inner, now, after, limit| {
            let damaged = Arc::clone(&damaged);
            let reads = Arc::clone(&reads);
            async move {
                // The second read: page one already holds key 1.
                if reads.fetch_add(1, Ordering::SeqCst) == 1 {
                    damaged.copy_credential_identity(KeyId(3), KeyId(1));
                }
                KeySource::active_keys_page(&*inner, now, after, limit).await
            }
        },
    );
    let manager = KeyManager::spawn(
        Arc::new(source),
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        paged_config(8),
    )
    .unwrap();
    let verifier = manager.verifier();
    let report = wait_for(&mut manager.monitor(), t(100), |r| r.ready).await;
    assert_eq!(report.stats.revision_conflicts, 1);
    assert_eq!(report.projected_keys, 1);
    assert!(verifier.verify(&keys[0].0).is_none());
    assert!(verifier.verify(&keys[1].0).is_some());
    assert!(verifier.verify(&keys[2].0).is_none());
    manager.shutdown().await;
}

/// The same scripted pages, each delayed past the pass deadline.
fn slow_pages(script: &Arc<Scripted>) -> Arc<DelegatingStore<RejectingStore>> {
    let inner = scripted_pages(script);
    Arc::new(
        rejecting("a slow-page fixture answers pages and nothing else").on_active_keys_page(
            move |_, now, after, limit| {
                let inner = Arc::clone(&inner);
                async move {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    KeySource::active_keys_page(&*inner, now, after, limit).await
                }
            },
        ),
    )
}

#[tokio::test(start_paused = true)]
async fn per_call_progress_does_not_reset_the_pass_deadline() {
    let (_, a) = minted(1, None);
    let (_, b) = minted(2, None);
    let (script, _) = scripted(vec![
        one_page(1, None, a, true),
        one_page(1, Some(a.key_id), b, false),
    ]);
    let source = slow_pages(&script);
    let manager = KeyManager::spawn(
        source,
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        KeyManagerConfig {
            pass_timeout: Duration::from_millis(2500),
            ..paged_config(4)
        },
    )
    .unwrap();
    let mut monitor = manager.monitor();
    // The monitor deadline here allows the manager's two-and-a-half-second
    // budget; paused time advances to the timers without a wall-clock sleep.
    tokio::time::timeout(Duration::from_secs(3), async {
        while monitor.report(t(100)).stats.failures == 0 {
            monitor.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let report = monitor.report(t(100));
    assert_eq!(report.stats.pages, 1);
    assert_eq!(report.stats.pass_timeouts, 1);
    assert_eq!(report.stats.timeouts, 0);
    assert!(!report.ready);
    assert_eq!(report.projected_keys, 0);
    manager.shutdown().await;
}

/// A page that arrives exactly as the pass budget ends is read, but the pass
/// publishes nothing and asks for nothing further: not when more pages remain,
/// and not when that page completed the drain.
#[tokio::test(start_paused = true)]
async fn a_pass_whose_budget_ends_with_a_page_publishes_nothing() {
    let (_, a) = minted(1, None);
    let (_, b) = minted(2, None);
    // Each page takes 1500 ms.
    for (budget, pages) in [(1_500, 1), (3_000, 2)] {
        let (script, _) = scripted(vec![
            one_page(1, None, a, true),
            one_page(1, Some(a.key_id), b, false),
        ]);
        let manager = KeyManager::spawn(
            slow_pages(&script),
            SECRET,
            Arc::new(ManualClock::new(t(100))),
            KeyManagerConfig {
                pass_timeout: Duration::from_millis(budget),
                fetch_timeout: Duration::from_millis(budget),
                ..paged_config(4)
            },
        )
        .unwrap();
        let mut monitor = manager.monitor();
        tokio::time::timeout(Duration::from_secs(4), async {
            while monitor.report(t(100)).stats.failures == 0 {
                monitor.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let report = monitor.report(t(100));
        assert_eq!(report.stats.pages, pages, "{budget}");
        assert_eq!(report.stats.pass_timeouts, 1, "{budget}");
        assert_eq!(report.stats.timeouts, 0, "{budget}");
        assert_eq!(report.stats.page_budget_exceeded, 0, "{budget}");
        assert_eq!(report.stats.refreshes, 0, "{budget}");
        assert!(!report.ready, "{budget}");
        assert_eq!(report.projected_keys, 0, "{budget}");
        assert_eq!(
            script.cursors.lock().unwrap().len() as u64,
            pages,
            "{budget}"
        );
        manager.shutdown().await;
    }
}

#[tokio::test]
async fn a_32_byte_hmac_secret_is_accepted_and_31_bytes_are_refused() {
    let (_source, pages) = Source::new(vec![]);
    let clock = Arc::new(ManualClock::new(t(100)));
    assert!(KeyManager::spawn(pages.clone(), &[1; 31], clock.clone(), config()).is_err());
    let manager = KeyManager::spawn(pages, &[1; 32], clock, config()).unwrap();
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_page_for_another_request_never_publishes() {
    let (_, a) = minted(1, None);
    let (_script, source) = scripted(vec![one_page(1, Some(KeyId(0)), a, false)]);
    let manager = KeyManager::spawn(
        source,
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        paged_config(1),
    )
    .unwrap();
    assert_eq!(
        manager.monitor().report(t(100)).health,
        KeyManagerHealth::Starting
    );
    let r = wait_for(&mut manager.monitor(), t(100), |r| r.stats.failures == 1).await;
    assert!(!r.ready);
    assert_eq!(r.projected_keys, 0);
    manager.shutdown().await;
}
#[tokio::test(start_paused = true)]
async fn repairing_source_expiry_requires_resetting_preupgrade_cached_proofs() {
    // A legacy zero-microsecond row may have advertised zero for an actual
    // expiry at -1 ns. Migration's earliest safe bound is -999 ns.
    let (token, old) = minted(118, Some(t(0)));
    let corrected = CredentialRecord {
        not_after: Some(t(0) - SignedDuration::from_nanos(999)),
        ..old
    };
    let (source, pages) = Source::new(vec![old]);
    let clock = Arc::new(ManualClock::new(t(-1)));
    let manager = KeyManager::spawn(pages.clone(), SECRET, clock, config()).unwrap();
    let verifier = manager.verifier();
    let mut monitor = manager.monitor();
    wait_for(&mut monitor, t(-1), |r| r.ready).await;
    let session = SessionCredential::new();
    assert_eq!(
        session.authenticate(Some(&token), &verifier, t(-1)),
        Some(old.principal)
    );
    source.set(Reply::Keys(
        CredentialSet::try_new(vec![corrected]).unwrap(),
    ));
    tokio::time::advance(Duration::from_secs(5)).await;
    wait_for(&mut monitor, t(-1), |r| r.stats.refreshes == 2).await;
    assert_eq!(
        verifier.verify(&token).unwrap().reusable_until,
        corrected.not_after
    );
    let actual_expiry = t(0) - SignedDuration::from_nanos(1);
    // Refresh does not retroactively rewrite issued session evidence. This
    // pins the need to clear it during the coordinated upgrade, not an
    // assertion that a database migration alone repairs warm sessions.
    assert_eq!(
        session.authenticate(Some(&token), &verifier, actual_expiry),
        Some(old.principal)
    );
    assert!(
        session
            .authenticate(None, &verifier, actual_expiry)
            .is_none()
    );
    assert!(
        session
            .authenticate(Some(&token), &verifier, actual_expiry)
            .is_none()
    );
    assert!(
        SessionCredential::new()
            .authenticate(Some(&token), &verifier, actual_expiry)
            .is_none()
    );
    assert_eq!(
        SessionCredential::new().authenticate(
            Some(&token),
            &verifier,
            corrected.not_after.unwrap() - SignedDuration::from_nanos(1)
        ),
        Some(old.principal)
    );
    manager.shutdown().await;
}

/// `changed` waits for news. One that answered without any would turn every
/// monitoring loop into a spin (GH-114).
#[tokio::test(start_paused = true)]
async fn a_monitor_waits_when_nothing_has_changed() {
    let (_source, keys) = Source::new(Vec::new());
    let manager = KeyManager::spawn(
        keys,
        SECRET,
        Arc::new(ManualClock::new(t(100))),
        KeyManagerConfig {
            refresh_interval: Duration::from_secs(60),
            max_age: Duration::from_secs(600),
            ..paged_config(4)
        },
    )
    .unwrap();
    let mut monitor = manager.monitor();
    // Not `wait_for`: it relies on `changed` waiting, and would spin here.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        monitor.report(t(100)).stats.refreshes > 0,
        "a pass published"
    );

    // Whatever the first pass published is read once; then there is nothing.
    let mut waited = false;
    for _ in 0..16 {
        if tokio::time::timeout(Duration::ZERO, monitor.changed())
            .await
            .is_err()
        {
            waited = true;
            break;
        }
    }
    assert!(waited, "`changed` kept answering with nothing published");
}
