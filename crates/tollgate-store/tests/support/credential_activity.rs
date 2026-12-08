//! Identical backend scenarios: the two harnesses supply isolated stores.
use jiff::Timestamp;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, CapacityClass, CostTable, CostUnits, Generation,
    KeyId, PermissionBits, PolicyRevision, Principal, PublishableSnapshot, RequestId,
    ResolvedLimits, UsageEvent, UsageSource,
};
use tollgate_store::{
    AccountConfig, AdminStore, CredentialActivityState as State, KeyDirectory, KeyRecord,
    PublishSnapshotError, UsageSink,
};

pub trait Backend: KeyDirectory + UsageSink + AdminStore + tollgate_store::SnapshotSource {}
impl<T: KeyDirectory + UsageSink + AdminStore + tollgate_store::SnapshotSource> Backend for T {}

fn t(seconds: i64) -> Timestamp {
    Timestamp::from_second(seconds).unwrap()
}

pub async fn setup(store: &impl Backend) {
    for account in [1, 2] {
        AdminStore::create_account(
            store,
            AccountConfig {
                account_id: AccountId(account),
                initial_balance: CostUnits(1000),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }
    for (id, account) in [(1, 1), (2, 1), (3, 2)] {
        let principal = Principal(id + 100);
        let mut digest = [0x99; 32];
        digest[..16].copy_from_slice(&principal.0.to_be_bytes());
        store
            .insert_key(KeyRecord {
                key_id: KeyId(id),
                account_id: AccountId(account),
                principal,
                digest,
                not_after: if id == 2 { Some(t(5)) } else { None },
            })
            .await
            .unwrap();
    }
}

pub fn event(id: u128, key: Option<u128>, at: i64) -> UsageEvent {
    UsageEvent::new(
        RequestId(id),
        AccountId(1),
        UsageSource::Overage,
        CostUnits(1),
        t(at),
        PolicyRevision::UNSTATED,
        key.map(KeyId),
    )
}

pub fn snapshot(key: Option<KeyId>, account: AccountId, generation: u64) -> PublishableSnapshot {
    let mut snapshot = AccountSnapshot::builder(
        account,
        Generation(generation),
        AccountStatus::Active,
        t(10000),
        PermissionBits::bit(0),
        ResolvedLimits::new(10),
        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .build();
    snapshot.key_id = key;
    PublishableSnapshot::try_new(Arc::new(snapshot)).unwrap()
}

async fn state(store: &impl Backend, id: u128) -> State {
    store.credential_activity(&[KeyId(id)]).await.unwrap()[0].state
}

pub async fn committed_usage_attributes_each_event_and_preserves_replay_identity(
    store: &impl Backend,
) {
    assert_eq!(
        store.ingest(&[], t(0)).await.unwrap(),
        tollgate_store::IngestReport {
            accepted: 0,
            duplicate: 0,
            rejected: 0,
            unattributed: Some(0),
            failures: Default::default(),
        },
        "an empty batch confirms zero attribution loss, not unavailable reporting",
    );
    let original = event(1, Some(1), 20);
    let altered = event(1, Some(2), 90);
    let report = store
        .ingest(&[original, altered, event(2, Some(1), 10)], t(100))
        .await
        .unwrap();
    assert_eq!(
        (
            report.accepted,
            report.duplicate,
            report.rejected,
            report.unattributed
        ),
        (2, 1, 0, Some(0))
    );
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(20)
        }
    );
    assert_eq!(state(store, 2).await, State::Unobserved);
    let report = store
        .ingest(&[altered, event(2, Some(1), 500), original], t(600))
        .await
        .unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.unattributed),
        (0, 3, Some(0))
    );
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(20)
        }
    );
    assert_eq!(state(store, 2).await, State::Unobserved);
    // Two attributable events for one key advance zero rows at an older time.
    let report = store
        .ingest(&[event(3, Some(1), 9), event(4, Some(1), 8)], t(600))
        .await
        .unwrap();
    assert_eq!((report.accepted, report.unattributed), (2, Some(0)));
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(20)
        }
    );
    store
        .ingest(&[event(5, Some(1), 30)], t(600))
        .await
        .unwrap();
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(30)
        }
    );
}

pub async fn missing_unknown_and_wrong_account_attribution_preserve_billing(store: &impl Backend) {
    let mut rejected = event(9, Some(1), 900);
    rejected.account_id = AccountId(999);
    let events = [
        event(1, None, 10),
        event(2, Some(404), 20),
        event(3, Some(3), 30),
        event(4, Some(1), 40),
        rejected,
    ];
    let report = store.ingest(&events, t(1000)).await.unwrap();
    assert_eq!(
        (
            report.accepted,
            report.duplicate,
            report.rejected,
            report.unattributed
        ),
        (4, 0, 1, Some(3))
    );
    report.validate(events.len()).unwrap();
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(40)
        }
    );
    assert_eq!(state(store, 3).await, State::Unobserved);
    assert_eq!(state(store, 404).await, State::Unknown);
    let replay = store.ingest(&events, t(2000)).await.unwrap();
    assert_eq!(
        (replay.duplicate, replay.rejected, replay.unattributed),
        (4, 1, Some(0))
    );
}

pub async fn retired_activity_never_changes_the_credential_revision(store: &impl Backend) {
    store.revoke_key(KeyId(1), t(3)).await.unwrap();
    let limit = NonZeroUsize::new(10).unwrap();
    let before = store.active_keys_page(t(10), None, limit).await.unwrap();
    store
        .ingest(&[event(1, Some(1), 2), event(2, Some(2), 4)], t(20))
        .await
        .unwrap();
    let after = store.active_keys_page(t(10), None, limit).await.unwrap();
    assert_eq!(before.revision(), after.revision());
    assert_eq!(before.records(), after.records());
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(2)
        }
    );
    assert_eq!(
        state(store, 2).await,
        State::Committed {
            last_committed_at: t(4)
        }
    );
}

pub async fn activity_reads_preserve_every_requested_key_and_its_state(store: &impl Backend) {
    store.ingest(&[event(1, Some(1), 10)], t(20)).await.unwrap();
    assert!(store.credential_activity(&[]).await.unwrap().is_empty());
    let keys: Vec<_> = [KeyId(404), KeyId(1), KeyId(2), KeyId(1)]
        .into_iter()
        .cycle()
        .take(tollgate_store::MAX_INGEST_BATCH + 5)
        .collect();
    let values = store.credential_activity(&keys).await.unwrap();
    assert_eq!(values.len(), keys.len());
    for (&key_id, value) in keys.iter().zip(values) {
        assert_eq!(value.key_id, key_id);
        assert_eq!(
            value.state,
            match key_id.0 {
                404 => State::Unknown,
                1 => State::Committed {
                    last_committed_at: t(10)
                },
                2 => State::Unobserved,
                _ => unreachable!(),
            }
        );
    }
}

pub async fn publication_checks_the_stated_credential_binding(store: &impl Backend) {
    use tollgate_store::SnapshotResolution;
    AdminStore::publish_snapshot(
        store,
        Principal(101),
        snapshot(Some(KeyId(1)), AccountId(1), 1),
    )
    .await
    .unwrap();
    let mut pushes = store.subscribe();
    for (key, account) in [(2, 1), (3, 1), (1, 2), (404, 1)] {
        let error = AdminStore::publish_snapshot(
            store,
            Principal(101),
            snapshot(Some(KeyId(key)), AccountId(account), 2),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            PublishSnapshotError::CredentialMismatch { key_id: KeyId(key) }
        );
        assert!(pushes.try_recv().is_err());
        let SnapshotResolution::Present(current) = store.snapshot(Principal(101)).await.unwrap()
        else {
            panic!("lost predecessor")
        };
        assert_eq!(current.generation, Generation(1));
    }
    AdminStore::publish_snapshot(store, Principal(404), snapshot(None, AccountId(1), 1))
        .await
        .unwrap();
}

pub async fn concurrent_activity_commits_converge_to_the_maximum(store: &impl Backend) {
    let a = [event(1, Some(1), 30), event(2, Some(2), 40)];
    let b = [event(3, Some(2), 20), event(4, Some(1), 10)];
    let (a, b) = tokio::join!(store.ingest(&a, t(100)), store.ingest(&b, t(100)));
    assert_eq!(a.unwrap().accepted + b.unwrap().accepted, 4);
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(30)
        }
    );
    assert_eq!(
        state(store, 2).await,
        State::Committed {
            last_committed_at: t(40)
        }
    );
}

pub async fn activity_uses_durable_microsecond_precision(store: &impl Backend) {
    for (id, at) in [
        Timestamp::MIN,
        "1969-12-31T23:59:59.999999123Z".parse().unwrap(),
        "2026-09-09T12:00:00.123456789Z".parse().unwrap(),
        Timestamp::MAX,
    ]
    .into_iter()
    .enumerate()
    {
        let mut event = event(id as u128 + 1, Some(1), 0);
        event.occurred_at = at;
        store.ingest(&[event], t(0)).await.unwrap();
        assert_eq!(
            state(store, 1).await,
            State::Committed {
                last_committed_at: Timestamp::new(
                    at.as_second(),
                    at.subsec_nanosecond() / 1_000 * 1_000
                )
                .unwrap(),
            }
        );
    }
}

pub async fn a_failed_batch_preserves_activity_and_canonical_events(
    store: &impl Backend,
    unit_ceiling: u64,
) {
    store.ingest(&[event(1, Some(1), 10)], t(20)).await.unwrap();
    let mut overflow = event(3, Some(1), 30);
    overflow.units = CostUnits(unit_ceiling);
    let error = store
        .ingest(&[event(2, Some(1), 20), overflow], t(40))
        .await
        .unwrap_err();
    assert!(!error.is_retryable());
    assert_eq!(
        state(store, 1).await,
        State::Committed {
            last_committed_at: t(10)
        }
    );
    let retry = store.ingest(&[event(2, Some(1), 20)], t(50)).await.unwrap();
    assert_eq!((retry.accepted, retry.duplicate), (1, 0));
}

fn generation_of(resolution: tollgate_store::SnapshotResolution) -> Option<(u64, bool)> {
    use tollgate_store::SnapshotResolution;
    match resolution {
        SnapshotResolution::Present(snapshot) => Some((snapshot.generation.0, false)),
        SnapshotResolution::Revoked { generation } => Some((generation.0, true)),
        SnapshotResolution::Unknown => None,
        SnapshotResolution::Unreadable { .. } => panic!("a row the store wrote must read"),
    }
}

fn snapshot_state(generation: u64, revoked: bool) -> tollgate_store::AdminState {
    tollgate_store::AdminState::Snapshot {
        generation: Generation(generation),
        revoked,
    }
}

/// An operator names a credential by `(account, key)`; the store resolves
/// its principal and applies every rule the principal route applies (GL-143).
pub async fn key_bound_publication_resolves_the_principal_in_the_store(store: &impl Backend) {
    use tollgate_store::{AdminState, SnapshotResolution};
    let mut pushes = store.subscribe();
    let receipt = store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), 1),
        )
        .await
        .unwrap();
    assert_eq!(
        (receipt.before, receipt.after),
        (AdminState::Absent, snapshot_state(1, false))
    );
    let push = pushes.try_recv().expect("a publication is pushed");
    assert_eq!(
        push.principal,
        Principal(101),
        "bound to the key's own principal"
    );
    assert!(matches!(push.resolution, SnapshotResolution::Present(_)));
    assert_eq!(
        generation_of(store.snapshot(Principal(101)).await.unwrap()),
        Some((1, false))
    );

    // A replay at or below the stored generation is a silent no-op (GL-15).
    let replay = store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), 1),
        )
        .await
        .unwrap();
    assert_eq!(replay.before, replay.after);
    assert!(pushes.try_recv().is_err());

    let removed = store
        .remove_key_snapshot(AccountId(1), KeyId(1))
        .await
        .unwrap();
    assert_eq!(
        (removed.before, removed.after),
        (snapshot_state(1, false), snapshot_state(1, true))
    );
    assert!(matches!(
        pushes
            .try_recv()
            .expect("a withdrawal is pushed")
            .resolution,
        SnapshotResolution::Revoked { .. }
    ));
    let again = store
        .remove_key_snapshot(AccountId(1), KeyId(1))
        .await
        .unwrap();
    assert_eq!(
        (again.before, again.after),
        (snapshot_state(1, true), snapshot_state(1, true))
    );
    assert!(
        pushes.try_recv().is_err(),
        "an unchanged tombstone is not re-announced"
    );

    // The tombstone keeps its generation: only a strictly newer one revives.
    let stale = store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), 1),
        )
        .await
        .unwrap();
    assert_eq!(stale.before, stale.after);
    store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), 2),
        )
        .await
        .unwrap();
    assert_eq!(
        generation_of(store.snapshot(Principal(101)).await.unwrap()),
        Some((2, false))
    );
}

/// A foreign or unknown key, and a snapshot not stating the path's key or
/// account, publish nothing and push nothing.
pub async fn key_bound_publication_is_bound_to_the_account_and_key(store: &impl Backend) {
    use tollgate_store::KeySnapshotError;
    let mut pushes = store.subscribe();
    for (account, key) in [(2, 1), (1, 404), (1, 3)] {
        assert_eq!(
            store
                .publish_key_snapshot(
                    AccountId(account),
                    KeyId(key),
                    snapshot(Some(KeyId(key)), AccountId(account), 1)
                )
                .await
                .unwrap_err(),
            KeySnapshotError::UnknownCredential,
            "account {account}, key {key}"
        );
        assert_eq!(
            store
                .remove_key_snapshot(AccountId(account), KeyId(key))
                .await
                .unwrap_err(),
            KeySnapshotError::UnknownCredential
        );
    }
    for stated in [
        snapshot(None, AccountId(1), 1),
        snapshot(Some(KeyId(2)), AccountId(1), 1),
        snapshot(Some(KeyId(1)), AccountId(2), 1),
    ] {
        assert_eq!(
            store
                .publish_key_snapshot(AccountId(1), KeyId(1), stated)
                .await
                .unwrap_err(),
            KeySnapshotError::Publish(PublishSnapshotError::CredentialMismatch {
                key_id: KeyId(1)
            })
        );
    }
    assert!(pushes.try_recv().is_err());
    for principal in [101, 102, 103] {
        assert_eq!(
            generation_of(store.snapshot(Principal(principal)).await.unwrap()),
            None
        );
    }
}

/// Revocation is terminal (INVARIANTS.md GL-27): a retired credential is never
/// granted a snapshot again, but its snapshot can still be withdrawn. Expiry
/// is not retirement.
pub async fn a_retired_credential_is_never_granted_a_snapshot_but_can_be_withdrawn(
    store: &impl Backend,
) {
    use tollgate_store::KeySnapshotError;
    store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), 1),
        )
        .await
        .unwrap();
    store.revoke_key(KeyId(1), t(1)).await.unwrap();
    assert_eq!(
        store
            .publish_key_snapshot(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), 2)
            )
            .await
            .unwrap_err(),
        KeySnapshotError::Retired { key_id: KeyId(1) }
    );
    assert_eq!(
        generation_of(store.snapshot(Principal(101)).await.unwrap()),
        Some((1, false))
    );
    let removed = store
        .remove_key_snapshot(AccountId(1), KeyId(1))
        .await
        .unwrap();
    assert_eq!(removed.after, snapshot_state(1, true));

    // Key 2 expired at t(5) but was never revoked.
    store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(2),
            snapshot(Some(KeyId(2)), AccountId(1), 1),
        )
        .await
        .unwrap();
    assert_eq!(
        generation_of(store.snapshot(Principal(102)).await.unwrap()),
        Some((1, false))
    );
}

/// Caller-selected extremes cannot consume the generation domain in one jump.
/// Receipts, pushes and subsequent reads must all describe the allocated value.
pub async fn store_allocated_generations_ignore_input_and_follow_tombstones(store: &impl Backend) {
    let mut pushes = store.subscribe();
    let mut before = tollgate_store::AdminState::Absent;
    for (index, offered) in [u64::MAX, i64::MAX as u64, 0, 1, u64::MAX]
        .into_iter()
        .enumerate()
    {
        let next = index as u64 + 1;
        let receipt = store
            .publish_key_snapshot_next(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), offered),
            )
            .await
            .unwrap();
        assert_eq!(receipt.before, before);
        assert_eq!(receipt.after, snapshot_state(next, false));
        let push = pushes.try_recv().unwrap();
        assert_eq!(push.principal, Principal(101));
        assert_eq!(generation_of(push.resolution), Some((next, false)));
        assert_eq!(
            generation_of(store.snapshot(Principal(101)).await.unwrap()),
            Some((next, false))
        );
        before = receipt.after;
        if next == 2 {
            let removed = store
                .remove_key_snapshot(AccountId(1), KeyId(1))
                .await
                .unwrap();
            assert_eq!(removed.before, before);
            before = removed.after;
            assert_eq!(before, snapshot_state(next, true));
            assert_eq!(
                generation_of(pushes.try_recv().unwrap().resolution),
                Some((next, true))
            );
        }
    }
    assert!(pushes.try_recv().is_err());
}

pub async fn store_allocated_generations_preserve_operator_transitions(store: &impl Backend) {
    use tollgate_store::SnapshotResolution;
    store
        .publish_key_snapshot_next(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), u64::MAX),
        )
        .await
        .unwrap();
    AdminStore::set_capacity_class(store, AccountId(1), CapacityClass::BestEffort)
        .await
        .unwrap();
    AdminStore::set_account_status(store, AccountId(1), AccountStatus::Suspended)
        .await
        .unwrap();
    let SnapshotResolution::Present(held) = store.snapshot(Principal(101)).await.unwrap() else {
        panic!("suspension must retain the snapshot");
    };
    assert_eq!(held.generation, Generation(3));
    assert_eq!(held.status, AccountStatus::Suspended);
    assert_eq!(held.capacity_class, CapacityClass::BestEffort);
    AdminStore::set_account_status(store, AccountId(1), AccountStatus::Closed)
        .await
        .unwrap();
    let SnapshotResolution::Present(closed) = store.snapshot(Principal(101)).await.unwrap() else {
        panic!("closure must retain the snapshot");
    };
    assert_eq!(closed.generation, Generation(4));
    assert_eq!(closed.status, AccountStatus::Closed);
    assert_eq!(
        AdminStore::account_view(store, AccountId(1))
            .await
            .unwrap()
            .unwrap()
            .status,
        AccountStatus::Closed
    );
}

/// Both missing-row creation and replacement must serialize: no duplicate
/// generation and no silently discarded publication, even across a tombstone.
pub async fn concurrent_store_allocated_publications_have_distinct_generations(
    store: &impl Backend,
) {
    for base in [0, 2] {
        let (a, b) = tokio::join!(
            store.publish_key_snapshot_next(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), u64::MAX)
            ),
            store.publish_key_snapshot_next(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), 0)
            ),
        );
        let mut receipts = [a.unwrap(), b.unwrap()];
        receipts.sort_by_key(|r| match r.after {
            tollgate_store::AdminState::Snapshot { generation, .. } => generation.0,
            _ => panic!("publication must have a generation"),
        });
        assert_eq!(receipts[0].after, snapshot_state(base + 1, false));
        assert_eq!(receipts[1].before, receipts[0].after);
        assert_eq!(receipts[1].after, snapshot_state(base + 2, false));
        assert_eq!(
            generation_of(store.snapshot(Principal(101)).await.unwrap()),
            Some((base + 2, false))
        );
        store
            .remove_key_snapshot(AccountId(1), KeyId(1))
            .await
            .unwrap();
    }
}

pub async fn exhausted_store_allocated_generation_changes_nothing(
    store: &impl Backend,
    ceiling: u64,
) {
    store
        .publish_key_snapshot(
            AccountId(1),
            KeyId(1),
            snapshot(Some(KeyId(1)), AccountId(1), ceiling),
        )
        .await
        .unwrap();
    let mut pushes = store.subscribe();
    for revoked in [false, true] {
        assert!(matches!(
            store
                .publish_key_snapshot_next(
                    AccountId(1),
                    KeyId(1),
                    snapshot(Some(KeyId(1)), AccountId(1), 0)
                )
                .await,
            Err(tollgate_store::KeySnapshotError::Storage(_))
                | Err(tollgate_store::KeySnapshotError::Publish(
                    PublishSnapshotError::Storage(_)
                ))
        ));
        assert_eq!(
            generation_of(store.snapshot(Principal(101)).await.unwrap()),
            Some((ceiling, revoked))
        );
        assert!(pushes.try_recv().is_err());
        store
            .remove_key_snapshot(AccountId(1), KeyId(1))
            .await
            .unwrap();
        if !revoked {
            pushes.try_recv().unwrap();
        }
    }
}

pub async fn store_allocated_publication_preserves_binding_retirement_and_ledger_checks(
    store: &impl Backend,
) {
    use tollgate_store::KeySnapshotError;
    for (account, key) in [(2, 1), (1, 404), (1, 3)] {
        assert_eq!(
            store
                .publish_key_snapshot_next(
                    AccountId(account),
                    KeyId(key),
                    snapshot(Some(KeyId(key)), AccountId(account), u64::MAX)
                )
                .await
                .unwrap_err(),
            KeySnapshotError::UnknownCredential
        );
    }
    for stated in [
        snapshot(None, AccountId(1), 0),
        snapshot(Some(KeyId(2)), AccountId(1), 0),
        snapshot(Some(KeyId(1)), AccountId(2), 0),
    ] {
        assert!(matches!(
            store
                .publish_key_snapshot_next(AccountId(1), KeyId(1), stated)
                .await,
            Err(KeySnapshotError::Publish(
                PublishSnapshotError::CredentialMismatch { .. }
            ))
        ));
    }
    AdminStore::set_capacity_class(store, AccountId(1), CapacityClass::BestEffort)
        .await
        .unwrap();
    assert!(matches!(
        store
            .publish_key_snapshot_next(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), 0)
            )
            .await,
        Err(KeySnapshotError::Publish(
            PublishSnapshotError::CapacityClassMismatch { .. }
        ))
    ));
    AdminStore::set_account_status(store, AccountId(1), AccountStatus::Suspended)
        .await
        .unwrap();
    assert!(matches!(
        store
            .publish_key_snapshot_next(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), 0)
            )
            .await,
        Err(KeySnapshotError::Publish(
            PublishSnapshotError::StatusMismatch { .. }
        ))
    ));
    store.revoke_key(KeyId(1), t(1)).await.unwrap();
    assert_eq!(
        store
            .publish_key_snapshot_next(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), 0)
            )
            .await
            .unwrap_err(),
        KeySnapshotError::Retired { key_id: KeyId(1) }
    );
    assert_eq!(
        generation_of(store.snapshot(Principal(101)).await.unwrap()),
        None
    );
}

/// A provisioner's key-snapshot writes read provenance and the account's
/// key-policy hold in the same atomic step as the write (#186). Unheld, a
/// provisioner writes its credentials' policies freely. Once an operator
/// publishes or withdraws any of the account's credential policies, every
/// provisioner publication or live withdrawal on the account is refused,
/// whatever else is wrong with the snapshot, and including on a credential the
/// provisioner issues afterwards: revoking and reissuing does not escape it.
/// Withdrawing a withdrawn policy stays a no-op, and an operator's withdrawal
/// of a policy that never existed holds nothing.
pub async fn provisioned_key_snapshots_honour_provenance_and_operator_holds(store: &impl Backend) {
    use tollgate_store::{KeySnapshotError, ProvisionerIdentity};
    let policy = |account: u128, key: u128| {
        snapshot(Some(KeyId(key)), AccountId(account), 0)
            .reclassified(CapacityClass::BestEffort, Generation(0))
    };
    let key = |key: u128, account: u128| {
        let principal = Principal(key + 100);
        let mut digest = [0x77; 32];
        digest[..16].copy_from_slice(&principal.0.to_be_bytes());
        KeyRecord {
            key_id: KeyId(key),
            account_id: AccountId(account),
            principal,
            digest,
            not_after: None,
        }
    };
    let held = |account: u128| async move {
        AdminStore::account_view(store, AccountId(account))
            .await
            .unwrap()
            .unwrap()
            .key_policy_held
    };
    let limit = NonZeroUsize::new(8).unwrap();

    assert_eq!(
        store
            .publish_provisioned_key_snapshot(
                AccountId(1),
                KeyId(1),
                snapshot(Some(KeyId(1)), AccountId(1), 1),
                &signup_scope()
            )
            .await
            .unwrap_err(),
        KeySnapshotError::NotProvisioned,
        "an operator's account's credential is out of a provisioner's reach"
    );
    assert_eq!(
        store
            .remove_provisioned_key_snapshot(AccountId(1), KeyId(1), &signup_scope())
            .await
            .unwrap_err(),
        KeySnapshotError::NotProvisioned
    );

    for account in [7, 14, 15] {
        AdminStore::create_provisioned_account(
            store,
            AccountId(account),
            ProvisionerIdentity::new("signup-service").unwrap(),
        )
        .await
        .unwrap();
        AdminStore::activate_provisioned(store, AccountId(account), &signup_scope())
            .await
            .unwrap();
    }
    for (id, account) in [(7, 7), (8, 7), (14, 14), (15, 15)] {
        store
            .issue_provisioned_key(key(id, account), limit, t(1), &signup_scope())
            .await
            .unwrap();
    }

    // Unheld, the provisioner publishes and withdraws its policies freely.
    for id in [7, 8] {
        let first = store
            .publish_provisioned_key_snapshot(
                AccountId(7),
                KeyId(id),
                policy(7, id),
                &signup_scope(),
            )
            .await
            .unwrap();
        assert_eq!(first.after, snapshot_state(1, false));
    }
    store
        .remove_provisioned_key_snapshot(AccountId(7), KeyId(8), &signup_scope())
        .await
        .unwrap();
    store
        .publish_provisioned_key_snapshot(AccountId(7), KeyId(8), policy(7, 8), &signup_scope())
        .await
        .unwrap();
    assert!(!held(7).await);

    // One operator publication holds every credential policy of the account.
    store
        .publish_key_snapshot(
            AccountId(7),
            KeyId(7),
            snapshot(Some(KeyId(7)), AccountId(7), 5)
                .reclassified(CapacityClass::BestEffort, Generation(5)),
        )
        .await
        .unwrap();
    assert!(held(7).await);
    for (id, refused) in [
        (7, policy(7, 7)),
        // Decided before the ledger comparisons in both backends: a snapshot
        // that also contradicts the account's class is refused for the hold.
        (7, snapshot(Some(KeyId(7)), AccountId(7), 0)),
        // The provisioner's own earlier policy on another credential.
        (8, policy(7, 8)),
    ] {
        assert_eq!(
            store
                .publish_provisioned_key_snapshot(AccountId(7), KeyId(id), refused, &signup_scope())
                .await
                .unwrap_err(),
            KeySnapshotError::OperatorHold,
            "key {id}"
        );
    }
    assert_eq!(
        store
            .remove_provisioned_key_snapshot(AccountId(7), KeyId(8), &signup_scope())
            .await
            .unwrap_err(),
        KeySnapshotError::OperatorHold,
        "a live policy of a held account is the operator's to withdraw"
    );
    assert_eq!(
        generation_of(store.snapshot(Principal(107)).await.unwrap()),
        Some((5, false))
    );

    // Revoking the held credential and issuing another does not escape the
    // hold: the new credential's policy is the operator's too.
    store
        .revoke_provisioned_key(AccountId(7), KeyId(7), t(2), &signup_scope())
        .await
        .expect("revocation is never held");
    store
        .issue_provisioned_key(key(9, 7), limit, t(2), &signup_scope())
        .await
        .expect("issuance is never held");
    assert_eq!(
        store
            .publish_provisioned_key_snapshot(AccountId(7), KeyId(9), policy(7, 9), &signup_scope())
            .await
            .unwrap_err(),
        KeySnapshotError::OperatorHold
    );

    // Republication of the account's facts leaves the hold in place.
    AdminStore::set_capacity_class(store, AccountId(7), CapacityClass::Assured)
        .await
        .unwrap();
    assert!(held(7).await);

    // Withdrawing a withdrawn policy is a no-op whoever asks.
    store
        .remove_key_snapshot(AccountId(7), KeyId(8))
        .await
        .unwrap();
    let repeated = store
        .remove_provisioned_key_snapshot(AccountId(7), KeyId(8), &signup_scope())
        .await
        .unwrap();
    assert_eq!(repeated.before, repeated.after);

    // An operator's withdrawal of a live policy holds the account too.
    store
        .publish_provisioned_key_snapshot(AccountId(14), KeyId(14), policy(14, 14), &signup_scope())
        .await
        .unwrap();
    store
        .remove_key_snapshot(AccountId(14), KeyId(14))
        .await
        .unwrap();
    assert!(held(14).await);
    assert_eq!(
        store
            .publish_provisioned_key_snapshot(
                AccountId(14),
                KeyId(14),
                policy(14, 14),
                &signup_scope()
            )
            .await
            .unwrap_err(),
        KeySnapshotError::OperatorHold
    );

    // One of a policy that never existed records nothing.
    store
        .remove_key_snapshot(AccountId(15), KeyId(15))
        .await
        .unwrap();
    assert!(!held(15).await);
    store
        .publish_provisioned_key_snapshot(AccountId(15), KeyId(15), policy(15, 15), &signup_scope())
        .await
        .expect("nothing was held");

    // An operator's withdrawal through the principal route holds the account
    // as the key route does.
    AdminStore::remove_snapshot(store, Principal(115))
        .await
        .unwrap();
    assert!(held(15).await);
}

/// The scope the provisioned scenarios act with: `signup-service`'s own
/// accounts, no unattributed ones.
fn signup_scope() -> tollgate_store::ProvisionerScope {
    tollgate_store::ProvisionerScope::new(
        tollgate_store::ProvisionerIdentity::new("signup-service").unwrap(),
        false,
    )
}

/// A provisioned, active account `n` of `signup-service` with credential `n`,
/// whose principal is `100 + n`, and no policy.
async fn provisioned_credential(store: &impl Backend, n: u128) -> (AccountId, KeyId, Principal) {
    let (account, key_id, principal) = (AccountId(n), KeyId(n), Principal(100 + n));
    provisioned_account(store, account).await;
    issue_signup_key(store, account, key_id, principal)
        .await
        .unwrap();
    (account, key_id, principal)
}

async fn provisioned_account(store: &impl Backend, account: AccountId) {
    AdminStore::create_provisioned_account(
        store,
        account,
        tollgate_store::ProvisionerIdentity::new("signup-service").unwrap(),
    )
    .await
    .unwrap();
    AdminStore::activate_provisioned(store, account, &signup_scope())
        .await
        .unwrap();
}

async fn issue_signup_key(
    store: &impl Backend,
    account: AccountId,
    key_id: KeyId,
    principal: Principal,
) -> Result<tollgate_store::AdminReceipt<()>, tollgate_store::KeyError> {
    let mut digest = [0x16; 32];
    digest[..16].copy_from_slice(&principal.0.to_be_bytes());
    store
        .issue_provisioned_key(
            KeyRecord {
                key_id,
                account_id: account,
                principal,
                digest,
                not_after: None,
            },
            NonZeroUsize::new(8).unwrap(),
            t(1),
            &signup_scope(),
        )
        .await
}

/// A provisioned account's policy as `signup-service` publishes it, or an
/// operator through the principal route when `key_id` is `None`.
fn provisioned_policy(key_id: Option<KeyId>, account: AccountId) -> PublishableSnapshot {
    snapshot(key_id, account, 1).reclassified(CapacityClass::BestEffort, Generation(1))
}

async fn policy_held(store: &impl Backend, account: AccountId) -> bool {
    AdminStore::account_view(store, account)
        .await
        .unwrap()
        .unwrap()
        .key_policy_held
}

/// An operator withdrawing an already withdrawn policy holds the account,
/// through either route (#186), which is how a withdrawal made before the hold
/// existed is re-issued.
pub async fn an_operator_withdrawing_again_holds_the_account(store: &impl Backend) {
    use tollgate_store::KeySnapshotError;
    for (n, by_principal) in [(16, false), (17, true)] {
        let (account, key_id, principal) = provisioned_credential(store, n).await;
        store
            .publish_provisioned_key_snapshot(
                account,
                key_id,
                provisioned_policy(Some(key_id), account),
                &signup_scope(),
            )
            .await
            .unwrap();
        store
            .remove_provisioned_key_snapshot(account, key_id, &signup_scope())
            .await
            .unwrap();
        assert!(!policy_held(store, account).await);

        if by_principal {
            AdminStore::remove_snapshot(store, principal).await.unwrap();
        } else {
            store.remove_key_snapshot(account, key_id).await.unwrap();
        }
        assert!(policy_held(store, account).await, "{account}");
        assert_eq!(
            store
                .publish_provisioned_key_snapshot(
                    account,
                    key_id,
                    provisioned_policy(Some(key_id), account),
                    &signup_scope(),
                )
                .await
                .unwrap_err(),
            KeySnapshotError::OperatorHold
        );
    }
}

/// An operator's principal-route policy holds the account of the credential
/// behind the principal, which is what a provisioner's publication is checked
/// against, not the account the snapshot names (#186).
pub async fn a_principal_route_policy_holds_its_credentials_account(store: &impl Backend) {
    use tollgate_store::KeySnapshotError;
    let (account, key_id, principal) = provisioned_credential(store, 18).await;
    let named = AccountId(19);
    provisioned_account(store, named).await;

    AdminStore::publish_snapshot(store, principal, provisioned_policy(None, named))
        .await
        .unwrap();
    assert!(policy_held(store, account).await);
    assert!(
        !policy_held(store, named).await,
        "the named account has no credential of the principal"
    );
    assert_eq!(
        store
            .publish_provisioned_key_snapshot(
                account,
                key_id,
                provisioned_policy(Some(key_id), account),
                &signup_scope(),
            )
            .await
            .unwrap_err(),
        KeySnapshotError::OperatorHold
    );
}

/// A principal's policy written before its credential exists is an
/// operator's, so issuing the credential holds its account (#186). A
/// credential for a principal with no policy holds nothing.
pub async fn issuing_a_credential_for_an_operators_policy_holds_its_account(store: &impl Backend) {
    use tollgate_store::KeySnapshotError;
    let named = AccountId(20);
    provisioned_account(store, named).await;
    let (account, key_id, principal) = (AccountId(21), KeyId(21), Principal(121));
    provisioned_account(store, account).await;
    AdminStore::publish_snapshot(store, principal, provisioned_policy(None, named))
        .await
        .unwrap();
    assert!(!policy_held(store, named).await, "no credential, no hold");

    issue_signup_key(store, account, KeyId(22), Principal(122))
        .await
        .unwrap();
    assert!(!policy_held(store, account).await);
    issue_signup_key(store, account, key_id, principal)
        .await
        .unwrap();
    assert!(policy_held(store, account).await);
    assert_eq!(
        store
            .publish_provisioned_key_snapshot(
                account,
                key_id,
                provisioned_policy(Some(key_id), account),
                &signup_scope(),
            )
            .await
            .unwrap_err(),
        KeySnapshotError::OperatorHold
    );
}

/// Every provisioner store operation checks the caller's scope inside its own
/// serialization point (#187): another identity's account is refused
/// `NotOwned`, even for an identity that owns unattributed accounts, and an
/// operator's account `NotProvisioned`; nothing moves. The creating identity's
/// issuance and revocation succeed, and a key of another account is unknown.
pub async fn provisioner_operations_refuse_accounts_outside_their_scope(store: &impl Backend) {
    use tollgate_store::{
        AdminAuthority, BudgetError, KeyError, KeySnapshotError, ProvisionerIdentity,
        ProvisionerScope, SetStatusError,
    };
    let schedule = tollgate_core::BudgetSchedule::monthly(CostUnits(10));
    AdminStore::create_provisioned_account(
        store,
        AccountId(9),
        ProvisionerIdentity::new("signup-service").unwrap(),
    )
    .await
    .unwrap();
    let record = |key: u128, account: u128| {
        let principal = Principal(key + 100);
        let mut digest = [0x99; 32];
        digest[..16].copy_from_slice(&principal.0.to_be_bytes());
        KeyRecord {
            key_id: KeyId(key),
            account_id: AccountId(account),
            principal,
            digest,
            not_after: None,
        }
    };
    let limit = NonZeroUsize::new(8).unwrap();
    store
        .issue_provisioned_key(record(9, 9), limit, t(1), &signup_scope())
        .await
        .expect("the creating identity issues on its own account");
    let before = AdminStore::account_view(store, AccountId(9))
        .await
        .unwrap()
        .unwrap();

    let other = ProvisionerIdentity::new("other-service").unwrap();
    for scope in [
        ProvisionerScope::new(other.clone(), false),
        ProvisionerScope::new(other, true),
    ] {
        assert_eq!(
            AdminStore::activate_provisioned(store, AccountId(9), &scope)
                .await
                .unwrap_err(),
            SetStatusError::NotOwned
        );
        assert_eq!(
            AdminStore::set_provisioned_capacity_class(
                store,
                AccountId(9),
                CapacityClass::BestEffort,
                &scope
            )
            .await
            .unwrap_err(),
            SetStatusError::NotOwned
        );
        assert_eq!(
            AdminStore::set_provisioned_budget_schedule(
                store,
                AccountId(9),
                Some(schedule),
                &scope
            )
            .await
            .unwrap_err(),
            BudgetError::NotOwned
        );
        assert_eq!(
            store
                .publish_provisioned_key_snapshot(
                    AccountId(9),
                    KeyId(9),
                    snapshot(Some(KeyId(9)), AccountId(9), 1)
                        .restamped(AccountStatus::Suspended, Generation(1))
                        .reclassified(CapacityClass::BestEffort, Generation(1)),
                    &scope,
                )
                .await
                .unwrap_err(),
            KeySnapshotError::NotOwned
        );
        assert_eq!(
            store
                .remove_provisioned_key_snapshot(AccountId(9), KeyId(9), &scope)
                .await
                .unwrap_err(),
            KeySnapshotError::NotOwned
        );
        assert_eq!(
            store
                .issue_provisioned_key(record(10, 9), limit, t(1), &scope)
                .await
                .unwrap_err(),
            KeyError::NotOwned
        );
        assert_eq!(
            store
                .revoke_provisioned_key(AccountId(9), KeyId(9), t(1), &scope)
                .await
                .unwrap_err(),
            KeyError::NotOwned
        );
    }
    assert_eq!(
        AdminStore::account_view(store, AccountId(9))
            .await
            .unwrap()
            .unwrap(),
        before,
        "no refusal moved the account"
    );
    assert_eq!(before.status_set_by, AdminAuthority::Provisioner);

    // An operator's account, and a key of another account.
    assert_eq!(
        store
            .issue_provisioned_key(record(11, 1), limit, t(1), &signup_scope())
            .await
            .unwrap_err(),
        KeyError::NotProvisioned
    );
    assert_eq!(
        store
            .revoke_provisioned_key(AccountId(1), KeyId(1), t(1), &signup_scope())
            .await
            .unwrap_err(),
        KeyError::NotProvisioned
    );
    assert_eq!(
        store
            .revoke_provisioned_key(AccountId(9), KeyId(1), t(1), &signup_scope())
            .await
            .unwrap_err(),
        KeyError::UnknownKey,
        "another account's key discloses nothing"
    );
    let revoked = store
        .revoke_provisioned_key(AccountId(9), KeyId(9), t(1), &signup_scope())
        .await
        .unwrap();
    assert_eq!(revoked.outcome, tollgate_store::Revocation::Retired);
}

/// At the generation ceiling, an operator-held credential refuses a
/// provisioner's publication for the hold in both backends, not for the
/// generation it could not allocate (#186): each decides the hold before it
/// allocates. Nothing changes. Exhaustion itself is
/// `exhausted_store_allocated_generation_changes_nothing`'s.
pub async fn a_held_snapshot_at_the_generation_ceiling_refuses_for_the_hold(
    store: &impl Backend,
    ceiling: u64,
) {
    use tollgate_store::{KeySnapshotError, ProvisionerIdentity};
    AdminStore::create_provisioned_account(
        store,
        AccountId(12),
        ProvisionerIdentity::new("signup-service").unwrap(),
    )
    .await
    .unwrap();
    AdminStore::activate_provisioned(store, AccountId(12), &signup_scope())
        .await
        .unwrap();
    let principal = Principal(112);
    let mut digest = [0x12; 32];
    digest[..16].copy_from_slice(&principal.0.to_be_bytes());
    store
        .insert_key(KeyRecord {
            key_id: KeyId(12),
            account_id: AccountId(12),
            principal,
            digest,
            not_after: None,
        })
        .await
        .unwrap();
    let at = |generation: u64| {
        snapshot(Some(KeyId(12)), AccountId(12), generation)
            .reclassified(CapacityClass::BestEffort, Generation(generation))
    };
    store
        .publish_key_snapshot(AccountId(12), KeyId(12), at(ceiling))
        .await
        .unwrap();
    let mut pushes = store.subscribe();
    assert_eq!(
        store
            .publish_provisioned_key_snapshot(AccountId(12), KeyId(12), at(0), &signup_scope())
            .await
            .unwrap_err(),
        KeySnapshotError::OperatorHold
    );
    assert_eq!(
        generation_of(store.snapshot(principal).await.unwrap()),
        Some((ceiling, false))
    );
    assert!(pushes.try_recv().is_err());
}
