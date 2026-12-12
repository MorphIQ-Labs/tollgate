//! Operator holds and provisioner ownership over *sequences* of writes
//! (#186, #187, #205, INVARIANTS.md 41).
//!
//! Both backends are walked against the one model here, so each is held to the
//! rule and the two to each other. After every write the outcome must be the
//! model's, and every account, the ones the write did not name included, must
//! read as the model says.

use std::{num::NonZeroUsize, sync::Arc};

use jiff::Timestamp;
use proptest::prelude::*;
use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, BudgetSchedule, CapacityClass, CostTable, CostUnits,
    Generation, KeyId, PermissionBits, Principal, PublishableSnapshot, ResolvedLimits,
};
use tollgate_store::{
    AccountConfig, AdminAuthority, AdminStore, BudgetError, KeyDirectory, KeyError, KeyRecord,
    KeySnapshotError, ProvisionerIdentity, ProvisionerScope, PublishSnapshotError, SetLimitsError,
    SetStatusError, SnapshotResolution, SnapshotSource,
};

pub trait Backend: KeyDirectory + AdminStore + SnapshotSource {}
impl<T: KeyDirectory + AdminStore + SnapshotSource> Backend for T {}

/// The two provisioners: name, whether it owns unattributed accounts, and
/// whether it is granted `Assured`. The second owns unattributed accounts,
/// which must give it no reach over an account with a recorded creator, and
/// is granted `BestEffort` alone.
const PROVISIONERS: [(&str, bool, bool); 2] = [
    ("signup-service", false, true),
    ("billing-service", true, false),
];
/// One account per provisioner, and one an operator created.
const ACCOUNTS: usize = 3;
/// Two credentials each: the policy hold is the account's, not a credential's.
const KEYS: usize = 2;

#[derive(Debug, Clone, Copy)]
pub enum Actor {
    Operator,
    Provisioner(usize),
}

#[derive(Debug, Clone, Copy)]
pub enum Write {
    Activate,
    /// Operator only; a provisioner has no suspension and activates instead.
    Suspend,
    Class(bool),
    Limits(u16),
    Budget(Option<u8>),
    Publish(usize),
    Withdraw(usize),
    /// Operator only; a provisioner has no principal route.
    WithdrawPrincipal(usize),
    /// Publish the credential's principal through the principal route, its
    /// snapshot naming account `under`. Operator only, as above.
    PublishPrincipal {
        key: usize,
        under: usize,
    },
    /// Revoke the credential and issue a new one in its place, which has no
    /// policy. Never held; the account's hold covers the new credential too.
    Rotate(usize),
}

/// Walks weighted towards provisioners writing their own accounts, with the
/// occasional operator: an operator write holds, so a walk led by operators
/// would spend its length refused and rarely reach an unheld policy that has
/// been published and withdrawn. One write in five by a provisioner strays to
/// any account, its scope's edge.
pub fn walk_strategy() -> impl Strategy<Value = Vec<(Actor, usize, Write)>> {
    let actor = prop_oneof![
        1 => Just(Actor::Operator),
        4 => (0..PROVISIONERS.len()).prop_map(Actor::Provisioner),
    ];
    let write = prop_oneof![
        1 => Just(Write::Activate),
        1 => Just(Write::Suspend),
        1 => any::<bool>().prop_map(Write::Class),
        2 => (1_000_u16..1_003).prop_map(Write::Limits),
        1 => proptest::option::of(1_u8..3).prop_map(Write::Budget),
        3 => (0..KEYS).prop_map(Write::Publish),
        3 => (0..KEYS).prop_map(Write::Withdraw),
        1 => (0..KEYS).prop_map(Write::WithdrawPrincipal),
        1 => (0..KEYS, 0..ACCOUNTS).prop_map(|(key, under)| Write::PublishPrincipal { key, under }),
        1 => (0..KEYS).prop_map(Write::Rotate),
    ];
    let step = (actor, 0..ACCOUNTS, proptest::bool::weighted(0.2), write).prop_map(
        |(actor, any_account, strays, write)| {
            let account = match actor {
                Actor::Provisioner(own) if !strays => own,
                _ => any_account,
            };
            (actor, account, write)
        },
    );
    proptest::collection::vec(step, 1..48)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    Absent,
    Live,
    Withdrawn,
}

#[derive(Debug, Clone, Copy)]
struct Account {
    /// `None` for the operator's account.
    creator: Option<usize>,
    status: AccountStatus,
    status_by_operator: bool,
    class: CapacityClass,
    class_held: bool,
    rate: Option<u16>,
    limits_held: bool,
    schedule: Option<BudgetSchedule>,
    budget_held: bool,
    policy_held: bool,
    policies: [Policy; KEYS],
    /// How many times each credential has been rotated: its current one.
    versions: [usize; KEYS],
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    NotProvisioned,
    NotOwned,
    Held,
    /// A principal-route snapshot naming another account than its credential's.
    Binding,
    /// A capacity class the provisioner is not granted.
    NotGranted,
}

macro_rules! refusals {
    ($($error:ident),*) => {$(
        impl From<$error> for Refusal {
            fn from(error: $error) -> Self {
                match error {
                    $error::NotProvisioned => Self::NotProvisioned,
                    $error::NotOwned => Self::NotOwned,
                    $error::OperatorHold => Self::Held,
                    other => panic!("the walk makes no such refusal: {other}"),
                }
            }
        }
    )*};
}
refusals!(BudgetError, KeySnapshotError, SetLimitsError);

impl From<SetStatusError> for Refusal {
    fn from(error: SetStatusError) -> Self {
        match error {
            SetStatusError::NotProvisioned => Self::NotProvisioned,
            SetStatusError::NotOwned => Self::NotOwned,
            SetStatusError::OperatorHold => Self::Held,
            SetStatusError::ClassNotGranted => Self::NotGranted,
            other => panic!("the walk makes no such refusal: {other}"),
        }
    }
}

impl From<KeyError> for Refusal {
    fn from(error: KeyError) -> Self {
        match error {
            KeyError::NotProvisioned => Self::NotProvisioned,
            KeyError::NotOwned => Self::NotOwned,
            other => panic!("the walk makes no such refusal: {other}"),
        }
    }
}

impl From<PublishSnapshotError> for Refusal {
    fn from(error: PublishSnapshotError) -> Self {
        match error {
            PublishSnapshotError::CredentialMismatch { .. } => Self::Binding,
            other => panic!("the walk makes no such refusal: {other}"),
        }
    }
}

/// What the rule says `write` does to `account`, the one at `index`.
fn expected(
    account: &mut Account,
    index: usize,
    actor: Actor,
    write: Write,
) -> Result<(), Refusal> {
    let by_operator = matches!(actor, Actor::Operator);
    // The grant is the identity's, refused before the account is read.
    if let (Actor::Provisioner(who), Write::Class(true)) = (actor, write)
        && !PROVISIONERS[who].2
    {
        return Err(Refusal::NotGranted);
    }
    if let Actor::Provisioner(who) = actor {
        match account.creator {
            None => return Err(Refusal::NotProvisioned),
            Some(creator) if creator != who => return Err(Refusal::NotOwned),
            Some(_) => {}
        }
    }
    let refuse_if = |held: bool| {
        if !by_operator && held {
            Err(Refusal::Held)
        } else {
            Ok(())
        }
    };
    match write {
        Write::Activate | Write::Suspend => {
            let status = if by_operator && matches!(write, Write::Suspend) {
                AccountStatus::Suspended
            } else {
                AccountStatus::Active
            };
            refuse_if(account.status_by_operator && account.status != status)?;
            if by_operator || account.status != status {
                account.status_by_operator = by_operator;
            }
            account.status = status;
        }
        Write::Class(assured) => {
            let class = class(assured);
            refuse_if(account.class_held && account.class != class)?;
            account.class = class;
            account.class_held |= by_operator;
        }
        Write::Limits(rate) => {
            // Account limits are stamped into every live snapshot, so an
            // operator's policy holds them as well as an operator's limits.
            refuse_if((account.limits_held || account.policy_held) && account.rate != Some(rate))?;
            account.rate = Some(rate);
            account.limits_held |= by_operator;
        }
        Write::Budget(allowance) => {
            let schedule = schedule(allowance);
            refuse_if(account.budget_held && account.schedule != schedule)?;
            account.schedule = schedule;
            account.budget_held |= by_operator;
        }
        Write::Publish(key) => {
            refuse_if(account.policy_held)?;
            account.policies[key] = Policy::Live;
            account.rate.get_or_insert(1_000);
            account.policy_held |= by_operator;
        }
        // A policy's account is its credential's, whichever route names it.
        Write::PublishPrincipal { key, under } => {
            if under != index {
                return Err(Refusal::Binding);
            }
            account.policies[key] = Policy::Live;
            account.rate.get_or_insert(1_000);
            account.policy_held = true;
        }
        Write::Rotate(key) => {
            account.versions[key] += 1;
            account.policies[key] = Policy::Absent;
        }
        Write::Withdraw(key) | Write::WithdrawPrincipal(key) => {
            let live = account.policies[key] == Policy::Live;
            refuse_if(account.policy_held && live)?;
            // Either route holds any policy that exists, a withdrawn one again
            // included.
            account.policy_held |= by_operator && account.policies[key] != Policy::Absent;
            if live {
                account.policies[key] = Policy::Withdrawn;
            }
        }
    }
    Ok(())
}

fn class(assured: bool) -> CapacityClass {
    if assured {
        CapacityClass::Assured
    } else {
        CapacityClass::BestEffort
    }
}

fn limits(rate: u16) -> ResolvedLimits {
    ResolvedLimits::new(64).with_weighted_rate(rate.into(), 1_000)
}

fn schedule(allowance: Option<u8>) -> Option<BudgetSchedule> {
    allowance.map(|units| BudgetSchedule::monthly(CostUnits(units.into())))
}

fn account_id(account: usize) -> AccountId {
    AccountId(500 + account as u128)
}

/// The credential in slot `key` of `account`, after `version` rotations.
fn key_id(account: usize, key: usize, version: usize) -> KeyId {
    KeyId(500 + ((account * KEYS + key) * 64 + version) as u128)
}

fn principal(account: usize, key: usize, version: usize) -> Principal {
    Principal(key_id(account, key, version).0)
}

fn record(account: usize, key: usize, version: usize) -> KeyRecord {
    let principal = principal(account, key, version);
    let mut digest = [0x5a; 32];
    digest[..16].copy_from_slice(&principal.0.to_be_bytes());
    KeyRecord {
        key_id: key_id(account, key, version),
        account_id: account_id(account),
        principal,
        digest,
        not_after: None,
    }
}

/// When credentials are issued and revoked.
fn at() -> Timestamp {
    Timestamp::from_second(1).unwrap()
}

fn provisioner(name: &str) -> ProvisionerIdentity {
    ProvisionerIdentity::new(name).unwrap()
}

/// The policy the account's ledger currently admits, bound to `key` if given.
fn policy(account: AccountId, key: Option<KeyId>, model: &Account) -> PublishableSnapshot {
    let mut snapshot = AccountSnapshot::builder(
        account,
        Generation(0),
        model.status,
        Timestamp::from_second(10_000).unwrap(),
        PermissionBits::ALL,
        limits(model.rate.unwrap_or(1_000)),
        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .build();
    snapshot.key_id = key;
    PublishableSnapshot::try_new(Arc::new(snapshot))
        .unwrap()
        .reclassified(model.class, Generation(0))
}

async fn setup(store: &impl Backend) -> Vec<Account> {
    let mut accounts = Vec::new();
    for index in 0..ACCOUNTS {
        let account = account_id(index);
        let creator = (index < PROVISIONERS.len()).then_some(index);
        match creator {
            Some(who) => {
                AdminStore::create_provisioned_account(
                    store,
                    account,
                    provisioner(PROVISIONERS[who].0),
                )
                .await
                .unwrap();
            }
            None => {
                AdminStore::create_account(
                    store,
                    AccountConfig {
                        account_id: account,
                        initial_balance: CostUnits(0),
                        status: AccountStatus::Suspended,
                        capacity_class: CapacityClass::BestEffort,
                    },
                )
                .await
                .unwrap();
            }
        }
        for key in 0..KEYS {
            store
                .insert_key_within_audited(
                    record(index, key, 0),
                    NonZeroUsize::new(KEYS).unwrap(),
                    at(),
                )
                .await
                .unwrap();
        }
        accounts.push(Account {
            creator,
            status: AccountStatus::Suspended,
            status_by_operator: creator.is_none(),
            class: CapacityClass::BestEffort,
            class_held: false,
            rate: None,
            limits_held: false,
            schedule: None,
            budget_held: false,
            policy_held: false,
            policies: [Policy::Absent; KEYS],
            versions: [0; KEYS],
        });
    }
    accounts
}

async fn apply(
    store: &impl Backend,
    index: usize,
    model: &Account,
    actor: Actor,
    write: Write,
) -> Result<(), Refusal> {
    let account = account_id(index);
    let scope = match actor {
        Actor::Operator => None,
        Actor::Provisioner(who) => {
            let (name, owns_unattributed, assured) = PROVISIONERS[who];
            let classes = if assured {
                vec![CapacityClass::BestEffort, CapacityClass::Assured]
            } else {
                vec![CapacityClass::BestEffort]
            };
            Some(
                ProvisionerScope::new(provisioner(name), owns_unattributed)
                    .granting_capacity_classes(classes),
            )
        }
    };
    match (write, scope) {
        (Write::Activate, None) => {
            AdminStore::set_account_status(store, account, AccountStatus::Active).await?;
        }
        (Write::Suspend, None) => {
            AdminStore::set_account_status(store, account, AccountStatus::Suspended).await?;
        }
        (Write::Activate | Write::Suspend, Some(scope)) => {
            AdminStore::activate_provisioned(store, account, &scope).await?;
        }
        (Write::Class(assured), None) => {
            AdminStore::set_capacity_class(store, account, class(assured)).await?;
        }
        (Write::Class(assured), Some(scope)) => {
            AdminStore::set_provisioned_capacity_class(store, account, class(assured), &scope)
                .await?;
        }
        (Write::Limits(rate), None) => {
            AdminStore::set_account_limits(store, account, limits(rate).account_limits()).await?;
        }
        (Write::Limits(rate), Some(scope)) => {
            AdminStore::set_provisioned_account_limits(
                store,
                account,
                limits(rate).account_limits(),
                &scope,
            )
            .await?;
        }
        (Write::Budget(allowance), None) => {
            AdminStore::set_budget_schedule(
                store,
                account,
                schedule(allowance),
                jiff::Timestamp::UNIX_EPOCH,
            )
            .await?;
        }
        (Write::Budget(allowance), Some(scope)) => {
            let schedule = schedule(allowance);
            AdminStore::set_provisioned_budget_schedule(
                store,
                account,
                schedule,
                jiff::Timestamp::UNIX_EPOCH,
                &scope,
            )
            .await?;
        }
        (Write::Publish(key), None) => {
            let key = key_id(index, key, model.versions[key]);
            store
                .publish_key_snapshot_next(account, key, policy(account, Some(key), model))
                .await?;
        }
        (Write::Publish(key) | Write::PublishPrincipal { key, .. }, Some(scope)) => {
            let key = key_id(index, key, model.versions[key]);
            store
                .publish_provisioned_key_snapshot(
                    account,
                    key,
                    policy(account, Some(key), model),
                    &scope,
                )
                .await?;
        }
        (Write::PublishPrincipal { key, under }, None) => {
            // The principal route states its generation: one above the stored.
            let principal = principal(index, key, model.versions[key]);
            let stored = match store.snapshot(principal).await.unwrap() {
                SnapshotResolution::Present(snapshot) => snapshot.generation.0,
                SnapshotResolution::Revoked { generation } => generation.0,
                SnapshotResolution::Unknown => 0,
                SnapshotResolution::Unreadable { .. } => panic!("a written policy must read"),
            };
            let snapshot = policy(account_id(under), None, model)
                .reclassified(model.class, Generation(stored + 1));
            AdminStore::publish_snapshot(store, principal, snapshot).await?;
        }
        (Write::Withdraw(key), None) => {
            store
                .remove_key_snapshot(account, key_id(index, key, model.versions[key]))
                .await?;
        }
        (Write::Withdraw(key) | Write::WithdrawPrincipal(key), Some(scope)) => {
            store
                .remove_provisioned_key_snapshot(
                    account,
                    key_id(index, key, model.versions[key]),
                    &scope,
                )
                .await?;
        }
        (Write::WithdrawPrincipal(key), None) => {
            AdminStore::remove_snapshot(store, principal(index, key, model.versions[key]))
                .await
                .unwrap();
        }
        (Write::Rotate(key), scope) => {
            let (old, new) = (model.versions[key], model.versions[key] + 1);
            let max = NonZeroUsize::new(KEYS).unwrap();
            match scope {
                None => {
                    store
                        .revoke_key_audited(key_id(index, key, old), at())
                        .await?;
                    store
                        .insert_key_within_audited(record(index, key, new), max, at())
                        .await?;
                }
                Some(scope) => {
                    store
                        .revoke_provisioned_key(account, key_id(index, key, old), at(), &scope)
                        .await?;
                    store
                        .issue_provisioned_key(record(index, key, new), max, at(), &scope)
                        .await?;
                }
            }
        }
    }
    Ok(())
}

async fn assert_reads(store: &impl Backend, accounts: &[Account], step: &str) {
    for (index, model) in accounts.iter().enumerate() {
        let view = AdminStore::account_view(store, account_id(index))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                view.status,
                view.status_set_by == AdminAuthority::Operator,
                view.capacity_class,
                view.capacity_class_held,
                view.limits_held,
                view.schedule,
                view.budget_held,
                view.key_policy_held,
            ),
            (
                model.status,
                model.status_by_operator,
                model.class,
                model.class_held,
                model.limits_held,
                model.schedule,
                model.budget_held,
                model.policy_held,
            ),
            "account {index} after {step}"
        );
        for (key, expected) in model.policies.into_iter().enumerate() {
            let current = principal(index, key, model.versions[key]);
            let policy = match store.snapshot(current).await.unwrap() {
                SnapshotResolution::Present(snapshot) => {
                    assert_eq!(
                        snapshot.limits.account_limits(),
                        limits(model.rate.expect("a live policy initialized limits"))
                            .account_limits(),
                        "account {index} credential {key} after {step}"
                    );
                    Policy::Live
                }
                SnapshotResolution::Revoked { .. } => Policy::Withdrawn,
                SnapshotResolution::Unknown => Policy::Absent,
                SnapshotResolution::Unreadable { .. } => panic!("a written policy must read"),
            };
            assert_eq!(
                policy, expected,
                "account {index} credential {key} after {step}"
            );
        }
    }
}

/// Run `walk` on an empty store against the model.
pub async fn walk(store: &impl Backend, walk: &[(Actor, usize, Write)]) {
    let mut accounts = setup(store).await;
    assert_reads(store, &accounts, "creation").await;
    for (number, &(actor, index, write)) in walk.iter().enumerate() {
        // A provisioner's principal-route write is its key-route one.
        let write = match (actor, write) {
            (Actor::Provisioner(_), Write::WithdrawPrincipal(key)) => Write::Withdraw(key),
            (Actor::Provisioner(_), Write::PublishPrincipal { key, .. }) => Write::Publish(key),
            (_, write) => write,
        };
        let before = accounts[index];
        let mut after = before;
        let expected = expected(&mut after, index, actor, write);
        let step = format!("write {number}: {actor:?} {write:?} on account {index}");
        assert_eq!(
            apply(store, index, &before, actor, write).await,
            expected,
            "{step}"
        );
        if expected.is_ok() {
            accounts[index] = after;
        }
        assert_reads(store, &accounts, &step).await;
    }
}
