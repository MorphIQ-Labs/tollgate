//! Operator holds and provisioner ownership over *sequences* of writes
//! (#186, #187, INVARIANTS.md 41).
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
    AccountConfig, AdminAuthority, AdminStore, BudgetError, KeyDirectory, KeyRecord,
    KeySnapshotError, ProvisionerIdentity, ProvisionerScope, SetStatusError, SnapshotResolution,
    SnapshotSource,
};

pub trait Backend: KeyDirectory + AdminStore + SnapshotSource {}
impl<T: KeyDirectory + AdminStore + SnapshotSource> Backend for T {}

/// The two provisioners. The second owns unattributed accounts, which must
/// give it no reach over an account with a recorded creator.
const PROVISIONERS: [(&str, bool); 2] = [("signup-service", false), ("billing-service", true)];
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
    Budget(Option<u8>),
    Publish(usize),
    Withdraw(usize),
    /// Operator only; a provisioner has no principal route.
    WithdrawPrincipal(usize),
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
        1 => proptest::option::of(1_u8..3).prop_map(Write::Budget),
        3 => (0..KEYS).prop_map(Write::Publish),
        3 => (0..KEYS).prop_map(Write::Withdraw),
        1 => (0..KEYS).prop_map(Write::WithdrawPrincipal),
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
    schedule: Option<BudgetSchedule>,
    budget_held: bool,
    policy_held: bool,
    policies: [Policy; KEYS],
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    NotProvisioned,
    NotOwned,
    Held,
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
refusals!(SetStatusError, BudgetError, KeySnapshotError);

/// What the rule says `write` does to `account`.
fn expected(account: &mut Account, actor: Actor, write: Write) -> Result<(), Refusal> {
    let by_operator = matches!(actor, Actor::Operator);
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
        Write::Budget(allowance) => {
            let schedule = schedule(allowance);
            refuse_if(account.budget_held && account.schedule != schedule)?;
            account.schedule = schedule;
            account.budget_held |= by_operator;
        }
        Write::Publish(key) => {
            refuse_if(account.policy_held)?;
            account.policies[key] = Policy::Live;
            account.policy_held |= by_operator;
        }
        Write::Withdraw(key) | Write::WithdrawPrincipal(key) => {
            let live = account.policies[key] == Policy::Live;
            refuse_if(account.policy_held && live)?;
            // The principal route holds only what it found live; the key route
            // holds any policy that exists.
            let holds = if matches!(write, Write::WithdrawPrincipal(_)) {
                live
            } else {
                account.policies[key] != Policy::Absent
            };
            account.policy_held |= by_operator && holds;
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

fn schedule(allowance: Option<u8>) -> Option<BudgetSchedule> {
    allowance.map(|units| BudgetSchedule::monthly(CostUnits(units.into())))
}

fn account_id(account: usize) -> AccountId {
    AccountId(500 + account as u128)
}

fn key_id(account: usize, key: usize) -> KeyId {
    KeyId(500 + (account * KEYS + key) as u128)
}

fn principal(account: usize, key: usize) -> Principal {
    Principal(key_id(account, key).0)
}

fn provisioner(name: &str) -> ProvisionerIdentity {
    ProvisionerIdentity::new(name).unwrap()
}

/// The policy the account's ledger currently admits.
fn policy(account: AccountId, key: KeyId, model: &Account) -> PublishableSnapshot {
    let mut snapshot = AccountSnapshot::builder(
        account,
        Generation(0),
        model.status,
        Timestamp::from_second(10_000).unwrap(),
        PermissionBits::ALL,
        ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .build();
    snapshot.key_id = Some(key);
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
            let mut digest = [0x5a; 32];
            digest[..16].copy_from_slice(&principal(index, key).0.to_be_bytes());
            store
                .insert_key_within_audited(
                    KeyRecord {
                        key_id: key_id(index, key),
                        account_id: account,
                        principal: principal(index, key),
                        digest,
                        not_after: None,
                    },
                    NonZeroUsize::new(KEYS).unwrap(),
                    Timestamp::from_second(1).unwrap(),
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
            schedule: None,
            budget_held: false,
            policy_held: false,
            policies: [Policy::Absent; KEYS],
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
            let (name, owns_unattributed) = PROVISIONERS[who];
            Some(ProvisionerScope::new(provisioner(name), owns_unattributed))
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
        (Write::Budget(allowance), None) => {
            AdminStore::set_budget_schedule(store, account, schedule(allowance)).await?;
        }
        (Write::Budget(allowance), Some(scope)) => {
            let schedule = schedule(allowance);
            AdminStore::set_provisioned_budget_schedule(store, account, schedule, &scope).await?;
        }
        (Write::Publish(key), None) => {
            let key = key_id(index, key);
            store
                .publish_key_snapshot_next(account, key, policy(account, key, model))
                .await?;
        }
        (Write::Publish(key), Some(scope)) => {
            let key = key_id(index, key);
            store
                .publish_provisioned_key_snapshot(account, key, policy(account, key, model), &scope)
                .await?;
        }
        (Write::Withdraw(key), None) => {
            store
                .remove_key_snapshot(account, key_id(index, key))
                .await?;
        }
        (Write::Withdraw(key) | Write::WithdrawPrincipal(key), Some(scope)) => {
            store
                .remove_provisioned_key_snapshot(account, key_id(index, key), &scope)
                .await?;
        }
        (Write::WithdrawPrincipal(key), None) => {
            AdminStore::remove_snapshot(store, principal(index, key))
                .await
                .unwrap();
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
                view.schedule,
                view.budget_held,
                view.key_policy_held,
            ),
            (
                model.status,
                model.status_by_operator,
                model.class,
                model.class_held,
                model.schedule,
                model.budget_held,
                model.policy_held,
            ),
            "account {index} after {step}"
        );
        for (key, expected) in model.policies.into_iter().enumerate() {
            let policy = match store.snapshot(principal(index, key)).await.unwrap() {
                SnapshotResolution::Present(_) => Policy::Live,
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
            (_, write) => write,
        };
        let before = accounts[index];
        let mut after = before;
        let expected = expected(&mut after, actor, write);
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
