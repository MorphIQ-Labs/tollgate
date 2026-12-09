//! Shared billing-cycle scenarios (#186), run by `store_suite` and
//! `postgres_suite` against the same `AdminStore` contract.
use std::num::NonZeroUsize;

use jiff::Timestamp;
use tollgate_core::{
    AccountId, AccountStatus, BudgetSchedule, CapacityClass, CostUnits, Period, Rollover,
};
use tollgate_store::{
    AccountConfig, AccountView, AdminStore, BillingPeriodError, BillingPeriodId,
    BillingPeriodOutcome, BillingPeriodStart, BudgetError, MAX_STARTS_PER_CYCLE,
    ProvisionerIdentity, ProvisionerScope,
};

const DAY: i64 = 86_400;
/// 2026-11-20T00:00:00Z.
const NOV_20: i64 = 1_795_132_800;
/// 2026-12-08T00:00:00Z.
const DEC_08: i64 = 1_796_688_000;
/// 2026-12-18T00:00:00Z.
const DEC_18: i64 = 1_797_552_000;
/// 2026-12-20T00:00:00Z.
const DEC_20: i64 = 1_797_724_800;
/// 2027-01-17T00:00:00Z: 28 days after `DEC_20`, past the next cycle's
/// earliest end.
const JAN_17: i64 = 1_800_144_000;
/// 2027-01-08T00:00:00Z.
const JAN_08: i64 = 1_799_366_400;
/// 2027-02-08T00:00:00Z.
const FEB_08: i64 = 1_802_044_800;

fn t(seconds: i64) -> Timestamp {
    Timestamp::from_second(seconds).unwrap()
}

fn billing(allowance: u64) -> BudgetSchedule {
    BudgetSchedule {
        allowance: CostUnits(allowance),
        period: Period::BillingCycle,
        rollover: Rollover::None,
    }
}

fn start(id: &str, ends_at: i64) -> BillingPeriodStart {
    BillingPeriodStart {
        period_id: BillingPeriodId::new(id).unwrap(),
        ends_at: t(ends_at),
        allowance_ceiling: None,
    }
}

fn signup() -> ProvisionerScope {
    ProvisionerScope::new(ProvisionerIdentity::new("signup-service").unwrap(), false)
}

async fn operator_account(store: &impl AdminStore, account: AccountId) {
    store
        .create_account(AccountConfig {
            account_id: account,
            initial_balance: CostUnits(0),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::BestEffort,
        })
        .await
        .unwrap();
}

async fn view(store: &impl AdminStore, account: AccountId) -> AccountView {
    store.account_view(account).await.unwrap().unwrap()
}

/// A plan change that resets the customer's billing date mid-cycle (#186):
/// its end is past the open cycle's 45-day bound but short of the next
/// cycle's earliest end. It re-anchors the cycle at its own time and funds
/// only the increase, nothing expires and the period start stays, so leases
/// continue; the next cycle is measured from the new end.
pub async fn a_billing_date_reset_mid_cycle_re_anchors_the_open_cycle(store: &impl AdminStore) {
    let account = AccountId(81);
    operator_account(store, account).await;
    store
        .set_budget_schedule(account, Some(billing(500)), t(NOV_20))
        .await
        .unwrap();
    store
        .start_billing_period(account, start("in_1", DEC_20), t(NOV_20))
        .await
        .unwrap();
    let opened = view(store, account).await;

    store
        .set_budget_schedule(account, Some(billing(1000)), t(DEC_08))
        .await
        .unwrap();
    let upgrade = store
        .start_billing_period(account, start("in_upgrade", JAN_08), t(DEC_08))
        .await
        .expect("a reset billing date is not refused for good");
    let BillingPeriodOutcome::Amended { period, deposited } = upgrade.outcome else {
        panic!("expected an amendment, got {:?}", upgrade.outcome);
    };
    assert_eq!(deposited, CostUnits(500), "only the increase");
    assert_eq!(period.started_at, t(DEC_08), "re-anchored at the start");
    assert_eq!(period.ends_at, t(JAN_08));
    assert_eq!(period.allowance, CostUnits(1000));
    let reset = view(store, account).await;
    assert_eq!(reset.conservation.deposited, CostUnits(1000));
    assert_eq!(reset.conservation.expired, CostUnits::ZERO);
    assert_eq!(reset.period_start, opened.period_start, "leases continue");
    assert_eq!(reset.billing_period_end, Some(t(JAN_08)));

    // The next cycle is spaced from the new end, and funds in full.
    assert_eq!(
        store
            .start_billing_period(account, start("in_soon", JAN_08 + 20 * DAY), t(JAN_08))
            .await
            .unwrap_err(),
        BillingPeriodError::EndOutOfRange {
            started_at: t(JAN_08)
        }
    );
    let renewal = store
        .start_billing_period(account, start("in_2", FEB_08), t(JAN_08))
        .await
        .unwrap();
    assert!(matches!(
        renewal.outcome,
        BillingPeriodOutcome::Started { expired, .. } if expired == CostUnits(1000)
    ));
    assert_eq!(
        view(store, account).await.conservation.deposited,
        CostUnits(2000)
    );
}

/// An upgrade late in a cycle is never refused (#186). Two days before the
/// cycle ends, the customer upgrades and the billing system resets the
/// billing date, so the new period ends past the next cycle's earliest end.
/// Without an increase that end is the next cycle arriving early, and is
/// refused; with one it is a plan change, which re-anchors the cycle and
/// funds only the increase, as an earlier reset does. The account stays
/// funded past the old end, and the next renewal is spaced from the new one.
pub async fn an_upgrade_late_in_a_cycle_is_never_refused(store: &impl AdminStore) {
    let account = AccountId(84);
    operator_account(store, account).await;
    store
        .set_budget_schedule(account, Some(billing(500)), t(NOV_20))
        .await
        .unwrap();
    store
        .start_billing_period(account, start("in_1", DEC_20), t(NOV_20))
        .await
        .unwrap();
    let opened = view(store, account).await;

    assert_eq!(
        store
            .start_billing_period(account, start("in_early", JAN_17), t(DEC_18))
            .await
            .unwrap_err(),
        BillingPeriodError::CycleOpen {
            open_until: t(DEC_20)
        },
        "the same plan this far out is the next cycle arriving early"
    );

    store
        .set_budget_schedule(account, Some(billing(1000)), t(DEC_18))
        .await
        .unwrap();
    let upgrade = store
        .start_billing_period(account, start("in_upgrade", JAN_17), t(DEC_18))
        .await
        .expect("an upgrade is never refused while its cycle is open");
    let BillingPeriodOutcome::Amended { period, deposited } = upgrade.outcome else {
        panic!("expected an amendment, got {:?}", upgrade.outcome);
    };
    assert_eq!(deposited, CostUnits(500), "only the increase");
    assert_eq!(period.started_at, t(DEC_18), "re-anchored at the upgrade");
    assert_eq!(period.ends_at, t(JAN_17));
    assert_eq!(period.allowance, CostUnits(1000));
    let repeat = store
        .start_billing_period(account, start("in_upgrade", JAN_17), t(DEC_18))
        .await
        .unwrap();
    assert!(matches!(
        repeat.outcome,
        BillingPeriodOutcome::AlreadyStarted { .. }
    ));

    // The old end passes without closing the cycle.
    store
        .roll_due_periods(t(DEC_20 + DAY), NonZeroUsize::new(16).unwrap())
        .await
        .unwrap();
    let upgraded = view(store, account).await;
    assert_eq!(upgraded.conservation.deposited, CostUnits(1000));
    assert_eq!(upgraded.conservation.expired, CostUnits::ZERO);
    assert_eq!(
        upgraded.period_start, opened.period_start,
        "leases continue"
    );
    assert_eq!(upgraded.billing_period_end, Some(t(JAN_17)));

    // The next renewal is spaced from the new end, and funds in full.
    assert_eq!(
        store
            .start_billing_period(account, start("in_soon", JAN_17 + 26 * DAY), t(JAN_17))
            .await
            .unwrap_err(),
        BillingPeriodError::EndOutOfRange {
            started_at: t(JAN_17)
        }
    );
    let renewal = store
        .start_billing_period(account, start("in_2", JAN_17 + 30 * DAY), t(JAN_17))
        .await
        .unwrap();
    assert!(matches!(
        renewal.outcome,
        BillingPeriodOutcome::Started { expired, .. } if expired == CostUnits(1000)
    ));
    assert_eq!(
        view(store, account).await.conservation.deposited,
        CostUnits(2000)
    );
}

/// A cycle records at most `MAX_STARTS_PER_CYCLE` starts (#186). The next is
/// `CycleFull` until the cycle ends, a repeat of a recorded id is still
/// answered, and the next cycle starts afresh.
pub async fn a_billing_cycle_records_at_most_its_start_limit(store: &impl AdminStore) {
    let account = AccountId(83);
    operator_account(store, account).await;
    let ends = NOV_20 + 30 * DAY;
    store
        .set_budget_schedule(account, Some(billing(500)), t(NOV_20))
        .await
        .unwrap();
    for n in 0..MAX_STARTS_PER_CYCLE {
        store
            .start_billing_period(account, start(&format!("in_{n}"), ends), t(NOV_20 + 1))
            .await
            .unwrap();
    }
    let before = view(store, account).await;
    assert_eq!(
        store
            .start_billing_period(account, start("in_more", ends), t(NOV_20 + 2))
            .await
            .unwrap_err(),
        BillingPeriodError::CycleFull {
            open_until: t(ends)
        }
    );
    assert!(matches!(
        store
            .start_billing_period(account, start("in_5", ends), t(NOV_20 + 2))
            .await
            .unwrap()
            .outcome,
        BillingPeriodOutcome::AlreadyStarted { .. }
    ));
    assert_eq!(view(store, account).await, before, "nothing moved");
    let next = store
        .start_billing_period(account, start("in_next", ends + 30 * DAY), t(ends))
        .await
        .unwrap();
    assert!(matches!(next.outcome, BillingPeriodOutcome::Started { .. }));
}

/// Leaving a billing cycle expires its allowance (#186), so a provisioner may
/// not leave an open cycle an operator's start funded: clearing the schedule
/// or moving it to a calendar period is `OperatorHold` and nothing moves. It
/// may still change the allowance within the cycle, its own starts do not
/// clear the mark, and once the cycle has ended it may leave. A cycle only its
/// own starts funded is its to leave.
pub async fn a_provisioner_cannot_leave_an_open_cycle_an_operator_funded(store: &impl AdminStore) {
    let account = AccountId(82);
    let ends = NOV_20 + 30 * DAY;
    store
        .create_provisioned_account(account, ProvisionerIdentity::new("signup-service").unwrap())
        .await
        .unwrap();
    store
        .set_provisioned_budget_schedule(account, Some(billing(500)), t(NOV_20), &signup())
        .await
        .unwrap();
    store
        .start_billing_period(account, start("op_1", ends), t(NOV_20))
        .await
        .unwrap();
    let funded = view(store, account).await;
    assert_eq!(funded.conservation.deposited, CostUnits(500));
    assert!(
        !funded.budget_held,
        "an operator's start does not hold the schedule"
    );
    for leaving in [None, Some(BudgetSchedule::monthly(CostUnits(500)))] {
        assert_eq!(
            store
                .set_provisioned_budget_schedule(account, leaving, t(NOV_20 + DAY), &signup())
                .await
                .unwrap_err(),
            BudgetError::OperatorHold
        );
    }
    assert_eq!(view(store, account).await, funded, "nothing moved");

    store
        .set_provisioned_budget_schedule(account, Some(billing(400)), t(NOV_20 + DAY), &signup())
        .await
        .expect("a change within the cycle expires nothing");
    store
        .start_provisioned_billing_period(account, start("p_1", ends), t(NOV_20 + DAY), &signup())
        .await
        .unwrap();
    assert_eq!(
        store
            .set_provisioned_budget_schedule(account, None, t(NOV_20 + 2 * DAY), &signup())
            .await
            .unwrap_err(),
        BudgetError::OperatorHold,
        "a provisioner's start does not clear the mark"
    );

    // Once the cycle has ended, the operator's funding has expired with it.
    store
        .set_provisioned_budget_schedule(account, None, t(ends), &signup())
        .await
        .expect("an ended cycle holds nothing");

    // A cycle only the provisioner funded is its to leave.
    store
        .set_provisioned_budget_schedule(account, Some(billing(400)), t(ends + DAY), &signup())
        .await
        .unwrap();
    store
        .start_provisioned_billing_period(
            account,
            start("p_2", ends + 31 * DAY),
            t(ends + DAY),
            &signup(),
        )
        .await
        .unwrap();
    let own = view(store, account).await;
    store
        .set_provisioned_budget_schedule(account, None, t(ends + 2 * DAY), &signup())
        .await
        .unwrap();
    let left = view(store, account).await;
    assert_eq!(left.schedule, None);
    assert!(left.conservation.expired > own.conservation.expired);
}
