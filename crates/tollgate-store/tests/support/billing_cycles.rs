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

/// A billing date reset without an upgrade (#186): its end is past the open
/// cycle's 45-day bound but short of the next cycle's earliest end. It
/// re-anchors the cycle at its own time and deposits nothing, nothing expires
/// and the period start stays, so leases continue; the next cycle is measured
/// from the new end.
pub async fn a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle(
    store: &impl AdminStore,
) {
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

    let reset = store
        .start_billing_period(account, start("in_reset", JAN_08), t(DEC_08))
        .await
        .expect("a reset billing date is not refused");
    let BillingPeriodOutcome::Amended { period, deposited } = reset.outcome else {
        panic!("expected an amendment, got {:?}", reset.outcome);
    };
    assert_eq!(deposited, CostUnits::ZERO, "the same plan adds nothing");
    assert_eq!(period.started_at, t(DEC_08), "re-anchored at the start");
    assert_eq!(period.ends_at, t(JAN_08));
    assert_eq!(period.allowance, CostUnits(500));
    let reset = view(store, account).await;
    assert_eq!(reset.conservation.deposited, CostUnits(500));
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
        BillingPeriodOutcome::Started { expired, .. } if expired == CostUnits(500)
    ));
    assert_eq!(
        view(store, account).await.conservation.deposited,
        CostUnits(1000)
    );
}

/// An upgrade that resets the billing date starts a new cycle (#194), as a
/// billing system charges a full new period. Two days before the cycle ends,
/// the customer upgrades and the billing system resets the date, so the new
/// period ends past the next cycle's earliest end. Without an increase that
/// end is the next cycle arriving early, and is refused; with one it opens a
/// new cycle now: the unspent allowance expires, the full new allowance is
/// deposited and the period start moves, so the old period's leases lapse. A
/// second upgrade in the same renewal period is funded the same way, the same
/// plan again only amends, and the next renewal is spaced from the latest end.
pub async fn an_upgrade_that_resets_the_billing_date_starts_a_new_cycle(store: &impl AdminStore) {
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
    let BillingPeriodOutcome::Started { period, expired } = upgrade.outcome else {
        panic!("expected a new cycle, got {:?}", upgrade.outcome);
    };
    assert_eq!(expired, CostUnits(500), "the unspent allowance expires");
    assert_eq!(period.started_at, t(DEC_18), "the cycle starts now");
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
    let upgraded = view(store, account).await;
    assert_eq!(upgraded.conservation.deposited, CostUnits(1500));
    assert_eq!(upgraded.conservation.expired, CostUnits(500));
    assert_eq!(upgraded.period_start, t(DEC_18), "old leases lapse");
    assert!(upgraded.period_start > opened.period_start);
    assert_eq!(upgraded.billing_period_end, Some(t(JAN_17)));

    // A second upgrade in the same renewal period is funded like the first;
    // the same plan with a later end again is no upgrade, and only amends.
    store
        .set_budget_schedule(account, Some(billing(1500)), t(DEC_18 + 1))
        .await
        .unwrap();
    let second = store
        .start_billing_period(account, start("in_upgrade_2", JAN_17 + 1), t(DEC_18 + 1))
        .await
        .unwrap();
    assert!(matches!(
        second.outcome,
        BillingPeriodOutcome::Started { expired, .. } if expired == CostUnits(1000)
    ));
    let again = store
        .start_billing_period(account, start("in_upgrade_3", JAN_17 + 2), t(DEC_18 + 2))
        .await
        .unwrap();
    assert!(matches!(
        again.outcome,
        BillingPeriodOutcome::Amended { deposited, .. } if deposited == CostUnits::ZERO
    ));

    // The old end passes without closing the cycle.
    store
        .roll_due_periods(t(DEC_20 + DAY), NonZeroUsize::new(16).unwrap())
        .await
        .unwrap();
    let upgraded = view(store, account).await;
    assert_eq!(upgraded.conservation.deposited, CostUnits(3000));
    assert_eq!(upgraded.conservation.expired, CostUnits(1500));
    assert_eq!(upgraded.billing_period_end, Some(t(JAN_17 + 2)));

    // The next renewal is spaced from the latest end, and funds in full.
    let end = JAN_17 + 2;
    assert_eq!(
        store
            .start_billing_period(account, start("in_soon", end + 26 * DAY), t(end))
            .await
            .unwrap_err(),
        BillingPeriodError::EndOutOfRange { started_at: t(end) }
    );
    let renewal = store
        .start_billing_period(account, start("in_2", end + 30 * DAY), t(end))
        .await
        .unwrap();
    assert!(matches!(
        renewal.outcome,
        BillingPeriodOutcome::Started { expired, .. } if expired == CostUnits(1500)
    ));
    assert_eq!(
        view(store, account).await.conservation.deposited,
        CostUnits(4500)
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
    for n in 0..MAX_STARTS_PER_CYCLE - 1 {
        store
            .start_billing_period(account, start(&format!("in_{n}"), ends), t(NOV_20 + 1))
            .await
            .unwrap();
    }
    // An upgrade that resets the billing date opens a new cycle, but its
    // starts count toward the same limit (#194).
    let reset_end = ends + DAY;
    store
        .set_budget_schedule(account, Some(billing(600)), t(NOV_20 + 1))
        .await
        .unwrap();
    let reset = store
        .start_billing_period(account, start("in_reset", reset_end), t(NOV_20 + 1))
        .await
        .unwrap();
    assert!(matches!(
        reset.outcome,
        BillingPeriodOutcome::Started { .. }
    ));
    let before = view(store, account).await;
    assert_eq!(
        store
            .start_billing_period(account, start("in_more", reset_end), t(NOV_20 + 2))
            .await
            .unwrap_err(),
        BillingPeriodError::CycleFull {
            open_until: t(reset_end)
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
        .start_billing_period(
            account,
            start("in_next", reset_end + 30 * DAY),
            t(reset_end),
        )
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
