//! Billing-cycle periods over *sequences* of writes (#186, INVARIANTS.md 28
//! and 41).
//!
//! Both backends are walked against the one model here. Every step is a start
//! (operator or provisioner, repeated or fresh ids, ends either side of every
//! bound), a schedule change into or out of a billing cycle, a rollover, or
//! time passing. After every step the outcome must be the model's, and both
//! accounts must read as the model says. Independently of the model, the
//! store's own outcomes are held to the funding rules: what a cycle has
//! deposited is exactly its highest allowance, a cycle's end never moves
//! earlier, a new cycle ends at least `MIN_BILLING_PERIOD` after the
//! previous one unless it is an upgrade that resets the billing date, which
//! raises the allowance strictly, no amendment ends that far past the cycle it
//! amends, and an upgrade that amends keeps the cycle's end.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use jiff::Timestamp;
use proptest::prelude::*;
use tollgate_core::{AccountId, BudgetSchedule, CostUnits, Period, Rollover};
use tollgate_store::{
    AdminStore, BillingPeriod, BillingPeriodError, BillingPeriodId, BillingPeriodOutcome,
    BillingPeriodStart, BudgetError, MAX_STARTS_PER_CYCLE, ProvisionerIdentity, ProvisionerScope,
};

const ACCOUNTS: usize = 2;
const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
const MAX_PERIOD: i64 = 45 * DAY;
const MIN_PERIOD: i64 = 27 * DAY;
/// The provisioner's budget ceiling; one allowance the walk sets is above it.
const CEILING: u64 = 1000;
const ALLOWANCES: [u64; 4] = [300, 600, 900, 1200];
/// End offsets from `now`, in days, around every bound a start meets.
const END_DAYS: [i64; 14] = [-3, 0, 1, 10, 20, 26, 27, 28, 31, 44, 45, 46, 60, 75];
/// End offsets from the latest cycle's end, in days: a late event, the same
/// end, an amendment, the edge of the next cycle, and past it.
const CYCLE_DAYS: [i64; 7] = [-1, 0, 1, 10, 26, 27, 30];
/// 2026-11-20T00:00:00Z, in microseconds.
const START: i64 = 1_795_132_800 * SECOND;

/// Where a start's end lies.
#[derive(Debug, Clone, Copy)]
pub enum End {
    /// `END_DAYS[_]` days from now.
    FromNow(usize),
    /// `CYCLE_DAYS[_]` days from the latest cycle's end, or from now before
    /// the first.
    FromCycle(usize),
}

#[derive(Debug, Clone, Copy)]
pub enum Actor {
    Operator,
    Provisioner,
}

#[derive(Debug, Clone, Copy)]
pub enum Step {
    /// Start period `id` (one of a few, so repeats and conflicts happen),
    /// ending `nudge` seconds after `end`.
    Start { id: u8, end: End, nudge: bool },
    /// Repeat period `id` with the end it was recorded with, if it was.
    Repeat(u8),
    /// Start fresh ids ending at the open cycle's end, or 30 days out, until
    /// one is refused: what reaches the per-cycle start limit.
    Flood,
    /// Set a billing-cycle schedule of `ALLOWANCES[_]`, or clear it, which
    /// leaves a cycle.
    Schedule(Option<usize>),
    /// Run the rollover, which closes an ended cycle.
    Roll,
    /// Let `days` days and `nudge` seconds pass.
    Advance { days: u8, nudge: bool },
}

/// Walks weighted towards the provisioner, which an operator's schedule
/// holds, so a walk led by operators would spend its length refused.
pub fn walk_strategy() -> impl Strategy<Value = Vec<(Actor, usize, Step)>> {
    let actor = prop_oneof![1 => Just(Actor::Operator), 3 => Just(Actor::Provisioner)];
    let end = prop_oneof![
        (0..END_DAYS.len()).prop_map(End::FromNow),
        (0..CYCLE_DAYS.len()).prop_map(End::FromCycle),
    ];
    let step = prop_oneof![
        6 => (0_u8..6, end, any::<bool>())
            .prop_map(|(id, end, nudge)| Step::Start { id, end, nudge }),
        1 => (0_u8..6).prop_map(Step::Repeat),
        1 => Just(Step::Flood),
        3 => proptest::option::weighted(0.8, 0..ALLOWANCES.len()).prop_map(Step::Schedule),
        2 => Just(Step::Roll),
        3 => (0_u8..20, any::<bool>()).prop_map(|(days, nudge)| Step::Advance { days, nudge }),
    ];
    proptest::collection::vec((actor, 0..ACCOUNTS, step), 1..40)
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Cycle {
    start: i64,
    end: i64,
    allowance: u64,
    starts: u32,
    operator_funded: bool,
}

#[derive(Debug, Clone, Default)]
struct Account {
    /// The billing-cycle schedule's allowance, or `None` for no schedule.
    schedule: Option<u64>,
    budget_held: bool,
    period_start: i64,
    period_end: Option<i64>,
    cycle: Option<Cycle>,
    started: HashMap<String, BillingPeriod>,
    deposited: u64,
    expired: u64,
    allowance: u64,
}

impl Account {
    fn open(&self, now: i64) -> Option<Cycle> {
        self.cycle
            .filter(|cycle| now < cycle.end && self.period_start < cycle.end)
    }

    fn period(id: &str, start: i64, end: i64, allowance: u64) -> BillingPeriod {
        BillingPeriod {
            period_id: BillingPeriodId::new(id).unwrap(),
            started_at: ts(start),
            ends_at: ts(end),
            allowance: CostUnits(allowance),
        }
    }

    /// The model of a start: what it answers and what it does.
    fn start(
        &mut self,
        actor: Actor,
        id: &str,
        end: i64,
        now: i64,
    ) -> Result<BillingPeriodOutcome, BillingPeriodError> {
        if let Some(existing) = self.started.get(id) {
            if existing.ends_at != ts(end) {
                return Err(BillingPeriodError::Conflict {
                    existing: existing.clone(),
                });
            }
            return Ok(BillingPeriodOutcome::AlreadyStarted {
                period: existing.clone(),
            });
        }
        let allowance = self.schedule.ok_or(BillingPeriodError::NotBillingCycle)?;
        if matches!(actor, Actor::Provisioner) && allowance > CEILING {
            return Err(BillingPeriodError::AboveCeiling {
                allowance: CostUnits(allowance),
                ceiling: CostUnits(CEILING),
            });
        }
        let operator = matches!(actor, Actor::Operator);
        let Some(cycle) = self.open(now) else {
            if let Some(cycle) = self.cycle.filter(|cycle| end <= cycle.end) {
                return Err(BillingPeriodError::Superseded {
                    open_until: ts(cycle.end),
                });
            }
            if self.cycle.is_some_and(|cycle| end < cycle.end + MIN_PERIOD) {
                return Err(BillingPeriodError::EndOutOfRange {
                    started_at: ts(now.max(self.period_start + 1)),
                });
            }
            return self.open_cycle(id, end, now, allowance, 1, operator);
        };
        let open_until = ts(cycle.end);
        if end < cycle.end {
            return Err(BillingPeriodError::Superseded { open_until });
        }
        if allowance <= cycle.allowance && end >= cycle.end + MIN_PERIOD {
            return Err(BillingPeriodError::CycleOpen { open_until });
        }
        if cycle.starts >= MAX_STARTS_PER_CYCLE {
            return Err(BillingPeriodError::CycleFull { open_until });
        }
        if allowance > cycle.allowance && end > cycle.end {
            // An upgrade that resets the billing date: a new cycle, its
            // start count carried over.
            return self.open_cycle(id, end, now, allowance, cycle.starts + 1, operator);
        }
        let start = if end <= cycle.start + MAX_PERIOD {
            cycle.start
        } else if end <= now + MAX_PERIOD {
            now
        } else {
            return Err(BillingPeriodError::EndOutOfRange {
                started_at: ts(now),
            });
        };
        let deposit = allowance.saturating_sub(cycle.allowance);
        let highest = allowance.max(cycle.allowance);
        self.deposited += deposit;
        self.allowance += deposit;
        let outcome = BillingPeriodOutcome::Amended {
            period: Self::period(id, start, end, highest),
            deposited: CostUnits(deposit),
        };
        let cycle = Cycle {
            start,
            end,
            allowance: highest,
            starts: cycle.starts + 1,
            operator_funded: cycle.operator_funded || operator,
        };
        self.record(id, end, cycle, outcome)
    }

    /// The model of a start that opens a cycle, after a renewal or an
    /// upgrade that resets the billing date.
    fn open_cycle(
        &mut self,
        id: &str,
        end: i64,
        now: i64,
        allowance: u64,
        starts: u32,
        operator: bool,
    ) -> Result<BillingPeriodOutcome, BillingPeriodError> {
        let start = now.max(self.period_start + 1);
        if end <= start || end > start + MAX_PERIOD {
            return Err(BillingPeriodError::EndOutOfRange {
                started_at: ts(start),
            });
        }
        let expired = self.allowance;
        self.expired += expired;
        self.deposited += allowance;
        self.allowance = allowance;
        self.period_start = start;
        let outcome = BillingPeriodOutcome::Started {
            period: Self::period(id, start, end, allowance),
            expired: CostUnits(expired),
        };
        let cycle = Cycle {
            start,
            end,
            allowance,
            starts,
            operator_funded: operator,
        };
        self.record(id, end, cycle, outcome)
    }

    fn record(
        &mut self,
        id: &str,
        end: i64,
        cycle: Cycle,
        outcome: BillingPeriodOutcome,
    ) -> Result<BillingPeriodOutcome, BillingPeriodError> {
        self.period_end = Some(end);
        self.cycle = Some(cycle);
        let recorded = match &outcome {
            BillingPeriodOutcome::Started { period, .. }
            | BillingPeriodOutcome::Amended { period, .. }
            | BillingPeriodOutcome::AlreadyStarted { period } => period.clone(),
        };
        self.started.insert(id.to_owned(), recorded);
        Ok(outcome)
    }

    /// The model of a schedule change into, within or out of a billing
    /// cycle. The walk sets no calendar schedule, so leaving clears it.
    fn schedule(
        &mut self,
        actor: Actor,
        schedule: Option<u64>,
        now: i64,
    ) -> Result<(), BudgetError> {
        let provisioner = matches!(actor, Actor::Provisioner);
        if provisioner && self.budget_held && self.schedule != schedule {
            return Err(BudgetError::OperatorHold);
        }
        let leaving = self.schedule.is_some() && schedule.is_none();
        if provisioner && leaving && self.open(now).is_some_and(|cycle| cycle.operator_funded) {
            return Err(BudgetError::OperatorHold);
        }
        if self.schedule.is_none() && schedule.is_some() {
            self.period_end = self.open(now).map(|cycle| cycle.end);
        }
        if leaving {
            self.expired += self.allowance;
            self.allowance = 0;
            self.period_start += 1;
            self.period_end = None;
        }
        self.schedule = schedule;
        self.budget_held |= !provisioner;
        Ok(())
    }

    /// The model of a rollover pass: an ended billing period closes at its
    /// end, expiring its allowance and depositing nothing.
    fn roll(&mut self, now: i64) {
        if let Some(end) = self.period_end.filter(|end| *end <= now)
            && self.schedule.is_some()
        {
            self.expired += self.allowance;
            self.allowance = 0;
            self.period_start = end;
            self.period_end = None;
        }
    }
}

/// What the store's own outcomes show about one account's current cycle,
/// kept apart from the model.
#[derive(Debug, Default)]
struct Funding {
    cycle_end: Option<Timestamp>,
    funded: u64,
}

impl Funding {
    fn observe(&mut self, outcome: &BillingPeriodOutcome, step: &str) {
        match outcome {
            BillingPeriodOutcome::Started { period, .. } => {
                if let Some(previous) = self.cycle_end {
                    let earliest = previous
                        .checked_add(jiff::SignedDuration::from_micros(MIN_PERIOD))
                        .unwrap();
                    assert!(
                        period.ends_at >= earliest
                            || (period.ends_at > previous && period.allowance.get() > self.funded),
                        "{step}: a new cycle ends 27 days after the last, unless \
                         it is an upgrade that resets the billing date"
                    );
                }
                self.cycle_end = Some(period.ends_at);
                self.funded = period.allowance.get();
            }
            BillingPeriodOutcome::Amended { period, deposited } => {
                let previous = self.cycle_end.expect("an amendment follows a start");
                assert!(
                    period.ends_at >= previous,
                    "{step}: an end never moves earlier"
                );
                let next = previous
                    .checked_add(jiff::SignedDuration::from_micros(MIN_PERIOD))
                    .unwrap();
                assert!(
                    period.ends_at < next,
                    "{step}: no amendment reaches the next cycle's end"
                );
                assert!(
                    *deposited == CostUnits::ZERO || period.ends_at == previous,
                    "{step}: an upgrade that amends keeps the billing date"
                );
                self.cycle_end = Some(period.ends_at);
                self.funded += deposited.get();
            }
            BillingPeriodOutcome::AlreadyStarted { .. } => return,
        }
        let period = match outcome {
            BillingPeriodOutcome::Started { period, .. }
            | BillingPeriodOutcome::Amended { period, .. } => period,
            BillingPeriodOutcome::AlreadyStarted { .. } => unreachable!(),
        };
        assert_eq!(
            self.funded,
            period.allowance.get(),
            "{step}: a cycle funds exactly its highest allowance"
        );
    }
}

fn ts(micros: i64) -> Timestamp {
    Timestamp::from_microsecond(micros).unwrap()
}

fn account_id(index: usize) -> AccountId {
    AccountId(70 + index as u128)
}

fn scope() -> ProvisionerScope {
    ProvisionerScope::new(ProvisionerIdentity::new("signup-service").unwrap(), false)
}

fn billing(allowance: u64) -> BudgetSchedule {
    BudgetSchedule {
        allowance: CostUnits(allowance),
        period: Period::BillingCycle,
        rollover: Rollover::None,
    }
}

async fn start(
    store: &impl AdminStore,
    account: AccountId,
    actor: Actor,
    id: &str,
    end: i64,
    now: i64,
) -> Result<BillingPeriodOutcome, BillingPeriodError> {
    let mut request = BillingPeriodStart {
        period_id: BillingPeriodId::new(id).unwrap(),
        ends_at: ts(end),
        allowance_ceiling: None,
    };
    match actor {
        Actor::Operator => store.start_billing_period(account, request, ts(now)).await,
        Actor::Provisioner => {
            request.allowance_ceiling = Some(CostUnits(CEILING));
            store
                .start_provisioned_billing_period(account, request, ts(now), &scope())
                .await
        }
    }
    .map(|receipt| receipt.outcome)
}

async fn assert_reads(store: &impl AdminStore, accounts: &[Account], step: &str) {
    for (index, model) in accounts.iter().enumerate() {
        let view = store
            .account_view(account_id(index))
            .await
            .unwrap()
            .unwrap();
        let read = (
            view.schedule,
            view.budget_held,
            view.period_start,
            view.billing_period_end,
            view.conservation.deposited,
            view.conservation.expired,
            view.conservation.balance,
        );
        let expected = (
            model.schedule.map(billing),
            model.budget_held,
            ts(model.period_start),
            model.period_end.map(ts),
            CostUnits(model.deposited),
            CostUnits(model.expired),
            CostUnits(model.allowance),
        );
        assert_eq!(read, expected, "{step}: account {index}");
    }
}

/// Run `walk` on an empty store against the model.
pub async fn walk(store: &impl AdminStore, walk: &[(Actor, usize, Step)]) {
    let mut accounts = Vec::new();
    for index in 0..ACCOUNTS {
        store
            .create_provisioned_account(
                account_id(index),
                ProvisionerIdentity::new("signup-service").unwrap(),
            )
            .await
            .unwrap();
        // A provisioner's billing plan to begin with, which holds nothing.
        store
            .set_provisioned_budget_schedule(
                account_id(index),
                Some(billing(ALLOWANCES[1])),
                ts(START),
                &scope(),
            )
            .await
            .unwrap();
        let view = store
            .account_view(account_id(index))
            .await
            .unwrap()
            .unwrap();
        accounts.push(Account {
            schedule: Some(ALLOWANCES[1]),
            period_start: view.period_start.as_microsecond(),
            ..Account::default()
        });
    }
    let mut funding: Vec<Funding> = (0..ACCOUNTS).map(|_| Funding::default()).collect();
    let mut now = START.max(accounts[0].period_start + SECOND);
    let mut fresh = 0_u32;
    assert_reads(store, &accounts, "creation").await;
    for (number, &(actor, index, step)) in walk.iter().enumerate() {
        let label = format!("step {number}: {actor:?} {step:?} on account {index}");
        let account = account_id(index);
        match step {
            Step::Start { .. } | Step::Repeat(_) => {
                let (id, end) = match step {
                    Step::Start { id, end, nudge } => {
                        let base = match end {
                            End::FromNow(days) => now + END_DAYS[days] * DAY,
                            End::FromCycle(days) => {
                                accounts[index].cycle.map_or(now, |cycle| cycle.end)
                                    + CYCLE_DAYS[days] * DAY
                            }
                        };
                        (format!("in_{id}"), base + if nudge { SECOND } else { 0 })
                    }
                    Step::Repeat(id) => {
                        let id = format!("in_{id}");
                        let end = accounts[index]
                            .started
                            .get(&id)
                            .map_or(now + 30 * DAY, |period| period.ends_at.as_microsecond());
                        (id, end)
                    }
                    _ => unreachable!(),
                };
                let expected = accounts[index].start(actor, &id, end, now);
                let outcome = start(store, account, actor, &id, end, now).await;
                assert_eq!(outcome, expected, "{label}");
                if let Ok(outcome) = &outcome {
                    funding[index].observe(outcome, &label);
                }
            }
            Step::Flood => {
                let end = accounts[index].open(now).map_or(now + 30 * DAY, |c| c.end);
                for _ in 0..=MAX_STARTS_PER_CYCLE {
                    fresh += 1;
                    let id = format!("flood_{fresh}");
                    let expected = accounts[index].start(actor, &id, end, now);
                    let outcome = start(store, account, actor, &id, end, now).await;
                    assert_eq!(outcome, expected, "{label}: {id}");
                    match &outcome {
                        Ok(outcome) => funding[index].observe(outcome, &label),
                        Err(_) => break,
                    }
                }
            }
            Step::Schedule(allowance) => {
                let allowance = allowance.map(|a| ALLOWANCES[a]);
                let expected = accounts[index].schedule(actor, allowance, now);
                let schedule = allowance.map(billing);
                let outcome = match actor {
                    Actor::Operator => store.set_budget_schedule(account, schedule, ts(now)).await,
                    Actor::Provisioner => {
                        store
                            .set_provisioned_budget_schedule(account, schedule, ts(now), &scope())
                            .await
                    }
                }
                .map(|_| ());
                assert_eq!(outcome, expected, "{label}");
            }
            Step::Roll => {
                store
                    .roll_due_periods(ts(now), NonZeroUsize::new(8).unwrap())
                    .await
                    .unwrap();
                for model in &mut accounts {
                    model.roll(now);
                }
            }
            Step::Advance { days, nudge } => {
                now += i64::from(days) * DAY + if nudge { SECOND } else { 0 };
            }
        }
        assert_reads(store, &accounts, &label).await;
    }
}
