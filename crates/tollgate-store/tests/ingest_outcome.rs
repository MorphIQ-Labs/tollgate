//! A deferring ingest answer cannot be read without the events it left
//! unrecorded (INVARIANTS.md 7).

use async_trait::async_trait;
use jiff::Timestamp;
use tollgate_core::{AccountId, CostUnits, PolicyRevision, RequestId, UsageEvent, UsageSource};
use tollgate_store::{IngestError, IngestOutcome, IngestReport, StoreError, UsageSink};

fn event(request: u128, account: u128) -> UsageEvent {
    UsageEvent::new(
        RequestId(request),
        AccountId(account),
        UsageSource::Overage,
        CostUnits(1),
        Timestamp::UNIX_EPOCH,
        PolicyRevision::UNSTATED,
        None,
    )
}

fn batch() -> Vec<UsageEvent> {
    vec![event(1, 1), event(2, 2), event(3, 3), event(4, 2)]
}

fn accepted(events: u64) -> IngestReport {
    IngestReport {
        accepted: events,
        ..IngestReport::default()
    }
}

#[test]
fn settling_a_complete_answer_removes_every_event() {
    let mut events = batch();
    let report = IngestOutcome::complete(accepted(4))
        .settle(&mut events)
        .unwrap();
    assert_eq!(report, accepted(4));
    assert!(events.is_empty());
}

#[test]
fn settling_leaves_exactly_the_deferred_events_in_order() {
    let mut events = batch();
    let report = IngestOutcome::deferring(accepted(2), [AccountId(2)])
        .settle(&mut events)
        .unwrap();
    assert_eq!(report, accepted(2));
    assert_eq!(events, vec![event(2, 2), event(4, 2)]);
}

#[test]
fn an_answer_that_does_not_describe_the_batch_removes_nothing() {
    for outcome in [
        // Counts the whole batch while deferring part of it.
        IngestOutcome::deferring(accepted(4), [AccountId(2)]),
        // Leaves an event neither classified nor deferred.
        IngestOutcome::deferring(accepted(1), [AccountId(2)]),
        // Defers an account the batch does not hold.
        IngestOutcome::deferring(accepted(4), [AccountId(9)]),
        IngestOutcome::deferring(accepted(2), [AccountId(2), AccountId(9)]),
        IngestOutcome::complete(accepted(3)),
    ] {
        let mut events = batch();
        outcome
            .clone()
            .settle(&mut events)
            .expect_err(&format!("{outcome:?}"));
        assert_eq!(events, batch(), "{outcome:?}");
    }
}

/// A sink that predates deferral: it implements `ingest` alone.
struct AllOrNothing {
    down: bool,
}

#[async_trait]
impl UsageSink for AllOrNothing {
    async fn ingest(
        &self,
        events: &[UsageEvent],
        _now: Timestamp,
    ) -> Result<IngestReport, IngestError> {
        if self.down {
            return Err(StoreError("down".into()).into());
        }
        Ok(accepted(events.len() as u64))
    }
}

#[tokio::test]
async fn a_sink_without_deferral_answers_a_deferring_caller_completely() {
    let events = batch();
    let outcome = AllOrNothing { down: false }
        .ingest_deferring(&events, Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    assert_eq!(outcome, IngestOutcome::complete(accepted(4)));
    let failed = AllOrNothing { down: true }
        .ingest_deferring(&events, Timestamp::UNIX_EPOCH)
        .await
        .unwrap_err();
    assert!(failed.is_retryable());
}
