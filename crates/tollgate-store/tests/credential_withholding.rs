//! What the shared page and listing types withhold, bound and report
//! (INVARIANTS.md 34). Both direct stores fill their answers through these.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use tollgate_core::{AccountId, KeyId, Principal};
use tollgate_store::{
    AccountKeyPage, ActiveKeys, CredentialRecord, CredentialSet, KeyPageBuilder, KeyRecord,
    KeySummary, StoreError, shared_principal_error,
};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

fn record(id: u128, principal: u128) -> CredentialRecord {
    let mut digest = [0; 32];
    digest[..16].copy_from_slice(&principal.to_be_bytes());
    CredentialRecord {
        key_id: KeyId(id),
        account_id: AccountId(1),
        principal: Principal(principal),
        digest,
        not_after: None,
    }
}

fn key_record(id: u128, principal: u128) -> KeyRecord {
    let CredentialRecord {
        key_id,
        account_id,
        principal,
        digest,
        not_after,
    } = record(id, principal);
    KeyRecord {
        key_id,
        account_id,
        principal,
        digest,
        not_after,
    }
}

fn summary(id: u128) -> (KeyId, Result<KeySummary, StoreError>) {
    (
        KeyId(id),
        Ok(KeySummary {
            key_id: KeyId(id),
            not_after: None,
            revoked_at: None,
        }),
    )
}

fn damaged(id: u128) -> (KeyId, Result<KeySummary, StoreError>) {
    (KeyId(id), Err(StoreError("damaged".into())))
}

fn ids(ids: &[KeyId]) -> Vec<u128> {
    ids.iter().map(|id| id.0).collect()
}

/// The `key_id` of each error event `work` emits.
fn reported<T>(work: impl FnOnce() -> T) -> (T, Vec<String>) {
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<String>>>);

    impl Visit for Captured {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "key_id" {
                self.0.lock().unwrap().push(format!("{value:?}"));
            }
        }
    }

    impl<S: tracing::Subscriber> Layer<S> for Captured {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if *event.metadata().level() == tracing::Level::ERROR {
                event.record(&mut self.clone());
            }
        }
    }

    let captured = Captured::default();
    let subscriber = tracing_subscriber::registry().with(captured.clone());
    let outcome = tracing::subscriber::with_default(subscriber, work);
    let events = captured.0.lock().unwrap().clone();
    (outcome, events)
}

fn named(ids: &[u128]) -> Vec<String> {
    ids.iter().map(|&id| KeyId(id).to_string()).collect()
}

#[test]
fn a_set_withholds_every_record_that_shares_a_principal() {
    let (set, withheld) = CredentialSet::withholding_shared(vec![
        record(1, 7),
        record(2, 8),
        record(3, 9),
        record(4, 7),
        record(5, 9),
        record(6, 7),
    ])
    .unwrap();
    assert_eq!(
        set.records().iter().map(|k| k.key_id.0).collect::<Vec<_>>(),
        vec![2]
    );
    assert_eq!(ids(&withheld), vec![1, 3, 4, 5, 6]);
    let (set, withheld) =
        CredentialSet::withholding_shared(vec![record(1, 7), record(2, 8)]).unwrap();
    assert_eq!(set.records().len(), 2);
    assert!(withheld.is_empty());
    // Withholding repairs nothing else the set refuses.
    assert!(CredentialSet::withholding_shared(vec![record(1, 7), record(1, 8)]).is_err());
}

/// One test, so that no other thread can cache a callsite as disabled while the
/// scoped subscriber is not installed.
#[test]
fn every_withheld_credential_is_named_and_reported() {
    // A source that offers two records of one principal on a page, among
    // records it already knows to be unusable.
    let limit = NonZeroUsize::new(5).unwrap();
    let (page, events) = reported(|| {
        let mut builder = KeyPageBuilder::new(None, limit);
        assert!(builder.offer(KeyId(1), Ok(record(1, 7))));
        assert!(builder.offer(KeyId(2), Err(shared_principal_error())));
        assert!(builder.offer(KeyId(3), Ok(record(3, 8))));
        assert!(builder.offer(KeyId(4), Ok(record(4, 7))));
        assert!(builder.offer(KeyId(5), Ok(record(5, 9))));
        assert!(builder.offer(KeyId(6), Ok(record(6, 10))));
        assert!(!builder.offer(KeyId(7), Ok(record(7, 11))));
        builder.finish(1, Timestamp::UNIX_EPOCH, 0).unwrap()
    });
    assert_eq!(
        page.records()
            .iter()
            .map(|k| k.key_id.0)
            .collect::<Vec<_>>(),
        vec![3, 5, 6]
    );
    assert_eq!(ids(&page.unreadable().key_ids), vec![1, 2, 4]);
    assert_eq!(page.next_after(), Some(KeyId(6)));
    assert_eq!(events, named(&[2, 1, 4]));

    let (active, events) = reported(|| {
        let mut active = ActiveKeys::default();
        active.offer(KeyId(1), Ok(key_record(1, 1)));
        let mut mismatched = key_record(2, 2);
        mismatched.principal = Principal(3);
        active.offer(KeyId(2), Ok(mismatched));
        active.offer(KeyId(3), Err(shared_principal_error()));
        active
    });
    assert_eq!(active.keys, vec![key_record(1, 1)]);
    assert_eq!(ids(&active.unreadable.key_ids), vec![2, 3]);
    assert_eq!(events, named(&[2, 3]));

    let two = NonZeroUsize::new(2).unwrap();
    let (page, events) =
        reported(|| AccountKeyPage::from_rows(two, [summary(1), damaged(2), summary(3)], 5));
    assert_eq!(
        page.keys.iter().map(|k| k.key_id.0).collect::<Vec<_>>(),
        vec![1],
        "a row past the limit is not taken"
    );
    assert_eq!(ids(&page.unreadable.key_ids), vec![2]);
    assert_eq!(page.unreadable.unnamed, 5);
    assert_eq!(page.next_after, Some(KeyId(2)));
    assert_eq!(events, named(&[2]));
}

#[test]
fn a_listing_page_continues_exactly_when_it_is_full() {
    let two = NonZeroUsize::new(2).unwrap();
    for (rows, next) in [
        (vec![], None),
        (vec![summary(1)], None),
        (vec![damaged(1)], None),
        (vec![summary(1), summary(2)], Some(2)),
        (vec![damaged(1), damaged(2)], Some(2)),
        (vec![damaged(1), summary(2)], Some(2)),
    ] {
        let page = AccountKeyPage::from_rows(two, rows, 0);
        assert_eq!(page.next_after, next.map(KeyId));
    }
}
