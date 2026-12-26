//! Scenarios shared by the reference, durable and HTTP harnesses
//! (INVARIANTS.md 34).
use std::num::NonZeroUsize;

use jiff::Timestamp;
use tollgate_core::{AccountId, KeyId, Principal};
use tollgate_store::{KeyDirectory, KeyPage, KeyRecord, KeySource};

fn record(account: AccountId, id: u128, not_after: Option<Timestamp>) -> KeyRecord {
    let mut digest = [0x34; 32];
    digest[..16].copy_from_slice(&id.to_be_bytes());
    KeyRecord {
        key_id: KeyId(id),
        account_id: account,
        principal: Principal(id),
        digest,
        not_after,
    }
}

fn ids(page: &KeyPage) -> (Vec<u128>, Vec<u128>, Option<u128>) {
    (
        page.records().iter().map(|key| key.key_id.0).collect(),
        page.unreadable().key_ids.iter().map(|id| id.0).collect(),
        page.next_after().map(|id| id.0),
    )
}

/// Write through `directory` and read through `source`, which selects active
/// credentials at `now`. `damage` rewrites one stored principal behind the
/// store's API, which is the only way a row stops matching its digest.
pub async fn unreadable_credentials_are_withheld(
    directory: &impl KeyDirectory,
    source: &impl KeySource,
    account: AccountId,
    now: Timestamp,
    damage: impl AsyncFn(KeyId, Principal),
) {
    let two = NonZeroUsize::new(2).unwrap();
    for id in 1..=9 {
        let readable = ![2, 3, 5, 9].contains(&id);
        // Number 9 has expired, so it is not part of the feed at all.
        let expiry = (id == 9).then_some(now);
        directory
            .insert_key(record(account, id, expiry))
            .await
            .unwrap();
        if !readable {
            damage(KeyId(id), Principal(id + 1_000)).await;
        }
    }
    let read = async |after: Option<u128>, limit| {
        source
            .active_keys_page(now, after.map(KeyId), limit)
            .await
            .unwrap()
    };

    assert!(
        directory
            .account_for_principal(Principal(1002), now)
            .await
            .is_err()
    );
    let first = read(None, two).await;
    assert_eq!(ids(&first), (vec![1, 4], vec![2, 3], Some(4)));
    assert_eq!(first.unreadable().unnamed, 0);
    let second = read(Some(4), two).await;
    assert_eq!(ids(&second), (vec![6, 7], vec![5], Some(7)));
    let last = read(Some(7), two).await;
    assert_eq!(ids(&last), (vec![8], vec![], None));
    assert_eq!(first.revision(), last.revision());

    // A page withholds no more than its limit, and continues past what it
    // withheld.
    let one = NonZeroUsize::new(1).unwrap();
    assert_eq!(ids(&read(Some(1), one).await), (vec![], vec![2], Some(2)));
    assert_eq!(ids(&read(Some(2), one).await), (vec![4], vec![3], Some(4)));

    // A final page can withhold its last row.
    directory
        .insert_key(record(account, 10, None))
        .await
        .unwrap();
    damage(KeyId(10), Principal(1_010)).await;
    let ending = read(Some(7), two).await;
    assert_eq!(ids(&ending), (vec![8], vec![10], None));
    assert!(ending.revision() > last.revision());

    // Retiring a withheld credential needs only its id, and clears the report.
    for id in [2, 3, 5, 10] {
        directory.revoke_key(KeyId(id), now).await.unwrap();
    }
    let repaired = read(None, NonZeroUsize::new(16).unwrap()).await;
    assert_eq!(ids(&repaired), (vec![1, 4, 6, 7, 8], vec![], None));
}

/// Credentials sharing a principal are all withheld, on whichever pages they
/// fall, and nothing else is. `copy` gives one stored credential the digest and
/// principal of another, and `damage` rewrites one principal alone; no API does
/// either. Runs on a catalogue holding no other credential.
pub async fn shared_principals_are_withheld(
    directory: &impl KeyDirectory,
    source: &impl KeySource,
    account: AccountId,
    now: Timestamp,
    copy: impl AsyncFn(KeyId, KeyId),
    damage: impl AsyncFn(KeyId, Principal),
) {
    for id in 1..=7 {
        directory
            .insert_key(record(account, id, None))
            .await
            .unwrap();
    }
    // Number 8 has expired, so what it states withholds nobody.
    directory
        .insert_key(record(account, 8, Some(now)))
        .await
        .unwrap();
    let two = NonZeroUsize::new(2).unwrap();
    let all = NonZeroUsize::new(16).unwrap();
    let read = async |after: Option<u128>, limit| {
        source
            .active_keys_page(now, after.map(KeyId), limit)
            .await
            .unwrap()
    };
    let before = read(None, all).await;
    copy(KeyId(8), KeyId(2)).await;
    assert_eq!(
        ids(&read(None, all).await),
        (vec![1, 2, 3, 4, 5, 6, 7], vec![], None)
    );

    // One on the first page and one on the third: each page withholds its own,
    // and is still filled.
    copy(KeyId(5), KeyId(1)).await;
    assert!(
        directory
            .account_for_principal(Principal(1), now)
            .await
            .is_err()
    );
    let first = read(None, two).await;
    assert!(first.revision() > before.revision());
    assert_eq!(ids(&first), (vec![2, 3], vec![1], Some(3)));
    let second = read(Some(3), two).await;
    assert_eq!(ids(&second), (vec![4, 6], vec![5], Some(6)));
    assert_eq!(ids(&read(Some(6), two).await), (vec![7], vec![], None));

    // A row damaged into another's principal takes both with it.
    damage(KeyId(6), Principal(7)).await;
    assert_eq!(
        ids(&read(None, all).await),
        (vec![2, 3, 4], vec![1, 5, 6, 7], None)
    );

    // And two on one page.
    copy(KeyId(4), KeyId(3)).await;
    assert_eq!(
        ids(&read(None, all).await),
        (vec![2], vec![1, 3, 4, 5, 6, 7], None)
    );

    // The operator's active read withholds the same credentials.
    let active = directory.active_keys(now).await.unwrap();
    assert_eq!(
        active
            .keys
            .iter()
            .map(|key| key.key_id.0)
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert_eq!(
        active.unreadable.key_ids,
        [1, 3, 4, 5, 6, 7].map(KeyId).to_vec()
    );
    assert_eq!(active.unreadable.unnamed, 0);
    // The account listing reads no identity, so it lists them for retirement.
    let listed = directory.account_keys(account, None, all).await.unwrap();
    assert_eq!(listed.keys.len(), 8);
    assert!(listed.unreadable.key_ids.is_empty());

    // Retiring one of a pair restores the other.
    for id in [5, 4, 6] {
        directory.revoke_key(KeyId(id), now).await.unwrap();
    }
    assert_eq!(
        ids(&read(None, all).await),
        (vec![1, 2, 3, 7], vec![], None)
    );
    let restored = directory.active_keys(now).await.unwrap();
    assert_eq!(restored.keys.len(), 4);
    assert!(restored.unreadable.key_ids.is_empty());
}
