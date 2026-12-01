//! The slots of one usage-queue lane.
//!
//! Request threads reserve, release and send here, so the type is built only
//! from atomics and a preallocated lock-free queue (INVARIANTS.md 5, 8). A
//! tokio channel is not used: releasing one of its permits takes the
//! semaphore's mutex.

use std::sync::atomic::{AtomicUsize, Ordering};

use crossbeam_queue::ArrayQueue;
use tollgate_core::UsageEvent;

/// Set in [`Slots::state`] once no further reservation is granted. The other
/// bits count the slots held.
const CLOSED: usize = 1 << (usize::BITS - 1);

/// Why a lane granted no slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Every slot is held.
    Full,
    /// The writer takes no more.
    Closed,
}

/// What a lane held just after a send.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sent {
    /// Slots held, reserved or queued.
    pub(crate) held: usize,
    /// Whether the writer is draining, and so waits on each send.
    pub(crate) closed: bool,
}

/// The state every reservation, release and send writes, on a line of its own.
#[repr(align(128))]
#[derive(Debug)]
struct State(AtomicUsize);

/// A bounded set of slots. A slot is held from [`reserve`](Self::reserve)
/// until it is [released](Self::release) unused, or its event is
/// [sent](Self::send) and the one consumer has [taken](Self::take) it.
#[derive(Debug)]
pub(crate) struct Slots {
    state: State,
    /// Sized to the lane, so a held slot always has room: a send neither waits
    /// nor allocates.
    events: ArrayQueue<UsageEvent>,
}

impl Slots {
    /// `capacity` slots, allocated now. `capacity` is positive.
    pub(crate) fn new(capacity: usize) -> Slots {
        Slots {
            state: State(AtomicUsize::new(0)),
            events: ArrayQueue::new(capacity),
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.events.capacity()
    }

    pub(crate) fn held(&self) -> usize {
        self.state.0.load(Ordering::Acquire) & !CLOSED
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state.0.load(Ordering::Acquire) & CLOSED != 0
    }

    /// Hold one slot, unless the lane is closed or full.
    pub(crate) fn reserve(&self) -> Result<(), Refusal> {
        let mut state = self.state.0.load(Ordering::Relaxed);
        loop {
            if state & CLOSED != 0 {
                return Err(Refusal::Closed);
            }
            if state >= self.capacity() {
                return Err(Refusal::Full);
            }
            match self.state.0.compare_exchange_weak(
                state,
                state + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => state = actual,
            }
        }
    }

    /// Give back a held slot unused. Returns whether the lane is closed, and
    /// the consumer therefore waits to hear of it.
    pub(crate) fn release(&self) -> bool {
        self.state.0.fetch_sub(1, Ordering::AcqRel) & CLOSED != 0
    }

    /// Queue `event` in a held slot.
    pub(crate) fn send(&self, event: UsageEvent) -> Sent {
        let queued = self.events.push(event);
        assert!(
            queued.is_ok(),
            "a held slot always has room: only holders send, once each"
        );
        // A read-modify-write, not a load: it is ordered against `close`. A
        // send that does not see the lane closed happened before the close, so
        // the draining consumer sees the event.
        let state = self.state.0.fetch_add(0, Ordering::AcqRel);
        Sent {
            held: state & !CLOSED,
            closed: state & CLOSED != 0,
        }
    }

    /// Take the oldest queued event and free its slot. One consumer only.
    pub(crate) fn take(&self) -> Option<UsageEvent> {
        let event = self.events.pop()?;
        self.state.0.fetch_sub(1, Ordering::AcqRel);
        Some(event)
    }

    /// Refuse new reservations from this instant. Held slots stay held and can
    /// still send. Idempotent.
    pub(crate) fn close(&self) {
        self.state.0.fetch_or(CLOSED, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tollgate_core::{AccountId, CostUnits, PolicyRevision, RequestId, UsageSource};

    fn event(id: u128) -> UsageEvent {
        UsageEvent::new(
            RequestId(id),
            AccountId(1),
            UsageSource::Overage,
            CostUnits(1),
            jiff::Timestamp::UNIX_EPOCH,
            PolicyRevision::UNSTATED,
            None,
        )
    }

    #[test]
    fn a_slot_is_held_until_released_or_taken() {
        let slots = Slots::new(2);
        slots.reserve().unwrap();
        slots.reserve().unwrap();
        assert_eq!(slots.reserve(), Err(Refusal::Full));
        assert_eq!(
            slots.send(event(1)).held,
            2,
            "a queued event holds its slot"
        );
        assert_eq!(slots.reserve(), Err(Refusal::Full));
        assert!(!slots.release());
        assert_eq!(slots.held(), 1);
        slots.reserve().unwrap();
        slots.send(event(2));
        assert_eq!(slots.take().map(|e| e.request_id), Some(RequestId(1)));
        assert_eq!(slots.take().map(|e| e.request_id), Some(RequestId(2)));
        assert_eq!(slots.take().map(|e| e.request_id), None);
        assert_eq!(slots.held(), 0);
    }

    #[test]
    fn a_closed_lane_refuses_reservations_and_still_takes_what_is_held() {
        let slots = Slots::new(2);
        slots.reserve().unwrap();
        slots.reserve().unwrap();
        slots.close();
        slots.close();
        assert!(slots.is_closed());
        assert_eq!(slots.reserve(), Err(Refusal::Closed));
        let sent = slots.send(event(1));
        assert!(sent.closed);
        assert_eq!(sent.held, 2);
        assert!(slots.release(), "the consumer waits to hear of it");
        assert_eq!(slots.take().map(|e| e.request_id), Some(RequestId(1)));
        assert_eq!(slots.held(), 0);
    }

    /// Threads reserving, releasing and sending against one consumer never
    /// hold more than the capacity, and every sent event is taken once.
    #[test]
    fn concurrent_holders_never_exceed_the_capacity() {
        const THREADS: u128 = 8;
        const EACH: u128 = 2_000;
        let slots = Slots::new(5);
        let finished = AtomicUsize::new(0);
        let mut taken = Vec::new();
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let (slots, finished) = (&slots, &finished);
                scope.spawn(move || {
                    let mut next = 0;
                    while next < EACH {
                        if slots.reserve().is_err() {
                            std::thread::yield_now();
                            continue;
                        }
                        if next.is_multiple_of(3) {
                            slots.release();
                        } else {
                            assert!(slots.send(event(thread * EACH + next)).held <= 5);
                        }
                        next += 1;
                    }
                    finished.fetch_add(1, Ordering::Release);
                });
            }
            loop {
                let done = finished.load(Ordering::Acquire) == THREADS as usize;
                assert!(slots.held() <= 5);
                match slots.take() {
                    Some(event) => taken.push(event.request_id.0),
                    None if done => break,
                    None => std::thread::yield_now(),
                }
            }
        });
        taken.sort_unstable();
        let sent: Vec<u128> = (0..THREADS * EACH)
            .filter(|id| !(id % EACH).is_multiple_of(3))
            .collect();
        assert_eq!(taken, sent);
        assert_eq!(slots.held(), 0);
    }
}
