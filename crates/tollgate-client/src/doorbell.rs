//! A wake a background task waits on and the request path raises.

use std::sync::atomic::{AtomicBool, Ordering};

use atomic_waker::AtomicWaker;

/// One waiting task, any number of ringers.
///
/// Lock-free by construction, because both of its ringers run on the request
/// path: a lease asking for its replacement (INVARIANTS.md GL-5, GL-6) and the
/// usage queue waking its writer (8). `AtomicWaker` is the primitive built for
/// exactly this handoff; tokio's `Notify` was rejected because `notify_one`
/// takes an internal mutex whenever a waiter is parked, which is the normal
/// state of both tasks.
///
/// The claim is bounded and worth stating precisely: *this code* takes no
/// lock. `Waker::wake` then enters the runtime's scheduler, whose internals
/// are not ours to characterise. What is ours is that the handoff is a pair of
/// atomics, and that each ringer rings rarely: once per lease rotation, once
/// per lane fill, and per resolved permit only while the writer drains.
#[derive(Debug, Default)]
pub(crate) struct Doorbell {
    waker: AtomicWaker,
    pending: AtomicBool,
}

impl Doorbell {
    /// Wake the waiter, or let its next wait return at once. Rings before that
    /// wait coalesce into one.
    pub(crate) fn ring(&self) {
        // Release/Acquire pairs with `rung`: the flag must be visible before
        // the wake, or the woken task could observe neither.
        self.pending.store(true, Ordering::Release);
        self.waker.wake();
    }

    /// Wait for a ring. Only one task may wait on a doorbell.
    ///
    /// Cancel-safe, which matters because this is one arm of a `select!`: a
    /// ring is consumed only on the path that returns `Ready`, so losing the
    /// race to another arm cannot swallow it.
    pub(crate) async fn rung(&self) {
        std::future::poll_fn(|cx| {
            if self.pending.swap(false, Ordering::Acquire) {
                return std::task::Poll::Ready(());
            }
            self.waker.register(cx.waker());
            // Re-check after registering. A ring landing between the first
            // check and the registration would otherwise be waited on until
            // some other timer happened to cover it.
            if self.pending.swap(false, Ordering::Acquire) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }
}
