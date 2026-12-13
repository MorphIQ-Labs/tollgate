//! An instance's share of a fleet-scoped account's limits (#208).
//!
//! An account whose limits carry [`LimitScope::Fleet`](crate::LimitScope) is
//! bounded across every instance at once. No instance consults another on the
//! request path, so the bound is kept the way spend is: the control plane
//! divides the limit, and each instance enforces the part it was granted with
//! local state. A [`LimitShare`] is that part.
//!
//! A share is absolute, in the limit's own units, and stands on its own: it
//! does not name the limit it was cut from, so an instance enforcing one need
//! not have seen the limits revision the allocator divided. The allocator
//! owns the sum; see `ShareAllocator` in `tollgate-store`.

/// A share of one rate bucket: a refill rate and the capacity that goes with
/// it.
///
/// The two move together. A rate with no capacity admits nothing and capacity
/// with no rate never refills, so the allocator derives the capacity from the
/// rate ([`RateShare::of`]) and a share is either wholly zero or usable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RateShare {
    rate: u64,
    burst: u64,
}

impl RateShare {
    /// No share: the holder admits nothing through this bucket.
    pub const ZERO: Self = Self { rate: 0, burst: 0 };

    /// The share of a `limit_rate`/`limit_burst` bucket that refills at
    /// `rate` per second.
    ///
    /// Capacity is the same proportion of the bucket's, rounded down, so
    /// shares whose rates sum to at most `limit_rate` have capacities that sum
    /// to at most `limit_burst`, and the whole rate carries the whole
    /// capacity. `rate` is clamped to `limit_rate`. A rate too small to carry
    /// one unit of capacity yields [`RateShare::ZERO`]; ask
    /// [`RateShare::least_rate`] for the smallest that does.
    #[must_use]
    pub const fn of(rate: u64, limit_rate: u64, limit_burst: u64) -> Self {
        if limit_rate == 0 {
            return Self::ZERO;
        }
        let rate = if rate > limit_rate { limit_rate } else { rate };
        // Widened: `limit_burst * rate` can exceed `u64`, the quotient cannot
        // exceed `limit_burst`.
        let burst = (limit_burst as u128 * rate as u128 / limit_rate as u128) as u64;
        if burst == 0 {
            return Self::ZERO;
        }
        Self { rate, burst }
    }

    /// A share read back from where a backend recorded it.
    ///
    /// [`RateShare::of`] is how a share is cut; this only restores one that
    /// was. A pair with either half zero admits nothing and is
    /// [`RateShare::ZERO`].
    #[must_use]
    pub const fn recorded(rate: u64, burst: u64) -> Self {
        if rate == 0 || burst == 0 {
            Self::ZERO
        } else {
            Self { rate, burst }
        }
    }

    /// The smallest rate whose share of a `limit_rate`/`limit_burst` bucket
    /// has at least `burst` capacity, or `None` when even the whole bucket has
    /// less.
    #[must_use]
    pub const fn least_rate(burst: u64, limit_rate: u64, limit_burst: u64) -> Option<u64> {
        if burst > limit_burst || limit_rate == 0 || limit_burst == 0 {
            return None;
        }
        let burst = if burst == 0 { 1 } else { burst };
        // ceil(burst * limit_rate / limit_burst); at most `limit_rate`.
        let numerator = burst as u128 * limit_rate as u128;
        let rate = numerator.div_ceil(limit_burst as u128) as u64;
        Some(if rate == 0 { 1 } else { rate })
    }

    /// Units the share refills per second.
    #[must_use]
    pub const fn rate(self) -> u64 {
        self.rate
    }

    /// The share's capacity: the most it admits at once.
    #[must_use]
    pub const fn burst(self) -> u64 {
        self.burst
    }

    /// Whether the share admits nothing.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.rate == 0
    }

    /// The smaller of two shares, by rate. Capacity follows rate, so this is
    /// also the smaller capacity for shares cut from one bucket.
    #[must_use]
    pub const fn min(self, other: Self) -> Self {
        if other.rate < self.rate || (other.rate == self.rate && other.burst < self.burst) {
            other
        } else {
            self
        }
    }
}

/// One instance's share of a fleet-scoped account's limits: a part of each
/// rate bucket and of the in-flight ceiling.
///
/// A dimension the account does not limit is carried as zero and ignored.
/// The default is no share at all, which is what an instance holds before the
/// allocator has answered it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct LimitShare {
    /// The share of the request-count bucket, in requests.
    #[cfg_attr(feature = "serde", serde(default))]
    pub requests: RateShare,
    /// The share of the cost-weighted bucket, in cost units.
    #[cfg_attr(feature = "serde", serde(default))]
    pub weighted: RateShare,
    /// The share of the in-flight ceiling, in requests.
    #[cfg_attr(feature = "serde", serde(default))]
    pub concurrency: u32,
}

impl LimitShare {
    /// No share in any dimension.
    pub const ZERO: Self = Self {
        requests: RateShare::ZERO,
        weighted: RateShare::ZERO,
        concurrency: 0,
    };

    /// The dimension-wise smaller of two shares.
    #[must_use]
    pub const fn min(self, other: Self) -> Self {
        Self {
            requests: self.requests.min(other.requests),
            weighted: self.weighted.min(other.weighted),
            concurrency: if other.concurrency < self.concurrency {
                other.concurrency
            } else {
                self.concurrency
            },
        }
    }

    /// Whether the share is zero in every dimension.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.requests.is_zero() && self.weighted.is_zero() && self.concurrency == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn the_whole_rate_carries_the_whole_capacity() {
        let share = RateShare::of(50, 50, 150);
        assert_eq!((share.rate(), share.burst()), (50, 150));
        // A request above the limit is the limit, never more.
        assert_eq!(RateShare::of(51, 50, 150), share);
    }

    #[test]
    fn a_rate_too_small_to_carry_capacity_is_no_share() {
        // 50/s with capacity 10: one unit of capacity needs 5/s.
        assert!(RateShare::of(4, 50, 10).is_zero());
        assert_eq!(RateShare::of(5, 50, 10).burst(), 1);
        assert_eq!(RateShare::least_rate(1, 50, 10), Some(5));
        assert_eq!(RateShare::least_rate(11, 50, 10), None);
    }

    proptest! {
        /// Shares cut from one bucket never sum past it, in rate or capacity,
        /// however the rate is divided.
        #[test]
        fn shares_of_one_bucket_never_sum_past_it(
            limit_rate in 1u64..=1_000_000_000,
            limit_burst in 1u64..=u64::from(u32::MAX),
            cuts in proptest::collection::vec(0u64..=1_000_000_000, 1..8),
        ) {
            let mut left = limit_rate;
            let mut rate = 0u64;
            let mut burst = 0u64;
            for cut in cuts {
                let take = cut.min(left);
                left -= take;
                let share = RateShare::of(take, limit_rate, limit_burst);
                rate += share.rate();
                burst += share.burst();
            }
            prop_assert!(rate <= limit_rate);
            prop_assert!(burst <= limit_burst);
        }

        /// `least_rate` is the least: its share has the capacity asked for
        /// and one unit of rate less does not.
        #[test]
        fn least_rate_is_the_smallest_rate_with_that_capacity(
            limit_rate in 1u64..=1_000_000_000,
            limit_burst in 1u64..=u64::from(u32::MAX),
            wanted in 1u64..=u64::from(u32::MAX),
        ) {
            match RateShare::least_rate(wanted, limit_rate, limit_burst) {
                None => prop_assert!(wanted > limit_burst),
                Some(rate) => {
                    prop_assert!(rate <= limit_rate);
                    prop_assert!(RateShare::of(rate, limit_rate, limit_burst).burst() >= wanted);
                    if rate > 1 {
                        prop_assert!(
                            RateShare::of(rate - 1, limit_rate, limit_burst).burst() < wanted
                        );
                    }
                }
            }
        }
    }
}
