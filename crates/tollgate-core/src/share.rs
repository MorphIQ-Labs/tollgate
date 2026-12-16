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
/// with no rate never refills, so a share is either wholly zero or usable. Whole-rate
/// clients receive proportional capacity. Fractional clients can hold a
/// whole request even when they refill less than one unit per second.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RateShare {
    // The old wire and storage fields always cover the entire reservation.
    rate: u64,
    burst: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    fraction: u8,
}

impl RateShare {
    /// Number of refill ticks in one unit per second.
    pub const SCALE: u64 = 256;

    /// No share: the holder admits nothing through this bucket.
    pub const ZERO: Self = Self {
        rate: 0,
        burst: 0,
        fraction: 0,
    };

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
    pub fn of(rate: u64, limit_rate: u64, limit_burst: u64) -> Self {
        if limit_rate == 0 {
            return Self::ZERO;
        }
        let rate = rate.min(limit_rate);
        // Widened: `limit_burst * rate` can exceed `u64`, the quotient cannot
        // exceed `limit_burst`.
        let burst = (limit_burst as u128 * rate as u128 / limit_rate as u128) as u64;
        if burst == 0 {
            return Self::ZERO;
        }
        Self {
            rate,
            burst,
            fraction: 0,
        }
    }

    /// A share read back from where a backend recorded it.
    ///
    /// For grants with fractional refill use [`Self::from_ticks`].
    /// A pair with either half zero admits nothing and is
    /// [`RateShare::ZERO`].
    #[must_use]
    pub const fn recorded(rate: u64, burst: u64) -> Self {
        if rate == 0 || burst == 0 {
            Self::ZERO
        } else {
            Self {
                rate,
                burst,
                fraction: 0,
            }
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

    /// Restore a grant in ticks per second and whole units of capacity.
    #[must_use]
    pub const fn from_ticks(ticks: u64, burst: u64) -> Self {
        if ticks == 0 || burst == 0 {
            return Self::ZERO;
        }
        Self {
            rate: ticks.div_ceil(Self::SCALE),
            burst,
            fraction: ticks as u8,
        }
    }

    const fn wide_ticks(self) -> u128 {
        let whole = self.rate.saturating_sub((self.fraction != 0) as u64);
        whole as u128 * Self::SCALE as u128 + self.fraction as u128
    }

    /// Exact refill in 256ths of a unit per second. All published rates
    /// fit. Out-of-domain legacy records saturate.
    #[must_use]
    pub fn ticks(self) -> u64 {
        u64::try_from(self.wide_ticks()).unwrap_or(u64::MAX)
    }

    /// Units per second rounded up for whole-rate peers. Use [`Self::ticks`]
    /// for enforcement and summation.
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

    /// The most that both shares allow: the smaller rate with the smaller
    /// capacity. Either can be smaller independently of the other.
    #[must_use]
    pub fn min(self, other: Self) -> Self {
        let smaller = std::cmp::min_by_key(self, other, |share| share.wide_ticks());
        Self {
            burst: self.burst.min(other.burst),
            ..smaller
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
    pub fn min(self, other: Self) -> Self {
        Self {
            requests: self.requests.min(other.requests),
            weighted: self.weighted.min(other.weighted),
            concurrency: self.concurrency.min(other.concurrency),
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
    fn fractional_grants_compare_exactly_within_one_rate_ceiling() {
        for ticks in [1, 127, 128, 255, 256, 257, 511, 512, u64::MAX] {
            let part = RateShare::from_ticks(ticks, 2);
            assert_eq!(part.ticks(), ticks);
            assert_eq!(part.rate(), ticks.div_ceil(256));
            let smaller = RateShare::from_ticks(ticks - 1, 3);
            assert_eq!(part.min(smaller), RateShare::from_ticks(ticks - 1, 2));
            assert_eq!(smaller.min(part), part.min(smaller));
        }
        assert_eq!(RateShare::from_ticks(1, 0), RateShare::ZERO);
        assert_eq!(RateShare::recorded(u64::MAX, 1).ticks(), u64::MAX);
    }

    #[test]
    fn a_recorded_share_with_either_half_missing_is_no_share() {
        assert_eq!(RateShare::recorded(5, 0), RateShare::ZERO);
        assert_eq!(RateShare::recorded(0, 5), RateShare::ZERO);
        let share = RateShare::recorded(5, 7);
        assert_eq!((share.rate(), share.burst()), (5, 7));
    }

    #[test]
    fn the_least_rate_is_refused_only_past_the_whole_bucket() {
        // The whole capacity needs the whole rate, and is available.
        assert_eq!(RateShare::least_rate(150, 50, 150), Some(50));
        // One unit more than the bucket holds is not, whatever the rate.
        assert_eq!(RateShare::least_rate(151, 50, 150), None);
        // A bucket that does not exist carries nothing.
        assert_eq!(RateShare::least_rate(1, 0, 150), None);
        assert_eq!(RateShare::least_rate(0, 50, 0), None);
    }

    #[test]
    fn the_smaller_share_exceeds_neither_in_either_half() {
        let small = RateShare::recorded(10, 30);
        let large = RateShare::recorded(20, 60);
        assert_eq!(small.min(large), small);
        assert_eq!(large.min(small), small);
        // Cut from different buckets: neither is smaller in both halves.
        let steep = RateShare::recorded(10, 90);
        assert_eq!(steep.min(large), RateShare::recorded(10, 60));
        assert_eq!(large.min(steep), RateShare::recorded(10, 60));
        assert_eq!(small.min(RateShare::ZERO), RateShare::ZERO);

        let a = LimitShare {
            requests: small,
            weighted: large,
            concurrency: 3,
        };
        let b = LimitShare {
            requests: large,
            weighted: small,
            concurrency: 7,
        };
        let least = LimitShare {
            requests: small,
            weighted: small,
            concurrency: 3,
        };
        assert_eq!(a.min(b), least);
        assert_eq!(b.min(a), least);
    }

    #[test]
    fn a_share_is_zero_only_when_every_dimension_is() {
        assert!(LimitShare::ZERO.is_zero());
        let some = RateShare::recorded(1, 1);
        for share in [
            LimitShare {
                requests: some,
                ..LimitShare::ZERO
            },
            LimitShare {
                weighted: some,
                ..LimitShare::ZERO
            },
            LimitShare {
                concurrency: 1,
                ..LimitShare::ZERO
            },
        ] {
            assert!(!share.is_zero(), "{share:?}");
        }
    }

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
