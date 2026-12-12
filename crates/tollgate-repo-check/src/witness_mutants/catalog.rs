//! The background mechanisms and the store orderings no generated mutant
//! reaches (row locks and statements in SQL), each disabled by one edit, with
//! the tests that must then fail.
//!
//! A change that adds one adds its entry here, and one that moves an edited
//! site updates the pattern. An edit disables the mechanism and
//! leaves the code compiling; a witness fails by its own assertion within the
//! gate's bound.

use super::{Mutant, Target, Witness};

const ADMISSION_STATE: &str = "crates/tollgate-admission/src/state.rs";
const ADMISSION_ENGINE: &str = "crates/tollgate-admission/src/engine.rs";
const CORE_LEASE: &str = "crates/tollgate-core/src/lease.rs";
const AXUM_AUTH: &str = "crates/tollgate-axum/src/auth.rs";
const AXUM_ROUTE: &str = "crates/tollgate-axum/src/route.rs";
const CLIENT_HTTP: &str = "crates/tollgate-client/src/http.rs";
const CLIENT_HTTP_SECURITY: &str = "crates/tollgate-client/src/http_security.rs";
const CLIENT_KEY_MANAGER: &str = "crates/tollgate-client/src/key_manager.rs";
const CLIENT_LEASE_MANAGER: &str = "crates/tollgate-client/src/lease_manager.rs";
const CLIENT_PERIOD_ROLLER: &str = "crates/tollgate-client/src/period_roller.rs";
const CLIENT_RUNTIME: &str = "crates/tollgate-client/src/runtime.rs";
const CLIENT_SNAPSHOT_MANAGER: &str = "crates/tollgate-client/src/snapshot_manager.rs";
const CLIENT_USAGE_WRITER: &str = "crates/tollgate-client/src/usage_writer.rs";
const SERVER_CONFIG: &str = "crates/tollgate-server/src/config.rs";
const SERVER_LIB: &str = "crates/tollgate-server/src/lib.rs";
const SERVER_TRANSPORT: &str = "crates/tollgate-server/src/transport.rs";
const STORE_POSTGRES_LIB: &str = "crates/tollgate-store-postgres/src/lib.rs";
const STORE_MEMORY: &str = "crates/tollgate-store/src/memory.rs";
const STORE_LEASES: &str = "crates/tollgate-store/src/leases.rs";
const EXAMPLE_LIB: &str = "examples/pricing-api/src/lib.rs";

const fn client(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-client",
        target,
        test,
    }
}

const fn admission(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-admission",
        target,
        test,
    }
}

const fn core(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-core",
        target,
        test,
    }
}

const fn axum(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-axum",
        target,
        test,
    }
}

const fn server(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-server",
        target,
        test,
    }
}

const fn store(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-store",
        target,
        test,
    }
}

const fn store_postgres(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "tollgate-store-postgres",
        target,
        test,
    }
}

const fn pricing_api(target: Target, test: &'static str) -> Witness {
    Witness {
        package: "pricing-api",
        target,
        test,
    }
}

/// Every mutant the gate runs.
pub const CATALOG: &[Mutant] = &[
    // ---- Snapshot manager ----
    Mutant {
        id: "snapshot-sweep",
        disables: "the periodic refresh of resolved principals",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "&resolutions.due_for_sweep(),",
        replace: "&[],",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "revocation_reaches_instances_via_refresh"),
            client(Target::Test("snapshot_manager"), "revocation_still_propagates_within_the_refresh_interval"),
            client(Target::Test("snapshot_manager"), "a_status_change_reaches_every_instance_through_refresh"),
            client(Target::Test("snapshot_manager"), "a_failed_pull_keeps_the_held_snapshot_until_it_expires"),
            client(Target::Test("snapshot_manager"), "same_generation_refresh_repairs_a_visible_cache_eviction"),
            client(Target::Test("budget_estimate"), "settled_spend_converges_after_refresh_without_policy_republication"),
            client(Target::Test("budget_estimate"), "refresh_delivers_each_account_its_own_observation"),
            client(Target::Test("budget_estimate"), "failed_and_stale_refreshes_keep_the_newest_observation"),
            client(Target::Test("runtime_orchestration"), "a_refresh_outage_preserves_a_fresh_accounts_manager"),
        ],
    },
    Mutant {
        id: "snapshot-tick-discovery",
        disables: "re-enumeration of principals on each refresh tick",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "                if config.principals.discovers()
                    && discover(",
        replace: "                if false
                    && discover(",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_principal_published_after_start_is_discovered_and_served"),
            client(Target::Test("runtime_orchestration"), "catalogue_removal_withdraws_a_still_fresh_map_entry_and_can_restore_it"),
        ],
    },
    Mutant {
        id: "snapshot-startup-discovery",
        disables: "enumeration before the initial load",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "    if config.principals.discovers()
        && discover(&source",
        replace: "    if false
        && discover(&source",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_discovered_catalogue_larger_than_history_is_refreshed_in_bounded_batches"),
        ],
    },
    Mutant {
        id: "snapshot-initial-retry",
        disables: "retrying a failed initial load, by putting the unanswered read on its own schedule",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "            resolutions.fetch_failed(principal);
            // A push arrived",
        replace: "            // A push arrived",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_failed_initial_load_is_retried_until_the_source_answers"),
            client(Target::Test("snapshot_manager"), "a_held_principal_that_stops_answering_leaves_the_sweep"),
        ],
    },
    Mutant {
        id: "snapshot-initial-retry-backoff",
        disables: "retrying a principal with nothing resolved on the retry backoff",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "None => self.retry_backoff,",
        replace: "None => self.refresh_interval,",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_failed_initial_load_is_retried_until_the_source_answers"),
            client(Target::Test("snapshot_manager"), "retries_are_paced_by_whether_a_snapshot_is_held"),
            client(Target::Test("snapshot_manager"), "a_refused_publication_is_retried_on_the_backoff"),
            client(Target::Lib, "snapshot_manager::tests::an_unanswered_read_is_scheduled_by_what_the_principal_holds"),
        ],
    },
    Mutant {
        id: "snapshot-push",
        disables: "applying pushed updates",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "push = updates.recv(), if !updates_closed =>",
        replace: "push = updates.recv(), if false && !updates_closed =>",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "push_update_propagates_permission_change"),
            client(Target::Test("snapshot_manager"), "unknown_principal_resolves_once_published"),
            client(Target::Test("snapshot_manager"), "a_push_reinstates_an_absent_principal_at_its_own_generation"),
        ],
    },
    Mutant {
        id: "snapshot-push-discovery",
        disables: "discovering a principal from the push that names it",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "                        resolutions.track(push.principal);
",
        replace: "",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_push_discovers_the_principal_it_names"),
            client(Target::Test("runtime_orchestration"), "a_push_only_source_reports_unresolved_principals_without_enumeration"),
        ],
    },
    Mutant {
        id: "snapshot-lag-recovery",
        disables: "refetching after the push stream lagged",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "&source, &slots, &clock, &config, &dropped,",
        replace: "&source, &slots, &clock, &config, &[],",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_lagged_push_stream_refetches_every_tracked_principal"),
        ],
    },
    Mutant {
        id: "snapshot-lag-recovery-filtered",
        disables: "refetching negative resolutions after a lag",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "let mut principals = self.all_tracked();",
        replace: "let mut principals = self.due_for_sweep();",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_lagged_push_stream_refetches_every_tracked_principal"),
            client(Target::Lib, "snapshot_manager::tests::lag_recovery_expedites_retries_and_discards_reads_in_flight"),
        ],
    },
    Mutant {
        id: "snapshot-negative-refetch",
        disables: "the targeted refetch when a negative TTL expires",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: ".due_for_refetch(now, limit)
            .into_iter()",
        replace: ".due_for_refetch(now, 0)
            .into_iter()",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "negative_ttl_retry_is_backed_off_and_recovers_without_push"),
            client(Target::Test("snapshot_manager"), "a_reinstated_principal_comes_back_on_the_revoked_ttl"),
            client(Target::Test("snapshot_manager"), "a_live_principal_that_goes_absent_recovers_on_the_unknown_ttl"),
        ],
    },
    Mutant {
        id: "snapshot-refetch-backoff",
        disables: "backing off a targeted refetch that failed",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "            if !completed.contains(&principal) {
                resolutions.back_off(principal, retry_at);
",
        replace: "            if !completed.contains(&principal) {
                let _unused = (principal, retry_at);
",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "negative_ttl_retry_is_backed_off_and_recovers_without_push"),
            client(Target::Test("snapshot_manager"), "a_refused_answer_is_retried_with_backoff_not_at_source_latency"),
            client(Target::Test("snapshot_manager"), "an_abandoned_fetch_is_throttled_like_a_refusal"),
        ],
    },
    Mutant {
        id: "snapshot-control-wakeup",
        disables: "waking at the next expiry or refetch deadline",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "_ = &mut control_wakeup => {",
        replace: "_ = &mut control_wakeup, if false => {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "readiness_falls_at_expiry_between_refreshes"),
            client(Target::Test("snapshot_manager"), "negative_ttl_retry_is_backed_off_and_recovers_without_push"),
        ],
    },
    Mutant {
        id: "snapshot-sweep-readiness-wake",
        disables: "withdrawing readiness while a refresh is in flight",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "_ = &mut readiness_check => {",
        replace: "_ = &mut readiness_check, if false => {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "readiness_falls_if_refresh_hangs_across_snapshot_expiry"),
        ],
    },
    Mutant {
        id: "snapshot-budget-observation",
        disables: "delivering a refreshed budget observation",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "&& !slots.slot(snapshot.account_id).observe_budget(view)",
        replace: "&& false && !slots.slot(snapshot.account_id).observe_budget(view)",
        witnesses: &[
            client(Target::Test("budget_estimate"), "settled_spend_converges_after_refresh_without_policy_republication"),
            client(Target::Test("budget_estimate"), "refresh_delivers_each_account_its_own_observation"),
        ],
    },
    Mutant {
        id: "snapshot-fetch-timeout",
        disables: "abandoning a hung fetch",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "bound: config.fetch_timeout,",
        replace: "bound: std::time::Duration::from_secs(86_400),",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_hung_fetch_is_abandoned_so_the_sweep_keeps_running"),
            client(Target::Test("snapshot_manager"), "an_abandoned_fetch_is_throttled_like_a_refusal"),
        ],
    },
    Mutant {
        id: "snapshot-enumeration-timeout",
        disables: "abandoning a hung enumeration",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "let enumerate = || tokio::time::timeout(config.enumeration_timeout, source.principals());",
        replace: "let enumerate = || tokio::time::timeout(std::time::Duration::from_secs(86_400), source.principals());",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_hung_enumeration_is_abandoned_so_the_loop_keeps_sweeping"),
        ],
    },
    Mutant {
        id: "snapshot-retry-held-cadence",
        disables: "retrying a held snapshot at the refresh cadence",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "Some(Resolution::Present { .. }) => self.refresh_interval,",
        replace: "Some(Resolution::Present { .. }) => self.retry_backoff,",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "retries_are_paced_by_whether_a_snapshot_is_held"),
            client(Target::Lib, "snapshot_manager::tests::an_unanswered_read_is_scheduled_by_what_the_principal_holds"),
        ],
    },
    Mutant {
        id: "snapshot-retry-wakeup",
        disables: "waking when a scheduled retry comes due",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "wakeup.min(at.saturating_duration_since(Instant::now()))",
        replace: "wakeup.max(at.saturating_duration_since(Instant::now()))",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_failed_initial_load_is_retried_until_the_source_answers"),
            client(Target::Lib, "snapshot_manager::tests::an_unanswered_read_is_scheduled_by_what_the_principal_holds"),
        ],
    },
    Mutant {
        id: "snapshot-beside-concurrency",
        disables: "reading retries and rechecks beside the loop rather than inside it",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "            beside = start_beside(&source, &clock, &config, &mut resolutions, ready, &counters);
",
        replace: "            beside = start_beside(&source, &clock, &config, &mut resolutions, ready, &counters);
            if let Some(batch) = beside.as_mut() {
                batch.fetches.complete().await;
            }
",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_hanging_recheck_does_not_hold_back_the_others"),
        ],
    },
    Mutant {
        id: "snapshot-beside-start",
        disables: "starting the batch of due retries and rechecks",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "beside = start_beside(&source, &clock, &config, &mut resolutions, ready, &counters);",
        replace: "beside = None;",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "negative_ttl_retry_is_backed_off_and_recovers_without_push"),
            client(Target::Test("snapshot_manager"), "a_due_retry_starts_while_pushes_leave_no_idle_moment"),
        ],
    },
    Mutant {
        id: "snapshot-beside-completion",
        disables: "applying the batch running beside the loop when it finishes",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "                    None => std::future::pending().await,
                }
            } => {",
        replace: "                    None => std::future::pending().await,
                }
            }, if false => {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_failed_initial_load_is_retried_until_the_source_answers"),
            client(Target::Test("snapshot_manager"), "negative_ttl_retry_is_backed_off_and_recovers_without_push"),
            client(Target::Test("snapshot_manager"), "a_newer_push_over_a_negative_answer_is_read_again_not_installed"),
        ],
    },
    Mutant {
        id: "snapshot-sweep-skips-scheduled",
        disables: "leaving a principal on its own schedule out of the full refresh",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: ") && !self.is_beside(**principal)",
        replace: ")",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_held_principal_that_stops_answering_leaves_the_sweep"),
            client(Target::Lib, "snapshot_manager::tests::an_unanswered_read_is_scheduled_by_what_the_principal_holds"),
            client(Target::Lib, "snapshot_manager::tests::an_overtaken_read_no_longer_counts"),
        ],
    },
    Mutant {
        id: "snapshot-push-not-inline",
        disables: "keeping a push from reading a scheduled principal inside the loop",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "if resolutions.is_beside(push.principal) {",
        replace: "if false && resolutions.is_beside(push.principal) {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "pushes_during_an_unresolved_read_apply_on_top_of_its_answer"),
        ],
    },
    Mutant {
        id: "snapshot-held-push",
        disables: "applying the pushes held during a read on top of its answer",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "for push in held.0 {",
        replace: "for push in held.0.into_iter().take(0) {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "pushes_during_an_unresolved_read_apply_on_top_of_its_answer"),
            client(Target::Test("snapshot_manager"), "a_newer_push_over_a_negative_answer_is_read_again_not_installed"),
        ],
    },
    Mutant {
        id: "snapshot-held-push-reread",
        disables: "reading again at once when a newer snapshot is pushed over a negative answer",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "resolutions.back_off(principal, clock.now());",
        replace: "{}",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_newer_push_over_a_negative_answer_is_read_again_not_installed"),
        ],
    },
    Mutant {
        id: "snapshot-push-hurry",
        disables: "bringing a scheduled retry forward on a push",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "            self.hurry(principal);
",
        replace: "",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_push_brings_an_unanswered_principals_retry_forward"),
            client(Target::Lib, "snapshot_manager::tests::a_push_is_held_for_a_read_in_flight_and_otherwise_hurries_a_retry"),
        ],
    },
    Mutant {
        id: "snapshot-failed-read-hurry",
        disables: "retrying at once when a push arrived during a failed read",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "resolutions.hurry(principal);",
        replace: "{}",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_push_during_a_failed_read_retries_at_once"),
        ],
    },
    Mutant {
        id: "snapshot-retry-settled",
        disables: "ending the retry once the source answers",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "resolutions.answered(principal);",
        replace: "{}",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_push_during_a_failed_read_retries_at_once"),
            client(Target::Test("snapshot_manager"), "pushes_during_an_unresolved_read_apply_on_top_of_its_answer"),
        ],
    },
    Mutant {
        id: "snapshot-negative-owes-no-retry",
        disables: "ending the retry of a principal recorded negative",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "            self.answered(principal);
        }
        if let Some(previous)",
        replace: "        }
        if let Some(previous)",
        witnesses: &[
            client(Target::Lib, "snapshot_manager::tests::untracked_and_negative_principals_owe_no_retry"),
        ],
    },
    Mutant {
        id: "snapshot-untracked-retry",
        disables: "dropping the retry and read of a principal that leaves the catalogue",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "            self.answered(principal);
            self.reading.remove(&principal);
",
        replace: "",
        witnesses: &[
            client(Target::Lib, "snapshot_manager::tests::untracked_and_negative_principals_owe_no_retry"),
        ],
    },
    Mutant {
        id: "snapshot-overtaken-read",
        disables: "discarding a read once a newer resolution is recorded",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "        self.reading.remove(&principal);
        if matches!",
        replace: "        if matches!",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_push_overtakes_a_retry_of_a_held_principal"),
            client(Target::Lib, "snapshot_manager::tests::an_overtaken_read_no_longer_counts"),
        ],
    },
    Mutant {
        id: "snapshot-lag-discards-reads",
        disables: "discarding reads in flight when the push stream lagged",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "self.reading.clear();",
        replace: "",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "lag_recovery_discards_a_read_already_in_flight"),
            client(Target::Lib, "snapshot_manager::tests::lag_recovery_expedites_retries_and_discards_reads_in_flight"),
        ],
    },
    Mutant {
        id: "snapshot-lag-hurry",
        disables: "bringing every retry forward after a lag",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "self.schedule_retry(principal, now);",
        replace: "let _unused = (principal, now);",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "lag_recovery_retries_an_unanswered_principal_at_once"),
            client(Target::Lib, "snapshot_manager::tests::lag_recovery_expedites_retries_and_discards_reads_in_flight"),
        ],
    },
    Mutant {
        id: "snapshot-lag-not-inline",
        disables: "leaving scheduled principals out of the refetch lag recovery waits for",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "principals.retain(|principal| !self.retries.contains_key(principal));",
        replace: "principals.retain(|_| true);",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "lag_recovery_does_not_wait_for_an_unanswered_principal"),
            client(Target::Lib, "snapshot_manager::tests::lag_recovery_expedites_retries_and_discards_reads_in_flight"),
        ],
    },
    Mutant {
        id: "snapshot-refused-publication-retry",
        disables: "scheduling a retry after a refused publication",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "                self.fetch_failed(principal);
",
        replace: "",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_refused_publication_is_retried_on_the_backoff"),
        ],
    },
    Mutant {
        id: "snapshot-refused-reservation-retry",
        disables: "scheduling a retry after a refused reservation",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "                resolutions.fetch_failed(principal);
                resolutions.back_off(principal, retry_at);
",
        replace: "                resolutions.back_off(principal, retry_at);
",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_refused_reservation_is_retried_on_the_backoff"),
        ],
    },
    // ---- Lease manager ----
    Mutant {
        id: "lease-poll-tick",
        disables: "the periodic refill pass",
        file: CLIENT_LEASE_MANAGER,
        find: "            _ = tick.tick() => {}
",
        replace: "            _ = tick.tick(), if false => {}
",
        witnesses: &[
            client(Target::Test("runtime"), "refill_installs_lease_on_cold_start"),
            client(Target::Test("runtime"), "expired_slot_fails_closed_then_recovers"),
        ],
    },
    Mutant {
        id: "lease-refill-doorbell",
        disables: "refilling on the debit that crosses low water",
        file: CLIENT_LEASE_MANAGER,
        find: "() = refill.rung() => {}",
        replace: "() = refill.rung(), if false => {}",
        witnesses: &[
            client(Target::Test("runtime"), "refill_begins_on_the_crossing_debit_not_the_next_tick"),
            client(Target::Test("runtime"), "a_burst_across_a_rotation_never_denies_a_funded_account"),
        ],
    },
    Mutant {
        id: "lease-window-rotation",
        disables: "rotating a lease whose usability window closed",
        file: CLIENT_LEASE_MANAGER,
        find: "Some(lease) if now >= lease.usable_until() => {",
        replace: "Some(lease) if false && now >= lease.usable_until() => {",
        witnesses: &[
            client(Target::Test("runtime"), "usability_window_rollover_returns_unspent_capacity"),
            client(Target::Test("runtime"), "expired_slot_fails_closed_then_recovers"),
        ],
    },
    Mutant {
        id: "lease-consolidation",
        disables: "consolidating a lease that refused work",
        file: CLIENT_LEASE_MANAGER,
        find: "                        refusal_answered = Some(at);
                        Rotation::Consolidate",
        replace: "                        refusal_answered = Some(at);
                        Rotation::Acquire",
        witnesses: &[
            client(Target::Test("runtime"), "a_refused_lease_consolidates_rather_than_stranding_the_tail"),
            client(Target::Test("runtime"), "a_shrinking_policy_funds_a_quote_above_half_the_balance"),
        ],
    },
    Mutant {
        id: "lease-release-retry-error",
        disables: "retrying a release the store failed",
        file: CLIENT_LEASE_MANAGER,
        find: r#"                    tracing::warn!(lease = %lease_id, %error, "release failed; retrying next tick");
                    retry.push(lease);"#,
        replace: r#"                    tracing::warn!(lease = %lease_id, %error, "release failed; retrying next tick");"#,
        witnesses: &[
            client(Target::Test("runtime"), "a_failed_release_is_retried_while_the_manager_runs"),
            client(Target::Lib, "lease_manager::tests::storage_failure_does_not_skip_the_next_parked_lease"),
        ],
    },
    Mutant {
        id: "lease-release-retry-timeout",
        disables: "retrying a release that timed out",
        file: CLIENT_LEASE_MANAGER,
        find: r#"                tracing::debug!(lease = %lease_id, "release timed out; retrying next tick");
                retry.push(lease);"#,
        replace: r#"                tracing::debug!(lease = %lease_id, "release timed out; retrying next tick");"#,
        witnesses: &[
            client(Target::Test("runtime"), "a_failed_release_is_retried_while_the_manager_runs"),
            client(Target::Lib, "lease_manager::tests::hung_release_times_out_and_reparks"),
        ],
    },
    Mutant {
        id: "lease-release-retry-busy",
        disables: "keeping a lease parked while a request holds it",
        file: CLIENT_LEASE_MANAGER,
        find: "            retry.push(lease);
            continue;
        };
        let grant = lease.grant();",
        replace: "            continue;
        };
        let grant = lease.grant();",
        witnesses: &[
            client(Target::Lib, "lease_manager::tests::unquiesced_lease_is_never_released"),
        ],
    },
    Mutant {
        id: "lease-shutdown-quiesced-first",
        disables: "releasing every quiesced lease before waiting for a held one",
        file: CLIENT_LEASE_MANAGER,
        find: "            return Some((waiting.remove(index), quiesced));
        }",
        replace: "            return Some((waiting.remove(index), quiesced));
        }
        tokio::time::sleep_until(deadline).await;",
        witnesses: &[
            client(Target::Test("runtime"), "shutdown_returns_every_lease_no_request_holds"),
        ],
    },
    Mutant {
        id: "lease-quiescence",
        disables: "waiting for every handle before reading a lease for settlement",
        file: CORE_LEASE,
        find: "if Arc::strong_count(view) != 1 || !view.is_only_local_view() {",
        replace: "if Arc::strong_count(view) != 1 && !view.is_only_local_view() {",
        witnesses: &[
            core(Target::Lib, "lease::tests::quiescence_waits_for_every_handle_and_is_exact"),
        ],
    },
    Mutant {
        id: "snapshot-push-read-beside",
        disables: "reading a principal a push named",
        file: CLIENT_SNAPSHOT_MANAGER,
        find: "resolutions.read_beside(push.principal);",
        replace: "",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_push_discovers_the_principal_it_names"),
        ],
    },
    Mutant {
        id: "admission-occupancy-outlives",
        disables: "releasing occupancy after the funding and the usage slot",
        file: ADMISSION_ENGINE,
        find: "            mut concurrency,
            funding,
            slot,",
        replace: "            funding,
            slot,
            mut concurrency,",
        witnesses: &[
            admission(Target::Lib, "engine::tests::occupancy_outlives_the_slot_however_an_admission_ends"),
        ],
    },
    Mutant {
        id: "memory-key-record-first",
        disables: "judging a key record before asking the ledger",
        file: STORE_MEMORY,
        find: "        require_verifiable(&record)?;
        // One guard",
        replace: "        // One guard",
        witnesses: &[
            store(Target::Test("store_suite"), "a_principal_its_digest_does_not_name_is_refused_at_issuance"),
        ],
    },
    Mutant {
        id: "lease-consolidation-pacing",
        disables: "pacing consolidations to one per poll interval",
        file: CLIENT_LEASE_MANAGER,
        find: ".is_some_and(|last| at.duration_since(last) < config.poll_interval)",
        replace: ".is_some_and(|_| false)",
        witnesses: &[
            client(Target::Test("runtime"), "consolidation_is_paced_and_never_stops"),
        ],
    },
    Mutant {
        id: "server-first-load-requires-google",
        disables: "refusing a first load while no signing key has been fetched",
        file: SERVER_CONFIG,
        find: "None if self.digest.is_none() => {",
        replace: "None if false => {",
        witnesses: &[
            server(Target::Lib, "config::tests::initial_signing_key_failure_preserves_the_dependency_error"),
        ],
    },
    Mutant {
        id: "server-reload-without-google",
        disables: "reloading while no signing key has been fetched",
        file: SERVER_CONFIG,
        find: "Err(error) if self.digest.is_none() => return Err(error),",
        replace: "Err(error) if { true } => return Err(error),",
        witnesses: &[
            server(Target::Lib, "config::tests::a_key_outage_never_holds_back_a_reload"),
        ],
    },
    Mutant {
        id: "postgres-creation-restamp",
        disables: "restamping a snapshot stored ahead of its account",
        file: STORE_POSTGRES_LIB,
        find: r#"("{status}", config.status.as_str()),"#,
        replace: r#"("{status}", "Active"),"#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "creating_an_account_restamps_a_snapshot_already_stored_for_it"),
        ],
    },
    Mutant {
        id: "admission-limits-order",
        disables: "ordering account limits by their revision",
        file: ADMISSION_STATE,
        find: "match (self.revision, installed.revision) {",
        replace: "match (0_u32, 0_u32) {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "a_changed_account_limit_binds_running_and_restarted_instances_alike"),
        ],
    },
    Mutant {
        id: "memory-limits-mismatch",
        disables: "refusing a publication that changes account limits",
        file: STORE_MEMORY,
        find: "Some(ledger) if ledger != submitted => {",
        replace: "Some(ledger) if false && ledger != submitted => {",
        witnesses: &[
            store(Target::Test("store_suite"), "the_first_publication_sets_an_accounts_limits"),
        ],
    },
    Mutant {
        id: "postgres-limits-mismatch",
        disables: "refusing a publication that changes account limits",
        file: STORE_POSTGRES_LIB,
        find: "Some(ledger) if ledger != submitted => {",
        replace: "Some(ledger) if false && ledger != submitted => {",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "the_first_publication_sets_an_accounts_limits"),
        ],
    },
    Mutant {
        id: "postgres-limits-adoption",
        disables: "adopting limits for accounts that hold none",
        file: STORE_POSTGRES_LIB,
        find: "        store.adopt_unset_account_limits().await?;
",
        replace: "",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "connecting_adopts_the_newest_snapshots_limits_for_an_account_with_none"),
        ],
    },
    Mutant {
        id: "lease-acquire-timeout",
        disables: "abandoning a hung acquire",
        file: CLIENT_LEASE_MANAGER,
        find: "        let acquire = tokio::time::timeout(
            config.store_call_timeout,",
        replace: "        let acquire = tokio::time::timeout(
            std::time::Duration::from_secs(86_400),",
        witnesses: &[
            client(Target::Test("runtime"), "a_hung_acquire_is_counted_as_a_timeout_not_a_refusal"),
        ],
    },
    Mutant {
        id: "lease-consolidate-timeout",
        disables: "abandoning a hung consolidation",
        file: CLIENT_LEASE_MANAGER,
        find: "    let call = tokio::time::timeout(
        config.store_call_timeout,
        allocator.consolidate(",
        replace: "    let call = tokio::time::timeout(
        std::time::Duration::from_secs(86_400),
        allocator.consolidate(",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "ambiguous_consolidations_remain_visible_after_a_clean_shutdown"),
        ],
    },
    Mutant {
        id: "lease-release-pass-bound",
        disables: "bounding a release pass against a hung store",
        file: CLIENT_LEASE_MANAGER,
        find: "let call_deadline = deadline.min(tokio::time::Instant::now() + config.store_call_timeout);
        let call = tokio::time::timeout_at(",
        replace: "let call_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(86_400);
        let call = tokio::time::timeout_at(",
        witnesses: &[
            client(Target::Test("runtime"), "a_refill_does_not_wait_behind_the_release_pass"),
            client(Target::Lib, "lease_manager::tests::a_release_pass_costs_one_budget_whatever_the_parked_count"),
        ],
    },
    // ---- Usage writer ----
    Mutant {
        id: "usage-flush-interval",
        disables: "flushing a partial batch on the interval",
        file: CLIENT_USAGE_WRITER,
        find: "() = &mut deadline => true,",
        replace: "() = &mut deadline, if false => true,",
        witnesses: &[
            client(Target::Test("runtime"), "writer_retries_through_outage_without_losing_events"),
            client(Target::Lib, "usage_writer::lane_tests::a_partial_batch_waits_for_the_tick"),
        ],
    },
    Mutant {
        id: "usage-doorbell",
        disables: "draining a full batch before the interval",
        file: CLIENT_USAGE_WRITER,
        find: "() = lanes.queue.doorbell.rung() => false,",
        replace: "() = lanes.queue.doorbell.rung(), if false => false,",
        witnesses: &[
            client(Target::Lib, "usage_writer::lane_tests::a_full_batch_is_delivered_before_the_tick"),
        ],
    },
    Mutant {
        id: "usage-drain-timeout",
        disables: "attempting again after the drain's call times out",
        file: CLIENT_USAGE_WRITER,
        find: "_ if attempt < FINAL_FLUSH_ATTEMPTS => {",
        replace: "Err(_) => break, _ if attempt < FINAL_FLUSH_ATTEMPTS => {",
        witnesses: &[
            client(Target::Lib, "usage_writer::lane_tests::the_drain_retries_a_call_that_timed_out"),
        ],
    },
    Mutant {
        id: "usage-drain-refusal",
        disables: "giving up on a refused batch during the drain",
        file: CLIENT_USAGE_WRITER,
        find: "Ok(Err(refused)) if !refused.is_retryable() => break,",
        replace: "Ok(Err(refused)) if false && !refused.is_retryable() => break,",
        witnesses: &[
            client(Target::Lib, "usage_writer::lane_tests::the_drain_offers_a_refused_batch_once"),
        ],
    },
    Mutant {
        id: "lease-acquire-stamp",
        disables: "stamping a refill's acquire when it is made",
        file: CLIENT_LEASE_MANAGER,
        find: "                config.lease_ttl,
                clock.now(),
            ),
        );",
        replace: "                config.lease_ttl,
                now,
            ),
        );",
        witnesses: &[
            client(Target::Test("runtime"), "an_acquire_is_stamped_when_it_is_made"),
        ],
    },
    Mutant {
        id: "http-usage-refusal",
        disables: "keeping a batch the control plane did not judge",
        file: CLIENT_HTTP,
        find: "&& problem.is_some_and(|problem| USAGE_BATCH_REFUSALS.contains(&problem.code.as_str()));",
        replace: "&& (problem.is_none() || problem.is_some());",
        witnesses: &[
            server(Target::Test("loopback"), "an_intermediarys_refusal_leaves_usage_to_be_retried"),
        ],
    },
    Mutant {
        id: "usage-retry",
        disables: "retrying a batch the sink could not take",
        file: CLIENT_USAGE_WRITER,
        find: "Ok(Err(refused)) if !refused.is_retryable() => {",
        replace: "Ok(Err(refused)) if { true } => {",
        witnesses: &[
            client(Target::Test("runtime"), "writer_retries_through_outage_without_losing_events"),
            client(Target::Test("runtime"), "shutdown_after_recovery_delivers_everything"),
        ],
    },
    Mutant {
        id: "usage-refused-drop",
        disables: "dropping a batch the sink will always refuse",
        file: CLIENT_USAGE_WRITER,
        find: "Ok(Err(refused)) if !refused.is_retryable() => {",
        replace: "Ok(Err(refused)) if false && !refused.is_retryable() => {",
        witnesses: &[
            client(Target::Test("runtime"), "a_refused_batch_is_counted_lost_rather_than_retried_forever"),
        ],
    },
    Mutant {
        id: "usage-retry-backoff",
        disables: "waiting between retries",
        file: CLIENT_USAGE_WRITER,
        find: "_ = tokio::time::sleep(config.retry_backoff) => {}",
        replace: "_ = tokio::time::sleep(std::time::Duration::from_millis(1)) => {}",
        witnesses: &[
            client(Target::Test("runtime"), "a_failing_sink_is_retried_once_per_backoff"),
        ],
    },
    Mutant {
        id: "usage-ingest-timeout",
        disables: "abandoning a hung ingest while running",
        file: CLIENT_USAGE_WRITER,
        find: "tokio::time::timeout(config.ingest_timeout, deliver(&**sink, batch, now));",
        replace: "tokio::time::timeout(std::time::Duration::from_secs(86_400), deliver(&**sink, batch, now));",
        witnesses: &[
            client(Target::Test("runtime"), "a_hung_ingest_is_abandoned_and_delivered_while_the_writer_runs"),
        ],
    },
    Mutant {
        id: "usage-deferred-retry",
        disables: "retrying a deferred account while the writer runs",
        file: CLIENT_USAGE_WRITER,
        find: "        self.finish(writer).await;
        std::future::pending().await",
        replace: "        if false {
            self.finish(writer).await;
        }
        std::future::pending().await",
        witnesses: &[
            client(Target::Test("usage_deferral"), "a_held_account_delays_no_other_accounts_billing"),
            client(Target::Test("usage_deferral"), "held_accounts_are_retried_while_a_fresh_batch_waits"),
            client(Target::Test("usage_deferral"), "a_hung_retry_is_abandoned_and_the_account_retried"),
        ],
    },
    Mutant {
        id: "usage-deferred-backoff",
        disables: "waiting between retries of a deferred account",
        file: CLIENT_USAGE_WRITER,
        find: "backlog.due = tokio::time::Instant::now() + writer.config.retry_backoff;",
        replace: "backlog.due = tokio::time::Instant::now() + std::time::Duration::from_millis(1);",
        witnesses: &[
            client(Target::Test("usage_deferral"), "a_held_account_is_retried_alone_once_per_backoff"),
        ],
    },
    Mutant {
        id: "usage-deferred-diversion",
        disables: "keeping a deferred account's later events out of fresh batches",
        file: CLIENT_USAGE_WRITER,
        find: "let Some(backlog) = self.backlogs.get_mut(&event.account_id) else {",
        replace: "let Some(backlog) = self.backlogs.get_mut(&event.account_id).filter(|_| false) else {",
        witnesses: &[
            client(Target::Test("usage_deferral"), "a_held_account_delays_no_other_accounts_billing"),
        ],
    },
    Mutant {
        id: "usage-deferred-bound",
        disables: "leaving the queue to fill once held events reach their bound",
        file: CLIENT_USAGE_WRITER,
        find: "let full = !self.draining && self.events >= self.limit;",
        replace: "let full = false;",
        witnesses: &[
            client(Target::Test("usage_deferral"), "held_events_at_their_bound_leave_the_queue_to_fill_and_shed"),
            client(Target::Test("events"), "deferred_accounts_and_the_held_bound_are_reported_once_per_episode"),
        ],
    },
    Mutant {
        id: "usage-deferred-timeout",
        disables: "abandoning a hung retry of a deferred account",
        file: CLIENT_USAGE_WRITER,
        find: "tokio::time::timeout(timeout, ingest_checked(&*sink, &events, now)).await",
        replace: "tokio::time::timeout(timeout.max(std::time::Duration::from_secs(86_400)), ingest_checked(&*sink, &events, now)).await",
        witnesses: &[
            client(Target::Test("usage_deferral"), "a_hung_retry_is_abandoned_and_the_account_retried"),
        ],
    },
    Mutant {
        id: "usage-deferred-drain",
        disables: "retrying deferred accounts once the final flush has drained the queue",
        file: CLIENT_USAGE_WRITER,
        find: "timeout_at(deadline, held.finish(writer))",
        replace: "timeout_at(deadline, std::future::ready(()))",
        witnesses: &[
            client(Target::Test("usage_deferral"), "the_final_flush_holds_what_the_sink_defers_until_it_is_free"),
            client(Target::Test("usage_deferral"), "the_drain_retries_a_held_account_without_waiting_out_its_backoff"),
            client(Target::Test("usage_deferral"), "the_drain_gives_a_held_account_three_attempts_then_counts_it_lost"),
        ],
    },
    // ---- Key manager ----
    Mutant {
        id: "key-refresh",
        disables: "the periodic credential projection refresh",
        file: CLIENT_KEY_MANAGER,
        find: "_ = tokio::time::sleep(config.refresh_interval) => {},",
        replace: "_ = std::future::pending::<()>() => {},",
        witnesses: &[
            client(Target::Test("key_lifecycle"), "a_minted_credential_verifies_until_it_is_revoked"),
            client(Target::Test("key_lifecycle"), "a_credentials_own_expiry_travels_to_the_verifier"),
            client(Target::Test("key_lifecycle"), "rotation_keeps_both_credentials_live_until_the_old_one_is_retired"),
            client(Target::Test("key_manager"), "an_outage_never_extends_projection_validity_and_recovery_replaces_it"),
        ],
    },
    Mutant {
        id: "key-call-timeout",
        disables: "abandoning a hung key page or pass",
        file: CLIENT_KEY_MANAGER,
        find: "let call_deadline = deadline.min(Instant::now() + config.fetch_timeout);",
        replace: "let call_deadline = Instant::now() + std::time::Duration::from_secs(86_400);",
        witnesses: &[
            client(Target::Test("key_manager"), "hung_fetches_timeout_retry_and_shutdown_interrupts_the_pending_read"),
            client(Target::Test("key_manager"), "per_call_progress_does_not_reset_the_pass_deadline"),
        ],
    },
    Mutant {
        id: "key-revision-restart",
        disables: "restarting a pass whose revision moved",
        file: CLIENT_KEY_MANAGER,
        find: "            records.clear();
            revision = None;
            after = None;
",
        replace: r#"            return Err("revision-conflict");
"#,
        witnesses: &[
            client(Target::Test("key_manager"), "revision_change_restarts_from_the_beginning_instead_of_omitting_a_new_key"),
        ],
    },
    // ---- Period roller ----
    Mutant {
        id: "roller-poll",
        disables: "the periodic rollover pass",
        file: CLIENT_PERIOD_ROLLER,
        find: "() = tokio::time::sleep(config.poll_interval) => {}",
        replace: "() = std::future::pending::<()>() => {}",
        witnesses: &[
            client(Target::Test("period_roller"), "failure_preserves_confirmed_progress_and_waits_before_retrying"),
            client(Target::Test("period_roller"), "a_hung_call_times_out_and_the_next_pass_recovers"),
            client(Target::Test("period_roller"), "the_exact_boundary_renews_one_allowance_and_preserves_topups"),
        ],
    },
    Mutant {
        id: "roller-fresh-cutoff",
        disables: "reading the clock for each pass",
        file: CLIENT_PERIOD_ROLLER,
        find: "    while !*stopping.borrow() {
        let cutoff = clock.now();",
        replace: "    let frozen = clock.now();
    while !*stopping.borrow() {
        let cutoff = frozen;",
        witnesses: &[
            client(Target::Test("period_roller"), "the_exact_boundary_renews_one_allowance_and_preserves_topups"),
        ],
    },
    Mutant {
        id: "roller-backlog-drain",
        disables: "draining saturated batches in one pass",
        file: CLIENT_PERIOD_ROLLER,
        find: "if !batch.is_saturated() {",
        replace: "if true || !batch.is_saturated() {",
        witnesses: &[
            client(Target::Test("period_roller"), "startup_drains_saturated_batches_without_waiting_for_a_tick"),
        ],
    },
    Mutant {
        id: "roller-call-timeout",
        disables: "abandoning a hung rollover call",
        file: CLIENT_PERIOD_ROLLER,
        find: "let call_deadline = (now + config.call_timeout).min(deadline);",
        replace: "let call_deadline = now + std::time::Duration::from_secs(86_400);",
        witnesses: &[
            client(Target::Test("period_roller"), "a_hung_call_times_out_and_the_next_pass_recovers"),
            client(Target::Test("period_roller"), "a_pass_deadline_can_interrupt_a_call_before_its_own_timeout"),
        ],
    },
    // ---- Instance runtime ----
    Mutant {
        id: "runtime-binding-changes",
        disables: "waking when account bindings change",
        file: CLIENT_RUNTIME,
        find: "changed = changes.changed() => {",
        replace: "changed = changes.changed(), if false => {",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "a_discovered_account_is_funded_without_restarting_the_instance"),
            client(Target::Test("runtime_orchestration"), "suspension_retires_funding_and_reinstatement_starts_it_again"),
        ],
    },
    Mutant {
        id: "runtime-expiry-wake",
        disables: "waking when an account's freshness expires",
        file: CLIENT_RUNTIME,
        find: "let wake = [expiry, timer]",
        replace: "let wake = [expiry.filter(|_| false), timer]",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "freshness_expiry_retires_a_manager_without_another_snapshot_notification"),
        ],
    },
    Mutant {
        id: "runtime-timers",
        disables: "acting on linger and restart timers",
        file: CLIENT_RUNTIME,
        find: "let timer = supervisor.timers.first().map(|(at, _)| *at);",
        replace: "let timer: Option<Instant> = None;",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "repeated_inactive_publications_do_not_extend_the_initial_linger"),
            client(Target::Test("runtime_orchestration"), "a_dead_manager_is_joined_then_restarted_with_backoff"),
        ],
    },
    Mutant {
        id: "runtime-manager-restart",
        disables: "restarting a dead lease manager",
        file: CLIENT_RUNTIME,
        find: "let retry = restart && !faulted && self.accounts[&account].desired;",
        replace: "let retry = false && restart && !faulted && self.accounts[&account].desired;",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "a_dead_manager_is_joined_then_restarted_with_backoff"),
        ],
    },
    Mutant {
        id: "runtime-restart-backoff",
        disables: "backing off before a restart",
        file: CLIENT_RUNTIME,
        find: "self.arm(account, self.config.manager_restart_backoff);",
        replace: "self.arm(account, Duration::ZERO);",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "a_dead_manager_is_joined_then_restarted_with_backoff"),
        ],
    },
    Mutant {
        id: "runtime-idle-linger",
        disables: "retiring an account after its idle linger",
        file: CLIENT_RUNTIME,
        find: "self.arm(account, self.config.idle_account_linger);",
        replace: "self.arm(account, Duration::from_secs(86_400));",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "reactivation_during_linger_reuses_the_manager_and_later_reactivation_releases_then_refills"),
            client(Target::Test("runtime_orchestration"), "repeated_inactive_publications_do_not_extend_the_initial_linger"),
        ],
    },
    Mutant {
        id: "runtime-cleanup-join",
        disables: "observing a retired manager's exit",
        file: CLIENT_RUNTIME,
        find: "exit = supervisor.cleanup.join_next(), if !supervisor.cleanup.is_empty() => {",
        replace: "exit = supervisor.cleanup.join_next(), if false => {",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "reactivation_during_release_waits_for_the_old_manager_before_reporting_managed"),
            client(Target::Test("runtime_orchestration"), "a_dead_manager_is_joined_then_restarted_with_backoff"),
        ],
    },
    Mutant {
        id: "runtime-manager-monitor",
        disables: "watching each manager's health",
        file: CLIENT_RUNTIME,
        find: "notice = supervisor.monitors.join_next_with_id(), if !supervisor.monitors.is_empty() => {",
        replace: "notice = supervisor.monitors.join_next_with_id(), if false => {",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "a_dead_manager_is_joined_then_restarted_with_backoff"),
            client(Target::Test("runtime_orchestration"), "an_accounting_integrity_fault_stops_the_instance_without_restart"),
        ],
    },
    Mutant {
        id: "runtime-snapshot-death",
        disables: "stopping when the snapshot task dies",
        file: CLIENT_RUNTIME,
        find: "() = async { while ready.changed().await.is_ok() {} } => {",
        replace: "() = async { while ready.changed().await.is_ok() {} }, if false => {",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "a_dead_snapshot_task_stops_the_runtime"),
        ],
    },
    Mutant {
        id: "runtime-writer-death",
        disables: "stopping when the usage writer dies",
        file: CLIENT_RUNTIME,
        find: "() = shared.recorder.closed() => {",
        replace: "() = shared.recorder.closed(), if false => {",
        witnesses: &[
            client(Target::Test("runtime_orchestration"), "a_dead_usage_writer_stops_the_runtime_and_releases_its_leases"),
        ],
    },
    // ---- Control-plane client identity ----
    Mutant {
        id: "identity-metadata-refresh",
        disables: "replacing a cached identity token at its deadline",
        file: CLIENT_HTTP_SECURITY,
        find: "&& now < *until
",
        replace: "&& (now < *until || true)
",
        witnesses: &[
            client(Target::Lib, "http_security::tests::google_metadata_cache_refreshes_at_its_exact_deadline_and_never_caches_failure"),
        ],
    },
    // ---- Server maintenance ----
    Mutant {
        id: "server-maintenance-tick",
        disables: "every maintenance pass after the first",
        file: SERVER_LIB,
        find: "    loop {
        tick.tick().await;",
        replace: "    tick.tick().await;
    let mut first = true;
    loop {
        if !std::mem::take(&mut first) {
            std::future::pending::<()>().await;
        }",
        witnesses: &[
            server(Target::Test("sweep"), "the_server_reclaims_expired_leases_on_its_interval"),
            server(Target::Test("sweep"), "work_that_falls_due_while_the_server_runs_is_done_by_a_later_tick"),
        ],
    },
    Mutant {
        id: "server-fresh-cutoff",
        disables: "reading the clock for each pass",
        file: SERVER_LIB,
        find: "        let now = clock.now();
        let mut progress = Progress::default();",
        replace: "        static HELD: std::sync::OnceLock<jiff::Timestamp> = std::sync::OnceLock::new();
        let now = *HELD.get_or_init(|| clock.now());
        let mut progress = Progress::default();",
        witnesses: &[
            server(Target::Test("sweep"), "work_that_falls_due_while_the_server_runs_is_done_by_a_later_tick"),
        ],
    },
    Mutant {
        id: "server-rollover-pass",
        disables: "the rollover pass",
        file: SERVER_LIB,
        find: "        if roll_due_periods(store.as_ref(), now, &mut health)
            .await
            .is_break()",
        replace: "        if false
            && roll_due_periods(store.as_ref(), now, &mut health)
                .await
                .is_break()",
        witnesses: &[
            server(Target::Test("sweep"), "the_server_rolls_due_budget_periods_on_its_interval"),
        ],
    },
    Mutant {
        id: "server-reclaim-backlog",
        disables: "draining saturated reclaim batches",
        file: SERVER_LIB,
        find: "                    if !batch.is_saturated() {
                        break Ok(());",
        replace: "                    if true {
                        break Ok(());",
        witnesses: &[
            server(Target::Test("sweep"), "one_scheduled_sweep_drains_every_saturated_batch"),
        ],
    },
    Mutant {
        id: "server-rollover-backlog",
        disables: "draining saturated rollover batches",
        file: SERVER_LIB,
        find: "                if !batch.is_saturated() {
                    (refused, refused_truncated) =",
        replace: "                if true {
                    (refused, refused_truncated) =",
        witnesses: &[
            server(Target::Test("sweep"), "a_tick_reports_the_accounts_it_had_to_defer"),
        ],
    },
    Mutant {
        id: "server-maintenance-death",
        disables: "stopping the server when maintenance dies",
        file: SERVER_LIB,
        find: "result = &mut sweeper.join => {",
        replace: "result = &mut sweeper.join, if false => {",
        witnesses: &[
            server(Target::Test("sweep"), "a_panicked_maintenance_call_stops_the_server_with_a_safe_error"),
        ],
    },
    // ---- Server security and transport ----
    Mutant {
        id: "security-reload-period",
        disables: "the periodic security reload",
        file: SERVER_CONFIG,
        find: "tokio::time::sleep(Duration::from_secs(5)).await;",
        replace: "std::future::pending::<()>().await;",
        witnesses: &[
            server(Target::Test("security_config"), "the_reloader_applies_file_changes_and_recovers_from_a_broken_manifest"),
        ],
    },
    Mutant {
        id: "security-reload-apply",
        disables: "installing what the reloader loads",
        file: SERVER_CONFIG,
        find: "Ok(Some(loaded)) => match loader.install(loaded, &security) {",
        replace: "Ok(Some(loaded)) => match { drop(loaded); Ok::<(), SecurityError>(()) } {",
        witnesses: &[
            server(Target::Test("security_config"), "the_reloader_applies_file_changes_and_recovers_from_a_broken_manifest"),
        ],
    },
    Mutant {
        id: "security-key-refresh",
        disables: "refreshing signing keys when they are due",
        file: SERVER_CONFIG,
        find: "if tokio::time::Instant::now() >= self.next_key_attempt {",
        replace: "if self.keys.is_none() {",
        witnesses: &[
            server(Target::Lib, "config::tests::signing_key_refresh_honors_success_cadence_and_failure_backoff"),
            server(Target::Lib, "config::tests::failed_key_refresh_never_extends_verified_identity_validity"),
        ],
    },
    Mutant {
        id: "security-key-backoff",
        disables: "backing off after a failed signing-key fetch",
        file: SERVER_CONFIG,
        find: "self.next_key_attempt = tokio::time::Instant::now() + Duration::from_secs(300);",
        replace: "self.next_key_attempt = tokio::time::Instant::now();",
        witnesses: &[
            server(Target::Lib, "config::tests::signing_key_refresh_honors_success_cadence_and_failure_backoff"),
        ],
    },
    Mutant {
        id: "server-handshake-timeout",
        disables: "abandoning a stalled TLS handshake",
        file: SERVER_TRANSPORT,
        find: "let timeout = tls.handshake_timeout;",
        replace: "let timeout = Duration::from_secs(86_400);",
        witnesses: &[
            server(Target::Lib, "transport::tests::pending_tls_handshakes_are_bounded_expire_and_drop_with_the_listener"),
        ],
    },
    // ---- Store pushes: memory ----
    Mutant {
        id: "memory-push-publish",
        disables: "pushing a publication",
        file: STORE_MEMORY,
        find: "                snapshot_audit(inner.snapshots.get(&principal)),
            )
        };
        if let Some(snapshot) = published {",
        replace: "                snapshot_audit(inner.snapshots.get(&principal)),
            )
        };
        if let Some(snapshot) = published.filter(|_| false) {",
        witnesses: &[
            store(Target::Test("store_suite"), "snapshot_publish_fetch_and_push"),
        ],
    },
    Mutant {
        id: "memory-push-publish-inherent",
        disables: "pushing a publication made through the inherent helper",
        file: STORE_MEMORY,
        find: "                .operators()?
        };
        if let Some(snapshot) = published {",
        replace: "                .operators()?
        };
        if let Some(snapshot) = published.filter(|_| false) {",
        witnesses: &[
            client(Target::Test("snapshot_manager"), "push_update_propagates_permission_change"),
            client(Target::Test("snapshot_manager"), "unknown_principal_resolves_once_published"),
        ],
    },
    Mutant {
        id: "memory-push-removal",
        disables: "pushing a removal",
        file: STORE_MEMORY,
        find: "        if receipt.before != receipt.after
            && let AdminState::Snapshot { generation, .. } = receipt.after
",
        replace: "        if false
            && let AdminState::Snapshot { generation, .. } = receipt.after
",
        witnesses: &[
            store(Target::Test("store_suite"), "snapshot_publish_fetch_and_push"),
        ],
    },
    Mutant {
        id: "memory-push-key",
        disables: "pushing a key-bound publication",
        file: STORE_MEMORY,
        find: "            (principal, published, before, after)
        };
        if let Some(snapshot) = published {",
        replace: "            (principal, published, before, after)
        };
        if let Some(snapshot) = published.filter(|_| false) {",
        witnesses: &[
            store(Target::Test("credential_activity"), "key_bound_publication_resolves_the_principal_in_the_store"),
        ],
    },
    Mutant {
        id: "memory-push-status",
        disables: "pushing a status change",
        file: STORE_MEMORY,
        find: r#""status change emitted more pushes than the channel holds; subscribers will resync"
            );
        }
        let planned_pushes = republished;
        let republished = planned_pushes.len();
        for (principal, snapshot) in planned_pushes {"#,
        replace: r#""status change emitted more pushes than the channel holds; subscribers will resync"
            );
        }
        let planned_pushes = republished;
        let republished = planned_pushes.len();
        for (principal, snapshot) in planned_pushes.into_iter().take(0) {"#,
        witnesses: &[
            store(Target::Test("store_suite"), "a_status_change_pushes_every_republished_principal"),
        ],
    },
    Mutant {
        id: "memory-push-class",
        disables: "pushing a capacity class change",
        file: STORE_MEMORY,
        find: r#"                 subscribers will resync"
            );
        }
        let planned_pushes = republished;
        let republished = planned_pushes.len();
        for (principal, snapshot) in planned_pushes {"#,
        replace: r#"                 subscribers will resync"
            );
        }
        let planned_pushes = republished;
        let republished = planned_pushes.len();
        for (principal, snapshot) in planned_pushes.into_iter().take(0) {"#,
        witnesses: &[
            store(Target::Test("store_suite"), "a_capacity_class_change_pushes_every_republished_principal"),
        ],
    },
    // ---- Store pushes: PostgreSQL ----
    Mutant {
        id: "postgres-push-publish",
        disables: "pushing a publication",
        file: STORE_POSTGRES_LIB,
        find: "let (written, published, before, after) = finish_transaction(tx, result).await?;
        if written {",
        replace: "let (written, published, before, after) = finish_transaction(tx, result).await?;
        if false && written {",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "publish_pushes_to_subscribers_only_when_the_row_changes"),
        ],
    },
    Mutant {
        id: "postgres-push-removal",
        disables: "pushing a removal",
        file: STORE_POSTGRES_LIB,
        find: "        if receipt.before != receipt.after
            && let AdminState::Snapshot { generation, .. } = receipt.after
",
        replace: "        if false
            && let AdminState::Snapshot { generation, .. } = receipt.after
",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "publish_pushes_to_subscribers_only_when_the_row_changes"),
        ],
    },
    Mutant {
        id: "postgres-push-key",
        disables: "pushing a key-bound publication",
        file: STORE_POSTGRES_LIB,
        find: "            finish_transaction(tx, result).await?;
        if written {
            self.push_to_subscribers",
        replace: "            finish_transaction(tx, result).await?;
        if false && written {
            self.push_to_subscribers",
        witnesses: &[
            store_postgres(Target::Test("credential_activity"), "key_bound_publication_resolves_the_principal_in_the_store"),
        ],
    },
    Mutant {
        id: "postgres-push-status",
        disables: "pushing a status change",
        file: STORE_POSTGRES_LIB,
        find: r#""status change emitted more pushes than the channel holds; subscribers will resync"
            );
        }
        for push in pushes {"#,
        replace: r#""status change emitted more pushes than the channel holds; subscribers will resync"
            );
        }
        for push in pushes.into_iter().take(0) {"#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_status_change_pushes_every_republished_principal"),
        ],
    },
    Mutant {
        id: "postgres-push-class",
        disables: "pushing a capacity class change",
        file: STORE_POSTGRES_LIB,
        find: r#"                 subscribers will resync"
            );
        }
        for push in pushes {"#,
        replace: r#"                 subscribers will resync"
            );
        }
        for push in pushes.into_iter().take(0) {"#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_capacity_class_change_pushes_every_republished_principal"),
        ],
    },
    // ---- Held rows: PostgreSQL ----
    Mutant {
        id: "postgres-reclaim-queue",
        disables: "queueing for an expired lease's held account",
        file: STORE_POSTGRES_LIB,
        find: "        if reclaimed.len() == limit.get() {
            return Ok(());",
        replace: "        if true {
            return Ok(());",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_reclaim_queues_for_an_account_that_other_work_holds"),
            store_postgres(Target::Test("postgres_suite"), "a_reclaim_defers_a_held_account_and_settles_the_others"),
        ],
    },
    Mutant {
        id: "postgres-held-queue-budget",
        disables: "bounding one call's queueing across held accounts",
        file: STORE_POSTGRES_LIB,
        find: "const QUEUE_BUDGET: Duration = Duration::from_secs(3);",
        replace: "const QUEUE_BUDGET: Duration = Duration::from_secs(86_400);",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_reclaim_bounds_its_waiting_across_held_accounts"),
        ],
    },
    Mutant {
        id: "postgres-held-row-bound",
        disables: "ending ingest's wait for a held row",
        file: STORE_POSTGRES_LIB,
        find: "const HELD_ROW_WAIT: Duration = Duration::from_secs(2);",
        replace: "const HELD_ROW_WAIT: Duration = Duration::from_secs(86_400);",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "ingest_gives_up_on_a_held_account_and_records_nothing"),
            store_postgres(Target::Test("postgres_suite"), "ingest_gives_up_on_rows_its_inserts_wait_for"),
        ],
    },
    Mutant {
        id: "postgres-write-bound",
        disables: "bounding the lock waits of a write's transaction",
        file: STORE_POSTGRES_LIB,
        find: "        self.pool.begin_with(AssertSqlSafe(begin)).await",
        replace: "        let _ = begin;
        self.pool.begin().await",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "every_write_gives_up_on_a_held_row_and_changes_nothing"),
        ],
    },
    Mutant {
        id: "postgres-ingest-deferral",
        disables: "recording the free accounts of a batch whose wait ran out",
        file: STORE_POSTGRES_LIB,
        find: "Err(failure) if !failure.gave_up => return Err(failure.error),",
        replace: "Err(failure) if { true } => return Err(failure.error),",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_deferring_ingest_records_the_free_accounts_and_defers_a_held_one"),
            store_postgres(Target::Test("postgres_suite"), "a_deferring_ingest_defers_the_account_of_a_held_lease"),
            store_postgres(Target::Test("postgres_suite"), "the_usage_writer_bills_free_accounts_while_a_row_is_held_and_the_rest_after"),
        ],
    },
    Mutant {
        id: "postgres-queued-crossing-bound",
        disables: "keeping a shorter configured statement timeout on a queued crossing",
        file: STORE_POSTGRES_LIB,
        find: "tighten_timeout_sql!(\"'statement_timeout'\", \"{timeout_ms}\"),
                \"; \",
                cross_periods!(",
        replace: "\"SET LOCAL statement_timeout = {timeout_ms}\",
                \"; \",
                cross_periods!(",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_configured_statement_timeout_defers_the_account_too"),
        ],
    },
    Mutant {
        id: "postgres-queued-billing-close-bound",
        disables: "keeping a shorter configured statement timeout on a queued billing-period close",
        file: STORE_POSTGRES_LIB,
        find: "tighten_timeout_sql!(\"'statement_timeout'\", \"{timeout_ms}\"),
                \"; \",
                close_billing_periods!(",
        replace: "\"SET LOCAL statement_timeout = {timeout_ms}\",
                \"; \",
                close_billing_periods!(",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_configured_statement_timeout_defers_an_ended_billing_period_too"),
        ],
    },
    Mutant {
        id: "postgres-billing-cycle-start-count",
        disables: "recording how many starts the current billing cycle has taken",
        file: STORE_POSTGRES_LIB,
        find: "billing_cycle_allowance = $4, billing_cycle_starts = $5,",
        replace: "billing_cycle_allowance = $4, billing_cycle_starts = LEAST($5, 1),",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_billing_cycle_records_at_most_its_start_limit"),
        ],
    },
    Mutant {
        id: "postgres-billing-cycle-operator-funded",
        disables: "recording that an operator's start funded the current billing cycle",
        file: STORE_POSTGRES_LIB,
        find: "billing_cycle_operator_funded = $6",
        replace: "billing_cycle_operator_funded = ($6 AND FALSE)",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_provisioner_cannot_leave_an_open_cycle_an_operator_funded"),
        ],
    },
    Mutant {
        id: "postgres-rollover-page-bound",
        disables: "bounding the rollover page's wait for a held table",
        file: STORE_POSTGRES_LIB,
        find: "                let mut tx = self.begin_write().await.map_err(storage)?;
                let page",
        replace: "                let mut tx = self.pool.begin().await.map_err(storage)?;
                let page",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "every_write_gives_up_on_a_held_table_and_changes_nothing"),
        ],
    },
    Mutant {
        id: "postgres-held-probe-bound",
        disables: "bounding the held-account probe's wait for a held table",
        file: STORE_POSTGRES_LIB,
        find: "bounded_begin_sql(PROBE_WAIT.as_millis())",
        replace: "bounded_begin_sql(PROBE_WAIT.as_millis() * 0)",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "every_write_gives_up_on_a_held_table_and_changes_nothing"),
        ],
    },
    // ---- Reported failures (#140) ----
    Mutant {
        id: "memory-reported-credit",
        disables: "crediting a reported failure as it is recorded",
        file: STORE_MEMORY,
        find: "report.failures = credit_reported_failures(&mut inner, &accepted, reporter, now);",
        replace: "let _ = (reporter, now);",
        witnesses: &[
            store(Target::Test("store_suite"), "a_reported_failure_is_billed_and_credited_by_the_same_ingest"),
        ],
    },
    Mutant {
        id: "memory-reported-forfeit",
        disables: "declining a reported failure on a reclaimed lease",
        file: STORE_MEMORY,
        find: "let plan = if forfeited {",
        replace: "let plan = if false && forfeited {",
        witnesses: &[
            store(Target::Test("store_suite"), "a_failure_on_a_reclaimed_lease_is_billed_and_left_to_an_operator"),
        ],
    },
    Mutant {
        id: "postgres-reported-credit",
        disables: "writing the credits of reported failures",
        file: STORE_POSTGRES_LIB,
        find: "credits.write(&mut tx, now).await?;",
        replace: "let _ = (&credits, now);",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_reported_failure_is_billed_and_credited_by_the_same_ingest"),
        ],
    },
    Mutant {
        id: "postgres-reported-forfeit",
        disables: "declining a reported failure on a reclaimed lease",
        file: STORE_POSTGRES_LIB,
        find: "Some(lease) if lease.forfeited => None,",
        replace: "Some(lease) if false && lease.forfeited => None,",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_failure_on_a_reclaimed_lease_is_billed_and_left_to_an_operator"),
        ],
    },
    Mutant {
        id: "server-reporter-identity",
        disables: "recording the authenticated instance as the actor of its credits",
        file: SERVER_LIB,
        find: "    let reporter = Reporter::new(identity.0.name())
        .expect(\"a control identity's name is 1 to 128 bytes of printable ASCII\");",
        replace: "    let _ = identity;
    let reporter = Reporter::unnamed();",
        witnesses: &[
            server(Target::Test("api"), "a_reported_failure_is_credited_over_http_under_the_instance_identity"),
        ],
    },
    Mutant {
        id: "admission-first-failure",
        disables: "keeping the first failure code a charge is marked with",
        file: ADMISSION_ENGINE,
        find: "event.failure.get_or_insert(code);",
        replace: "event.failure = Some(code);",
        witnesses: &[
            admission(Target::Lib, "engine::tests::only_a_marked_guard_emits_a_failure_and_the_first_code_stands"),
        ],
    },
    Mutant {
        id: "axum-failure-rule",
        disables: "marking the outcomes the application names as failed",
        file: AXUM_ROUTE,
        find: "committed.mark_failed(code);",
        replace: "let _ = (&mut committed, code);",
        witnesses: &[
            axum(Target::Test("routes"), "only_outcomes_the_applications_rule_names_are_reported_as_failed"),
        ],
    },
    // ---- Restoring forfeited units (#141) ----
    Mutant {
        id: "memory-restore-accounts-lease",
        disables: "accounting a restored lease so later usage is refused",
        file: STORE_LEASES,
        find: "Some(credited) => {\n                record.credited = credited;",
        replace: "Some(credited) => {\n                let _ = credited;",
        witnesses: &[
            store(Target::Test("store_suite"), "a_forfeited_lease_is_restored_once_and_late_usage_is_refused"),
        ],
    },
    Mutant {
        id: "memory-restore-reclaimed-only",
        disables: "refusing to restore a lease no expiry reclaim settled",
        file: STORE_MEMORY,
        find: "if !lease.is_forfeited() {
                    return Err(RestoreError::NotReclaimed);",
        replace: "if false && !lease.is_forfeited() {
                    return Err(RestoreError::NotReclaimed);",
        witnesses: &[
            store(Target::Test("store_suite"), "a_restore_names_only_reclaimed_leases_with_something_left"),
        ],
    },
    Mutant {
        id: "memory-restore-period",
        disables: "expiring a closed period's allowance share of a restore",
        file: STORE_MEMORY,
        find: "let lapsed = allowance_lapsed(record, lease.period_start);",
        replace: "let lapsed = false && allowance_lapsed(record, lease.period_start);",
        witnesses: &[
            store(Target::Test("store_suite"), "a_restore_splits_a_lease_like_a_release"),
        ],
    },
    Mutant {
        id: "postgres-restore-accounts-lease",
        disables: "accounting a restored lease so later usage is refused",
        file: STORE_POSTGRES_LIB,
        find: "SET credited = lease.credited + restored.units",
        replace: "SET credited = lease.credited + 0 * restored.units",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_forfeited_lease_is_restored_once_and_late_usage_is_refused"),
        ],
    },
    Mutant {
        id: "postgres-restore-reclaimed-only",
        disables: "refusing to restore a lease no expiry reclaim settled",
        file: STORE_POSTGRES_LIB,
        find: "if row.get::<i16, _>(\"state\") != STATE_EXPIRED {",
        replace: "if false && row.get::<i16, _>(\"state\") != STATE_EXPIRED {",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_restore_names_only_reclaimed_leases_with_something_left"),
        ],
    },
    Mutant {
        id: "postgres-restore-period",
        disables: "expiring a closed period's allowance share of a restore",
        file: STORE_POSTGRES_LIB,
        find: "units,\n            account_period > lease.period_start_us,",
        replace: "units,\n            false && account_period > lease.period_start_us,",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_restore_splits_a_lease_like_a_release"),
        ],
    },
    // ---- Axum adapter ----
    Mutant {
        id: "axum-single-credential",
        disables: "refusing a request with several Authorization headers",
        file: AXUM_AUTH,
        find: "if values.next().is_some() {",
        replace: "if false && values.next().is_some() {",
        witnesses: &[
            axum(Target::Lib, "auth::tests::several_headers_present_no_credential"),
        ],
    },
    Mutant {
        id: "axum-scheme-case",
        disables: "reading the bearer scheme in any case",
        file: AXUM_AUTH,
        find: ".eq_ignore_ascii_case(b\"Bearer \")
        .then_some(credential)",
        replace: ".eq(b\"Bearer \")
        .then_some(credential)",
        witnesses: &[
            axum(Target::Lib, "auth::tests::the_scheme_is_read_in_any_case"),
        ],
    },
    // ---- Operator holds: the orderings and writes cargo-mutants cannot edit ----
    Mutant {
        id: "postgres-hold-publication-lock",
        disables: "ordering a provisioner's publication against an operator's",
        file: STORE_POSTGRES_LIB,
        find: r#"publication_ledger_sql!("FOR SHARE")"#,
        replace: r#"publication_ledger_sql!("")"#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_provisioner_publication_waits_for_an_operators_and_reads_its_hold"),
        ],
    },
    Mutant {
        id: "postgres-hold-withdrawal-lock",
        disables: "ordering a provisioner's withdrawal against an operator's publication",
        file: STORE_POSTGRES_LIB,
        find: r#""SELECT key_policy_held FROM tollgate_accounts
                             WHERE account_id = $1 FOR SHARE","#,
        replace: r#""SELECT key_policy_held FROM tollgate_accounts
                             WHERE account_id = $1","#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_provisioner_withdrawal_waits_for_an_operators_publication_and_reads_its_hold"),
        ],
    },
    Mutant {
        id: "postgres-hold-limits-lock",
        disables: "ordering provisioner and operator limits writes",
        file: STORE_POSTGRES_LIB,
        find: r#"key_policy_held
                     FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE","#,
        replace: r#"key_policy_held
                     FROM tollgate_accounts WHERE account_id = $1","#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "concurrent_limits_writes_preserve_the_operators_limits"),
        ],
    },
    Mutant {
        id: "postgres-hold-limits-write",
        disables: "persisting the operator hold on limits",
        file: STORE_POSTGRES_LIB,
        find: "limits_held = limits_held OR $4",
        replace: "limits_held = limits_held OR ($4 AND FALSE)",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "provisioned_limits_honour_provenance_and_operator_holds"),
        ],
    },
    Mutant {
        id: "postgres-hold-class-lock",
        disables: "ordering a provisioner's class change against an operator's",
        file: STORE_POSTGRES_LIB,
        find: r#"capacity_class_held, created_by
                 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE","#,
        replace: r#"capacity_class_held, created_by
                 FROM tollgate_accounts WHERE account_id = $1","#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_provisioner_class_change_waits_for_an_operators_and_reads_its_hold"),
        ],
    },
    Mutant {
        id: "postgres-hold-status-lock",
        disables: "ordering a provisioner's activation against an operator's suspension",
        file: STORE_POSTGRES_LIB,
        find: r#"status_set_by, created_by
                 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE","#,
        replace: r#"status_set_by, created_by
                 FROM tollgate_accounts WHERE account_id = $1","#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "a_provisioner_activation_waits_for_an_operators_suspension_and_reads_it"),
        ],
    },
    Mutant {
        id: "postgres-hold-withdrawal-lock-order",
        disables: "taking the account row before a principal-route withdrawal",
        file: STORE_POSTGRES_LIB,
        find: r#"if let Some((account, _)) = holder {
                lock_account_exclusively("#,
        replace: r#"if let Some((account, _)) = holder.filter(|_| false) {
                lock_account_exclusively("#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "operator_withdrawals_lock_the_account_before_the_policy"),
        ],
    },
    Mutant {
        id: "postgres-hold-key-withdrawal-lock-order",
        disables: "taking the account row before a key-route withdrawal",
        file: STORE_POSTGRES_LIB,
        find: r#"None => lock_account_exclusively(&mut tx, account, self.waits.row).await?,"#,
        replace: r#"None => {}"#,
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "operator_withdrawals_lock_the_account_before_the_policy"),
        ],
    },
    Mutant {
        id: "postgres-hold-repeat-withdrawal",
        disables: "holding on an operator's repeated withdrawal",
        file: STORE_POSTGRES_LIB,
        find: r#"if scope.is_none() && receipt.before != AdminState::Absent {"#,
        replace: r#"if scope.is_none() && matches!(receipt.before, AdminState::Snapshot { revoked: false, .. }) {"#,
        witnesses: &[
            store_postgres(Target::Test("credential_activity"), "an_operator_withdrawing_again_holds_the_account"),
        ],
    },
    Mutant {
        id: "memory-hold-repeat-withdrawal",
        disables: "holding on an operator's repeated withdrawal",
        file: STORE_MEMORY,
        find: r#"if inner.snapshots.contains_key(&principal)
                        && let Some(record)"#,
        replace: r#"if live
                        && let Some(record)"#,
        witnesses: &[
            store(Target::Test("credential_activity"), "an_operator_withdrawing_again_holds_the_account"),
        ],
    },
    Mutant {
        id: "postgres-hold-limits-policy",
        disables: "holding limits through an operator's credential policy",
        file: STORE_POSTGRES_LIB,
        find: "(before_held || policy_held) && changed",
        replace: "before_held && changed",
        witnesses: &[
            store_postgres(Target::Test("postgres_suite"), "an_operators_policy_holds_the_accounts_limits_against_a_provisioner"),
        ],
    },
    Mutant {
        id: "memory-hold-limits-check",
        disables: "refusing a provisioner's change to limits an operator set",
        file: STORE_MEMORY,
        find: "(record.limits_held || record.key_policy_held) && changed",
        replace: "record.key_policy_held && changed",
        witnesses: &[
            store(Target::Test("store_suite"), "provisioned_limits_honour_provenance_and_operator_holds"),
        ],
    },
    Mutant {
        id: "memory-hold-limits-policy",
        disables: "holding limits through an operator's credential policy",
        file: STORE_MEMORY,
        find: "(record.limits_held || record.key_policy_held) && changed",
        replace: "record.limits_held && changed",
        witnesses: &[
            store(Target::Test("store_suite"), "an_operators_policy_holds_the_accounts_limits_against_a_provisioner"),
        ],
    },
    Mutant {
        id: "memory-hold-limits-write",
        disables: "recording an operator's limits write as a hold",
        file: STORE_MEMORY,
        find: "let held = record.limits_held || scope.is_none();",
        replace: "let held = record.limits_held;",
        witnesses: &[
            store(Target::Test("store_suite"), "provisioned_limits_honour_provenance_and_operator_holds"),
        ],
    },
    // ---- Example service ----
    Mutant {
        id: "example-republish",
        disables: "the demo control plane's periodic republication",
        file: EXAMPLE_LIB,
        find: "        tick.tick().await;
        let Some(next) = generation.checked_add(1) else {",
        replace: "        std::future::pending::<()>().await;
        let Some(next) = generation.checked_add(1) else {",
        witnesses: &[
            pricing_api(Target::Lib, "tests::republishing_advances_the_generation_each_time"),
        ],
    },
];
