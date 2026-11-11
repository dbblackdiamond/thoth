//! Derived worker metrics.
use metrics::{Counter, Gauge};

pub mod names {
    /// Seq through which Projections are built (gauge).
    pub const PROJECTION_SEQ: &str = "thoth_projection_seq";
    /// Sealed Seq minus `thoth_projection_seq`: projection lag (gauge).
    pub const PROJECTION_LAG: &str = "thoth_projection_lag_seqs";
    /// Segments in the committed manifest (gauge).
    pub const SEGMENTS: &str = "thoth_segments";
    /// Puts committed before ingest validated payloads (ds2.25) whose payload does not decode:
    /// they project no field (counter).
    pub const PROJECTION_INVALID_PAYLOADS: &str = "thoth_projection_invalid_payloads_total";
    /// Segment merges published (counter).
    pub const SEGMENT_MERGES: &str = "thoth_segment_merges_total";
    /// Dead revisions merges dropped from Rowsets (counter).
    pub const ROWSET_DEAD_DROPPED: &str = "thoth_rowset_dead_dropped_total";
    /// Steps that found no room in the index-build pool and backed off (counter).
    pub const BUDGET_BACKOFFS: &str = "thoth_derived_budget_backoffs_total";
    /// Startups that found derived files missing and rolled derived state back (counter).
    pub const DERIVED_ROLLBACKS: &str = "thoth_derived_rollbacks_total";
    /// Derived steps that panicked (a bug in an Index definition): the worker retried (counter).
    pub const STEP_PANICS: &str = "thoth_derived_step_panics_total";
    /// 1 once a Shard's derived steps fail the same way `STUCK_AFTER` times in a row (a build
    /// over its share fails every retry), 0 once a step succeeds (gauge, thoth-ng-3uv).
    pub const DERIVED_STUCK: &str = "thoth_derived_stuck";
    /// Retired Index definitions whose entries a step dropped from every Segment (counter).
    pub const DROPPED_DEFINITIONS: &str = "thoth_index_definitions_dropped_total";
    /// (Segment, definition) entries a builder reports stale, as of the last step: rebuilds
    /// and backfills to come (gauge).
    pub const STALE_INDEXES: &str = "thoth_stale_segment_indexes";
    /// Intersections across different Rowsets (the DocKey-join fallback); 0 in steady state.
    pub const ROWSET_JOIN_FALLBACKS: &str = "thoth_rowset_join_fallbacks_total";
}

#[derive(Clone)]
pub(super) struct DerivedMetrics {
    pub projection_seq: Gauge,
    pub projection_lag: Gauge,
    pub segments: Gauge,
    pub stale: Gauge,
    pub stuck: Gauge,
    pub invalid_payloads: Counter,
    pub merges: Counter,
    pub dead_dropped: Counter,
    pub backoffs: Counter,
    pub rollbacks: Counter,
    pub panics: Counter,
    pub dropped_definitions: Counter,
}

impl DerivedMetrics {
    pub fn report(&self, m: &crate::manifest::Manifest) {
        let projected = m.projections.last().map_or(0, |c| c.last_seq);
        self.projection_seq.set(projected as f64);
        self.projection_lag
            .set(m.canonical_checkpoint().saturating_sub(projected) as f64);
        self.segments.set(m.segments.len() as f64);
    }

    /// Gauges carry the `shard` label; counters stay unlabeled until ds2.20 unifies them.
    pub fn new(shard: &str) -> Self {
        use names::*;
        let shard = shard.to_owned();
        // Registered at 0, so a snapshot shows the fallback never fired rather than nothing.
        metrics::counter!(ROWSET_JOIN_FALLBACKS).increment(0);
        let m = Self {
            projection_seq: metrics::gauge!(PROJECTION_SEQ, "shard" => shard.clone()),
            projection_lag: metrics::gauge!(PROJECTION_LAG, "shard" => shard.clone()),
            segments: metrics::gauge!(SEGMENTS, "shard" => shard.clone()),
            stale: metrics::gauge!(STALE_INDEXES, "shard" => shard.clone()),
            stuck: metrics::gauge!(DERIVED_STUCK, "shard" => shard),
            invalid_payloads: metrics::counter!(PROJECTION_INVALID_PAYLOADS),
            merges: metrics::counter!(SEGMENT_MERGES),
            dead_dropped: metrics::counter!(ROWSET_DEAD_DROPPED),
            backoffs: metrics::counter!(BUDGET_BACKOFFS),
            panics: metrics::counter!(STEP_PANICS),
            rollbacks: metrics::counter!(DERIVED_ROLLBACKS),
            dropped_definitions: metrics::counter!(DROPPED_DEFINITIONS),
        };
        for c in [
            &m.invalid_payloads,
            &m.merges,
            &m.dead_dropped,
            &m.backoffs,
            &m.panics,
            &m.rollbacks,
            &m.dropped_definitions,
        ] {
            c.increment(0);
        }
        m.stuck.set(0.0);
        m
    }
}

/// Handles on the derived gauges of `shard` (a `ShardIdentity::label`), for the Shard to zero
/// when it closes: the same series as a Deriver's under the same recorder.
pub(crate) fn shard_gauges(shard: &str) -> [Gauge; 4] {
    use names::*;
    [
        metrics::gauge!(PROJECTION_SEQ, "shard" => shard.to_owned()),
        metrics::gauge!(PROJECTION_LAG, "shard" => shard.to_owned()),
        metrics::gauge!(SEGMENTS, "shard" => shard.to_owned()),
        metrics::gauge!(DERIVED_STUCK, "shard" => shard.to_owned()),
    ]
}
