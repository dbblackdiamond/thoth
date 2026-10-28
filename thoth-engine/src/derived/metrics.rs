//! Derived worker metrics.
use metrics::{Counter, Gauge};

pub mod names {
    /// Seq through which Projections are built (gauge).
    pub const PROJECTION_SEQ: &str = "thoth_projection_seq";
    /// Sealed Seq minus `thoth_projection_seq`: projection lag (gauge).
    pub const PROJECTION_LAG: &str = "thoth_projection_lag_seqs";
    /// Segments in the committed manifest (gauge).
    pub const SEGMENTS: &str = "thoth_segments";
    /// Segment merges published (counter).
    pub const SEGMENT_MERGES: &str = "thoth_segment_merges_total";
    /// Dead revisions merges dropped from Rowsets (counter).
    pub const ROWSET_DEAD_DROPPED: &str = "thoth_rowset_dead_dropped_total";
    /// Steps that found no room in the index-build pool and backed off (counter).
    pub const BUDGET_BACKOFFS: &str = "thoth_derived_budget_backoffs_total";
    /// Startups that found derived files missing and rolled derived state back (counter).
    pub const DERIVED_ROLLBACKS: &str = "thoth_derived_rollbacks_total";
    /// Intersections across different Rowsets (the DocKey-join fallback); 0 in steady state.
    pub const ROWSET_JOIN_FALLBACKS: &str = "thoth_rowset_join_fallbacks_total";
}

#[derive(Clone)]
pub(super) struct DerivedMetrics {
    pub projection_seq: Gauge,
    pub projection_lag: Gauge,
    pub segments: Gauge,
    pub merges: Counter,
    pub dead_dropped: Counter,
    pub backoffs: Counter,
    pub rollbacks: Counter,
}

impl DerivedMetrics {
    pub fn new() -> Self {
        use names::*;
        // Registered at 0, so a snapshot shows the fallback never fired rather than nothing.
        metrics::counter!(ROWSET_JOIN_FALLBACKS).increment(0);
        let m = Self {
            projection_seq: metrics::gauge!(PROJECTION_SEQ),
            projection_lag: metrics::gauge!(PROJECTION_LAG),
            segments: metrics::gauge!(SEGMENTS),
            merges: metrics::counter!(SEGMENT_MERGES),
            dead_dropped: metrics::counter!(ROWSET_DEAD_DROPPED),
            backoffs: metrics::counter!(BUDGET_BACKOFFS),
            rollbacks: metrics::counter!(DERIVED_ROLLBACKS),
        };
        for c in [&m.merges, &m.dead_dropped, &m.backoffs, &m.rollbacks] {
            c.increment(0);
        }
        m
    }
}
