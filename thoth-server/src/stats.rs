//! What `GET /stats` on the admin port reports: the uptime, the documents ingested and the
//! searches answered since the Server started, and their rates over the last 10 s, 5 min and
//! 15 min.
use serde::Serialize;
use std::sync::Mutex;
use std::time::Instant;

/// Documents acknowledged by `POST .../documents` and `PUT .../documents/{pk}`: each Put a
/// Batch committed, an update too, none of a retry whose Op id appended nothing (counter).
pub const DOCUMENTS_INGESTED: &str = "thoth_api_documents_ingested_total";

/// One bucket per second of the longest window (15 min), and one more: the bucket the window
/// starts in is partly in it.
const BUCKETS: usize = 901;

/// The documents ingested and the searches answered since the Server started, by the second
/// they were acknowledged or answered in.
pub struct ApiStats {
    start: Instant,
    ingest: Mutex<Window>,
    search: Mutex<Window>,
}

/// The body of `GET /stats`, in whole numbers: a fraction of a second or of a document is noise
/// to a reader.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Stats {
    /// Seconds since the Server started, rounded: since
    /// [`crate::coordinator::Coordinator::open`] began, which `Server::serve` calls once the
    /// admin port is serving.
    pub uptime_seconds: u64,
    pub documents_ingested: u64,
    pub ingest_docs_per_second: Rates,
    /// Searches answered 200: a page of a paged search is one. Refused (429) or failed
    /// searches are not counted.
    pub searches_served: u64,
    pub searches_per_second: Rates,
}

/// Documents or searches per second over the last 10 s (`current`), 5 min and 15 min: those in
/// the window over its length, or over the uptime while that is shorter, rounded.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Rates {
    pub current: u64,
    pub avg_5m: u64,
    pub avg_15m: u64,
}

impl Default for ApiStats {
    fn default() -> Self {
        Self::new()
    }
}

impl ApiStats {
    /// Starts the uptime, and renders the counter at 0 until a document comes.
    pub fn new() -> Self {
        metrics::counter!(DOCUMENTS_INGESTED).increment(0);
        Self {
            start: Instant::now(),
            ingest: Mutex::new(Window::new()),
            search: Mutex::new(Window::new()),
        }
    }

    /// Counts `documents` acknowledged now.
    pub fn record_ingest(&self, documents: usize) {
        if documents == 0 {
            return;
        }
        metrics::counter!(DOCUMENTS_INGESTED).increment(documents as u64);
        self.record(&self.ingest, documents as u64);
    }

    /// Counts one search answered now.
    pub fn record_search(&self) {
        self.record(&self.search, 1);
    }

    fn record(&self, window: &Mutex<Window>, n: u64) {
        // The time is read under the lock, so the buckets are filled in time order.
        let mut window = window.lock().unwrap_or_else(|p| p.into_inner());
        window.record(self.elapsed_ms(), n);
    }

    pub fn stats(&self) -> Stats {
        let lock = |w: &Mutex<Window>| {
            let w = w.lock().unwrap_or_else(|p| p.into_inner());
            (w.total, w.rates(self.elapsed_ms()))
        };
        stats(self.elapsed_ms(), lock(&self.ingest), lock(&self.search))
    }

    fn elapsed_ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }
}

/// The body at `at_ms` since start, from each window's total and rates.
fn stats(at_ms: u64, (documents, ingest): (u64, Rates), (searches, search): (u64, Rates)) -> Stats {
    Stats {
        uptime_seconds: (at_ms + 500) / 1000,
        documents_ingested: documents,
        ingest_docs_per_second: ingest,
        searches_served: searches,
        searches_per_second: search,
    }
}

/// The documents (or searches) of each of the last [`BUCKETS`] seconds, keyed by the second
/// since start, and their total since start. A bucket whose second is not the one asked for is
/// stale: 0.
struct Window {
    total: u64,
    buckets: [(u64, u64); BUCKETS],
}

impl Window {
    fn new() -> Self {
        Self {
            total: 0,
            buckets: [(0, 0); BUCKETS],
        }
    }

    fn record(&mut self, at_ms: u64, documents: u64) {
        let second = at_ms / 1000;
        let bucket = &mut self.buckets[(second % BUCKETS as u64) as usize];
        if bucket.0 != second {
            *bucket = (second, 0);
        }
        bucket.1 += documents;
        self.total += documents;
    }

    fn count(&self, second: u64) -> u64 {
        match self.buckets[(second % BUCKETS as u64) as usize] {
            (s, documents) if s == second => documents,
            _ => 0,
        }
    }

    /// Documents per second over the `window` seconds before `at_ms`.
    fn rate(&self, at_ms: u64, window: u64) -> f64 {
        let second = at_ms / 1000;
        if at_ms < window * 1000 {
            let all: u64 = (0..=second).map(|s| self.count(s)).sum();
            return match at_ms {
                0 => 0.0,
                ms => all as f64 * 1000.0 / ms as f64,
            };
        }
        // The window starts `frac` into the oldest bucket: its documents count for the share of
        // it still inside, as if they came evenly over its second.
        let frac = (at_ms % 1000) as f64 / 1000.0;
        let whole: u64 = (second + 1 - window..=second).map(|s| self.count(s)).sum();
        let oldest = self.count(second - window) as f64 * (1.0 - frac);
        (whole as f64 + oldest) / window as f64
    }

    fn rates(&self, at_ms: u64) -> Rates {
        let rate = |window| self.rate(at_ms, window).round() as u64;
        Rates {
            current: rate(10),
            avg_5m: rate(300),
            avg_15m: rate(900),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rates before `/stats` rounds them.
    fn rates(w: &Window, at_ms: u64) -> (f64, f64, f64) {
        (w.rate(at_ms, 10), w.rate(at_ms, 300), w.rate(at_ms, 900))
    }

    #[test]
    fn an_empty_window_reports_no_documents_and_no_rate() {
        let w = Window::new();
        for at_ms in [0, 999, 5_000, 2_000_000] {
            assert_eq!(rates(&w, at_ms), (0.0, 0.0, 0.0), "{at_ms}");
            assert_eq!(w.total, 0);
        }
        let none = (0, w.rates(0));
        assert_eq!(stats(2_499, none.clone(), none.clone()).uptime_seconds, 2);
        assert_eq!(stats(2_500, none.clone(), none).uptime_seconds, 3);
    }

    #[test]
    fn the_body_holds_whole_seconds_and_whole_documents_and_searches_a_second() {
        let (mut ingest, mut search) = (Window::new(), Window::new());
        ingest.record(1_500, 100);
        // 100 documents over 4.4 s: 22.7 a second, shown as 23; 9 searches: 2.0, shown as 2.
        for at_ms in [
            1_000, 2_000, 2_100, 3_000, 3_500, 4_000, 4_100, 4_200, 4_399,
        ] {
            search.record(at_ms, 1);
        }
        let at = 4_400;
        let both = |w: &Window| (w.total, w.rates(at));
        let body = serde_json::to_string(&stats(at, both(&ingest), both(&search))).unwrap();
        assert_eq!(
            body,
            r#"{"uptime_seconds":4,"documents_ingested":100,"ingest_docs_per_second":{"current":23,"avg_5m":23,"avg_15m":23},"searches_served":9,"searches_per_second":{"current":2,"avg_5m":2,"avg_15m":2}}"#
        );
    }

    #[test]
    fn searches_and_documents_are_counted_apart() {
        let s = ApiStats::new();
        s.record_ingest(500);
        s.record_search();
        s.record_search();
        let got = s.stats();
        assert_eq!((got.documents_ingested, got.searches_served), (500, 2));
    }

    #[test]
    fn while_up_less_than_a_window_its_rate_is_over_the_uptime() {
        let mut w = Window::new();
        w.record(1_500, 50);
        w.record(3_999, 50);
        assert_eq!(rates(&w, 4_000), (25.0, 25.0, 25.0));
        // Past 10 s the current rate is over its window; the averages still over the uptime.
        w.record(19_000, 100);
        let (current, avg_5m, avg_15m) = rates(&w, 20_000);
        assert_eq!(current, 10.0);
        assert_eq!((avg_5m, avg_15m), (10.0, 10.0));
        assert_eq!(w.total, 200);
    }

    #[test]
    fn full_windows_count_only_their_seconds() {
        let mut w = Window::new();
        // 1 document a second for 1000 s, then 10 a second for the last 10 s.
        for s in 0..1_000 {
            w.record(s * 1_000 + 500, 1);
        }
        for s in 1_000..1_010 {
            w.record(s * 1_000 + 500, 10);
        }
        let (current, avg_5m, avg_15m) = rates(&w, 1_010_000);
        assert_eq!(current, 10.0);
        assert_eq!(avg_5m, (290.0 + 100.0) / 300.0);
        assert_eq!(avg_15m, (890.0 + 100.0) / 900.0);
        assert_eq!(w.total, 1_100);
    }

    #[test]
    fn the_oldest_second_counts_for_its_share_inside_the_10_s_window() {
        let mut w = Window::new();
        w.record(500, 100);
        assert_eq!(
            rates(&w, 10_000).0,
            10.0,
            "the whole of second 0 is in [0 s, 10 s]"
        );
        assert_eq!(rates(&w, 10_500).0, 5.0, "half of it is in [0.5 s, 10.5 s]");
        assert_eq!(rates(&w, 11_000).0, 0.0);
        assert_eq!(rates(&w, 11_000).1, 100.0 / 11.0);
    }

    #[test]
    fn buckets_left_stale_by_a_gap_count_nothing() {
        let mut w = Window::new();
        w.record(5_500, 900);
        // Second 1807 shares second 5's bucket; nothing was recorded since.
        assert_eq!(1_807 % BUCKETS, 5);
        assert_eq!(rates(&w, 1_808_000), (0.0, 0.0, 0.0));
        // A new document reuses the bucket and starts it from 0.
        w.record(1_807_500, 9);
        assert_eq!(rates(&w, 1_808_000), (0.9, 9.0 / 300.0, 9.0 / 900.0));
        assert_eq!(w.total, 909);
    }
}
