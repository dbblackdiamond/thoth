//! Plots a workload's CSV as one SVG: a panel per group of columns, each column a line against
//! `docs_acked`. Panels whose columns the CSV lacks are left out, so any workload's CSV plots.

const WIDTH: f64 = 900.0;
const PANEL: f64 = 240.0;
const MARGIN: f64 = 70.0;
const COLORS: [&str; 12] = [
    "#2a6fdb", "#e0602b", "#2e9e5b", "#c23a8b", "#8a6d1f", "#5b4bc4", "#1f8a8a", "#777777",
    "#d4a017", "#7fb800", "#a0522d", "#00a3e0",
];

/// Whether a column belongs to a panel.
type Keep = fn(&str) -> bool;

/// Panels: a title and which columns it plots.
const PANELS: [(&str, Keep); 22] = [
    ("memory (bytes)", |c| {
        matches!(
            c,
            "rss_bytes"
                | "resident_bytes"
                | "engine_resident_bytes"
                | "unaccounted_bytes"
                | "heap_in_use_bytes"
        )
    }),
    ("pools (bytes)", |c| {
        c.starts_with("pool_") && c.ends_with("_bytes") && !c.ends_with("_budget_bytes")
    }),
    ("latency (s)", |c| {
        c.ends_with("_p99_s") || c.ends_with("_p50_s")
    }),
    ("write stall (s)", |c| c == "pk_stall_seconds"),
    ("ingest lag, worst Shard (s)", |c| {
        c == "ingest_lag_max_s" || c == "ingest_coverage_lag_max_s"
    }),
    ("Delete jobs pending", |c| c == "delete_jobs_pending"),
    ("visibility lag, worst Shard (Seqs)", |c| {
        c == "visibility_lag_seqs_max"
    }),
    ("ingest throttle", |c| {
        c == "ingest_throttled_shards" || c == "ingest_throttle_factor_min"
    }),
    ("ingest lag per Shard (s)", |c| {
        c.starts_with("ingest_lag_s_shard")
    }),
    ("ingest throttle factor per Shard", |c| {
        c.starts_with("ingest_throttle_factor_shard")
    }),
    ("ingest capacity estimate (Seqs/s)", |c| {
        c == "ingest_capacity_seqs_per_s"
    }),
    ("CPU by thread group (cores)", |c| {
        c.starts_with("cpu_") && c.ends_with("_cores")
    }),
    ("process disk I/O (bytes/s)", |c| {
        c.starts_with("disk_") && c.ends_with("_bytes_per_s")
    }),
    ("Fs reads by thread group (bytes/s)", |c| {
        c.starts_with("fs_read_") && c.ends_with("_bytes_per_s")
    }),
    ("Fs writes by thread group (bytes/s)", |c| {
        c.starts_with("fs_write_") && c.ends_with("_bytes_per_s")
    }),
    ("derived Fs I/O by file kind (bytes/s)", |c| {
        c.starts_with("derived_") && c.ends_with("_bytes_per_s")
    }),
    ("Fs syncs by thread group (per s)", |c| {
        c.starts_with("fs_syncs_") && c.ends_with("_per_s")
    }),
    ("Fs bytes read per operation", |c| {
        c.starts_with("fs_read_bytes_per_")
    }),
    ("compaction (bytes/s)", |c| {
        c.starts_with("compaction_bytes_")
    }),
    ("engine events (per s)", |c| {
        c.ends_with("_per_s")
            && ["log_", "compaction_runs", "segment_", "index_"]
                .iter()
                .any(|p| c.starts_with(p))
    }),
    ("cache hit ratio", |c| c.ends_with("_hit_ratio")),
    ("cache misses (per s)", |c| {
        c.starts_with("cache_") && c.ends_with("_misses_per_s")
    }),
];

pub fn svg(csv: &str) -> Result<String, String> {
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().ok_or("empty CSV")?.split(',').collect();
    let x_col = header
        .iter()
        .position(|h| *h == "docs_acked")
        .ok_or("no docs_acked column")?;
    let rows: Vec<Vec<f64>> = lines
        .map(|l| l.split(',').map(|v| v.parse().unwrap_or(0.0)).collect())
        .filter(|r: &Vec<f64>| r.len() == header.len())
        .collect();
    let x_max = rows.iter().map(|r| r[x_col]).fold(1.0, f64::max);
    let panels: Vec<(&str, Vec<usize>)> = PANELS
        .iter()
        .map(|(title, keep)| {
            // Columns that stay zero are left out: idle thread groups clutter the legend.
            let cols = (0..header.len())
                .filter(|&i| keep(header[i]) && rows.iter().any(|r| r[i] != 0.0))
                .collect();
            (*title, cols)
        })
        .filter(|(_, cols): &(&str, Vec<usize>)| !cols.is_empty())
        .collect();
    let height = panels.len() as f64 * (PANEL + MARGIN) + MARGIN;
    let mut out = format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{w}\" height=\"{height}\" \
         font-family=\"sans-serif\" font-size=\"11\">\n\
         <rect width=\"{w}\" height=\"{height}\" fill=\"white\"/>\n",
        w = WIDTH + 2.0 * MARGIN + 220.0
    );
    for (p, (title, cols)) in panels.iter().enumerate() {
        let top = MARGIN + p as f64 * (PANEL + MARGIN);
        let y_max = cols
            .iter()
            .flat_map(|&c| rows.iter().map(move |r| r[c]))
            .fold(f64::MIN_POSITIVE, f64::max);
        let y_min = cols
            .iter()
            .flat_map(|&c| rows.iter().map(move |r| r[c]))
            .fold(0.0, f64::min);
        let (x, y) = (
            |v: f64| MARGIN + v / x_max * WIDTH,
            |v: f64| top + PANEL - (v - y_min) / (y_max - y_min) * PANEL,
        );
        out += &format!(
            "<text x=\"{MARGIN}\" y=\"{}\" font-size=\"13\">{title} vs docs_acked</text>\n\
             <rect x=\"{MARGIN}\" y=\"{top}\" width=\"{WIDTH}\" height=\"{PANEL}\" fill=\"none\" \
             stroke=\"#bbb\"/>\n\
             <text x=\"{}\" y=\"{}\" text-anchor=\"end\">{y_max:.4e}</text>\n\
             <text x=\"{}\" y=\"{}\" text-anchor=\"end\">{y_min:.4e}</text>\n\
             <text x=\"{}\" y=\"{}\" text-anchor=\"end\">{x_max}</text>\n",
            top - 8.0,
            MARGIN - 4.0,
            top + 10.0,
            MARGIN - 4.0,
            top + PANEL,
            MARGIN + WIDTH,
            top + PANEL + 14.0,
        );
        for (i, &c) in cols.iter().enumerate() {
            let color = COLORS[i % COLORS.len()];
            let points: Vec<String> = rows
                .iter()
                .map(|r| format!("{:.1},{:.1}", x(r[x_col]), y(r[c])))
                .collect();
            out += &format!(
                "<polyline fill=\"none\" stroke=\"{color}\" stroke-width=\"1.5\" points=\"{}\"/>\n\
                 <text x=\"{}\" y=\"{}\" fill=\"{color}\">{}</text>\n",
                points.join(" "),
                MARGIN + WIDTH + 10.0,
                top + 12.0 + 14.0 * i as f64,
                header[c]
            );
        }
    }
    out += "</svg>\n";
    Ok(out)
}
