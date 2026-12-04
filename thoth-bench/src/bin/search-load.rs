//! Retrieval under load (thoth-ng-j1d9): `--users` users search a running Server's Collection
//! for `--duration` after an uncounted `--warmup`, each at most one search per `--cycle` (1 s;
//! 0s: no pause), and the summary of what they saw is printed (see `thoth_bench::search_load` for the pacing and how a request
//! is counted). Exit 2: bad command line; exit 1: the run failed, e.g. its first search was
//! refused.
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use thoth_bench::search_load::{self, Mode, Params};

const USAGE: &str =
    "usage: search-load --url <http://host:port[,http://host:port...], searched in turn> \
--key-file <file> --set <dir> \
--mode bm25|vector|hybrid --users <N> --duration <e.g. 60s> [--cycle 1s, 0s: no pause] \
[--warmup 0s] [--tenant default] [--collection bench] [--top-k 10] [--nprobe <1..max_nprobe>] \
[--seed 42] [--json <out.json>]
       search-load --help";

/// The parameters and `--json`'s file; `None` for `--help`.
type Parsed = Option<(Params, Option<String>)>;

fn parse(mut args: impl Iterator<Item = String>) -> Result<Parsed, String> {
    let (mut url, mut key_file, mut set, mut mode, mut users, mut duration) =
        (None, None, None, None, None, None);
    let (mut tenant, mut collection) = ("default".to_owned(), "bench".to_owned());
    let (mut top_k, mut seed, mut json, mut nprobe) = (10, 42, None, None);
    let (mut cycle, mut warmup) = (Duration::from_secs(1), Duration::ZERO);
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            return Ok(None);
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let time = |v: &str| humantime::parse_duration(v).map_err(|e| format!("{flag}: {e}"));
        let number = |v: &str| {
            v.parse::<u64>()
                .map_err(|_| format!("{flag}: not a number: {v}"))
        };
        match flag.as_str() {
            "--url" => url = Some(value),
            "--key-file" => key_file = Some(PathBuf::from(value)),
            "--tenant" => tenant = value,
            "--collection" => collection = value,
            "--set" => set = Some(PathBuf::from(value)),
            "--mode" => mode = Some(value.parse::<Mode>()?),
            "--users" => users = Some(number(&value)? as usize),
            "--duration" => duration = Some(time(&value)?),
            "--cycle" => cycle = time(&value)?,
            "--warmup" => warmup = time(&value)?,
            "--top-k" => top_k = number(&value)? as usize,
            "--seed" => seed = number(&value)?,
            // The Server refuses one above its own vector.max_nprobe, at the first search.
            "--nprobe" => {
                let n = value.parse::<u32>();
                nprobe = Some(n.map_err(|_| format!("{flag}: not a number: {value}"))?);
            }
            "--json" => json = Some(value),
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    let need = |what: &str| format!("{what} is required");
    let params = Params {
        url: url.ok_or_else(|| need("--url"))?,
        key_file: key_file.ok_or_else(|| need("--key-file"))?,
        tenant,
        collection,
        set: set.ok_or_else(|| need("--set"))?,
        mode: mode.ok_or_else(|| need("--mode"))?,
        users: users.ok_or_else(|| need("--users"))?,
        duration: duration.ok_or_else(|| need("--duration"))?,
        cycle,
        warmup,
        top_k,
        nprobe,
        seed,
    };
    if !params.url.split(',').all(|url| url.starts_with("http://")) {
        return Err("--url must be http://host:port, or several comma-separated".into());
    }
    if params.users == 0
        || params.top_k == 0
        || params.duration == Duration::ZERO
        || params.nprobe == Some(0)
    {
        return Err("--users, --top-k, --nprobe and --duration must be above 0".into());
    }
    Ok(Some((params, json)))
}

fn main() -> ExitCode {
    let (params, json) = match parse(std::env::args().skip(1)) {
        Ok(Some(parsed)) => parsed,
        Ok(None) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("search-load: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let summary = match search_load::run(&params) {
        Ok(summary) => summary,
        Err(e) => {
            eprintln!("search-load: {e}");
            return ExitCode::from(1);
        }
    };
    println!("{summary}");
    if let Some(path) = json {
        let out = serde_json::to_string_pretty(&summary).expect("a summary serializes");
        if let Err(e) = std::fs::write(&path, out) {
            eprintln!("search-load: {path}: {e}");
            return ExitCode::from(1);
        }
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(extra: &[&str]) -> Result<Parsed, String> {
        let base = [
            "--url",
            "http://h:1",
            "--key-file",
            "k",
            "--set",
            "s",
            "--mode",
            "vector",
            "--users",
            "2",
            "--duration",
            "1s",
        ];
        parse(base.iter().chain(extra).map(|s| s.to_string()))
    }

    #[test]
    fn nprobe_is_optional_and_above_0() {
        // thoth-ng-aywd.1: absent, requests carry no nprobe (the Server's default width).
        let (p, _) = parsed(&[]).unwrap().unwrap();
        assert_eq!(p.nprobe, None);
        let (p, _) = parsed(&["--nprobe", "64"]).unwrap().unwrap();
        assert_eq!(p.nprobe, Some(64));
        for bad in ["0", "x", "-1", "4294967296"] {
            assert!(parsed(&["--nprobe", bad]).is_err(), "{bad}");
        }
        assert!(parsed(&["--nprobe"]).is_err());
    }

    #[test]
    fn url_may_list_several_servers_each_http() {
        // thoth-ng-yyyx.25: the Nodes of a cluster, searched in turn.
        let (p, _) = parsed(&["--url", "http://a:1,http://b:2"])
            .unwrap()
            .unwrap();
        assert_eq!(p.url, "http://a:1,http://b:2");
        assert!(parsed(&["--url", "http://a:1,b:2"]).is_err());
        assert!(parsed(&["--url", "http://a:1,"]).is_err());
    }
}
