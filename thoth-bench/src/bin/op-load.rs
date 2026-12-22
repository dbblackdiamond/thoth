//! Writes, exact gets or searches against a running Server's Collection, closed or open loop,
//! every answer counted by its status and, with `--timeline`, recorded one JSON line each
//! (thoth-ng-5eyq.15; see `thoth_bench::op_load`). Exit 2: bad command line; exit 1: the run
//! failed, or no request was answered 200.
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use thoth_bench::op_load::{self, Kind, Pace, Params};
use thoth_bench::search_load::Mode;

const USAGE: &str =
    "usage: op-load --url <http://host:port[,http://host:port...], sent to in turn> \
--key-file <file> --set <dir> --kind write|get|search --duration <e.g. 60s> \
(--users <N> [--cycle 0s] | --rate <per second> [--max-in-flight 1024]) [--requests <N>] \
[--batch-docs 1] [--first-row 0] [--pk-prefix <e.g. doc->] [--docs <N>, required by get] [--mode vector|bm25|hybrid] \
[--allow-stale] [--top-k 10] [--tenant default] [--collection bench] [--seed 42] \
[--timeline <out.jsonl>] [--json <out.json>] [--stop-file <file: no request sent once it exists>]
       op-load --help";

/// The parameters and `--json`'s file; `None` for `--help`.
type Parsed = Option<(Params, Option<String>)>;

fn parse(mut args: impl Iterator<Item = String>) -> Result<Parsed, String> {
    let (mut urls, mut key_file, mut set, mut kind, mut duration) = (None, None, None, None, None);
    let (mut users, mut rate, mut cycle, mut max_in_flight) = (None, None, Duration::ZERO, 1024);
    let (mut requests, mut batch_docs, mut first_row, mut docs) = (None, 1, 0, None);
    let (mut mode, mut allow_stale, mut top_k, mut seed) = (Mode::Vector, false, 10, 42);
    let (mut tenant, mut collection) = ("default".to_owned(), "bench".to_owned());
    let (mut timeline, mut json, mut stop_file, mut pk_prefix) = (None, None, None, None);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--help" | "-h" => return Ok(None),
            "--allow-stale" => {
                allow_stale = true;
                continue;
            }
            _ => {}
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let time = |v: &str| humantime::parse_duration(v).map_err(|e| format!("{flag}: {e}"));
        let number = |v: &str| {
            v.parse::<u64>()
                .map_err(|_| format!("{flag}: not a number: {v}"))
        };
        match flag.as_str() {
            "--url" => urls = Some(value.split(',').map(str::to_owned).collect::<Vec<_>>()),
            "--key-file" => key_file = Some(PathBuf::from(value)),
            "--set" => set = Some(PathBuf::from(value)),
            "--kind" => kind = Some(value.parse::<Kind>()?),
            "--duration" => duration = Some(time(&value)?),
            "--users" => users = Some(number(&value)? as usize),
            "--cycle" => cycle = time(&value)?,
            "--rate" => {
                let r = value.parse::<f64>();
                rate = Some(r.map_err(|_| format!("{flag}: not a number: {value}"))?);
            }
            "--max-in-flight" => max_in_flight = number(&value)? as usize,
            "--requests" => requests = Some(number(&value)?),
            "--batch-docs" => batch_docs = number(&value)?,
            "--first-row" => first_row = number(&value)?,
            "--docs" => docs = Some(number(&value)?),
            "--mode" => mode = value.parse::<Mode>()?,
            "--top-k" => top_k = number(&value)? as usize,
            "--tenant" => tenant = value,
            "--collection" => collection = value,
            "--seed" => seed = number(&value)?,
            "--timeline" => timeline = Some(PathBuf::from(value)),
            "--json" => json = Some(value),
            "--stop-file" => stop_file = Some(PathBuf::from(value)),
            "--pk-prefix" => pk_prefix = Some(value),
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    let need = |what: &str| format!("{what} is required");
    let kind = kind.ok_or_else(|| need("--kind"))?;
    let pace = match (users, rate) {
        (Some(users), None) if users > 0 => Pace::Users { users, cycle },
        (None, Some(rate)) if rate.is_finite() && rate > 0.0 && max_in_flight > 0 => Pace::Rate {
            rate,
            max_in_flight,
        },
        _ => return Err("one of --users or --rate, above 0 (and --max-in-flight above 0)".into()),
    };
    let params = Params {
        urls: urls.ok_or_else(|| need("--url"))?,
        key_file: key_file.ok_or_else(|| need("--key-file"))?,
        tenant,
        collection,
        set: set.ok_or_else(|| need("--set"))?,
        kind,
        pace,
        duration: duration.ok_or_else(|| need("--duration"))?,
        requests,
        batch_docs,
        first_row,
        pk_prefix,
        docs: match kind {
            Kind::Get => docs.ok_or_else(|| need("--docs (get)"))?,
            _ => docs.unwrap_or(0),
        },
        mode,
        allow_stale,
        top_k,
        seed,
        timeline,
        stop_file,
    };
    if !params.urls.iter().all(|url| url.starts_with("http://")) {
        return Err("--url must be http://host:port, or several comma-separated".into());
    }
    if params.duration.is_zero()
        || params.batch_docs == 0
        || params.top_k == 0
        || (kind == Kind::Get && params.docs == 0)
    {
        return Err("--duration, --batch-docs, --top-k and --docs must be above 0".into());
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
            eprintln!("op-load: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let summary = match op_load::run(&params) {
        Ok(summary) => summary,
        Err(e) => {
            eprintln!("op-load: {e}");
            return ExitCode::from(1);
        }
    };
    let out = serde_json::to_string_pretty(&summary).expect("a summary serializes");
    println!("{out}");
    if let Some(path) = json {
        if let Err(e) = std::fs::write(&path, &out) {
            eprintln!("op-load: {path}: {e}");
            return ExitCode::from(1);
        }
    }
    match summary.successful {
        0 => {
            eprintln!("op-load: no request was answered 200: {:?}", summary.status);
            ExitCode::from(1)
        }
        _ => ExitCode::SUCCESS,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(extra: &[&str]) -> Result<Parsed, String> {
        let base = ["--url", "http://h:1", "--key-file", "k", "--set", "s"];
        parse(base.iter().chain(extra).map(|s| s.to_string()))
    }

    #[test]
    fn a_run_is_paced_by_users_or_by_rate_and_a_get_needs_its_documents() {
        let (p, _) = parsed(&["--kind", "search", "--duration", "1s", "--users", "4"])
            .unwrap()
            .unwrap();
        let users = Pace::Users {
            users: 4,
            cycle: Duration::ZERO,
        };
        assert_eq!((p.pace, p.allow_stale), (users, false));
        let (p, _) = parsed(&[
            "--kind",
            "search",
            "--duration",
            "1s",
            "--rate",
            "20",
            "--allow-stale",
        ])
        .unwrap()
        .unwrap();
        let rate = Pace::Rate {
            rate: 20.0,
            max_in_flight: 1024,
        };
        assert_eq!((p.pace, p.allow_stale), (rate, true));
        // Both, neither, or a get without its documents.
        let both = [
            "--kind",
            "get",
            "--duration",
            "1s",
            "--users",
            "1",
            "--rate",
            "1",
        ];
        assert!(parsed(&both).is_err());
        assert!(parsed(&["--kind", "write", "--duration", "1s"]).is_err());
        let get = ["--kind", "get", "--duration", "1s", "--users", "1"];
        assert!(parsed(&get).is_err());
        let (p, _) = parsed(&[&get[..], &["--docs", "100"]].concat())
            .unwrap()
            .unwrap();
        assert_eq!(p.docs, 100);
        assert!(parsed(&["--url", "h:1", "--kind", "get", "--docs", "1"]).is_err());
    }
}
