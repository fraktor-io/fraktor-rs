// SPDX-License-Identifier: Apache-2.0
//! Frozen-set evaluation of PR-Agent arms (#1118). Run by hand on the dedicated runner, never in
//! CI.
//!
//!   pr-agent-eval run --arm <A0..A4|M1> --run <1..3> --out <dir> [--tier 1|2] [--sandbox
//! <map.json>]                     [--best <arm>]
//!   pr-agent-eval score --out <dir> [--baseline <arm>] <arm>...
//!   pr-agent-eval rows <arm dir>/run-<n>          (the stored outputs of one run, as rows)
//!   pr-agent-eval census
//!
//! Every command takes `--data <dir>` (default `tools/xtask/pr-agent-eval`).
mod data;
mod run;
mod score;
mod scrub;

use std::{collections::BTreeMap, env, error::Error, path::PathBuf, process::ExitCode, result};

use serde_json::{json, Value};

type Result<T> = result::Result<T, Box<dyn Error>>;

struct Options {
  flags:      BTreeMap<String, String>,
  positional: Vec<String>,
}

impl Options {
  fn parse(args: impl Iterator<Item = String>) -> Result<Self> {
    let mut flags = BTreeMap::new();
    let mut positional = Vec::new();
    let mut args = args.peekable();
    while let Some(arg) = args.next() {
      match arg.strip_prefix("--") {
        | Some(name) => {
          let value = args.next().ok_or_else(|| format!("--{name} needs a value"))?;
          flags.insert(name.to_owned(), value);
        },
        | None => positional.push(arg),
      }
    }
    Ok(Self { flags, positional })
  }

  fn get(&self, name: &str) -> Option<&str> {
    self.flags.get(name).map(String::as_str)
  }

  fn required(&self, name: &str) -> Result<&str> {
    self.get(name).ok_or_else(|| format!("--{name} is required").into())
  }

  fn data(&self) -> PathBuf {
    PathBuf::from(self.get("data").unwrap_or("tools/xtask/pr-agent-eval"))
  }
}

fn main() -> ExitCode {
  let mut args = env::args().skip(1);
  let command = args.next().unwrap_or_default();
  match Options::parse(args).and_then(|o| dispatch(&command, &o)) {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(e) => {
      eprintln!("pr-agent-eval: {e}");
      ExitCode::FAILURE
    },
  }
}

fn dispatch(command: &str, o: &Options) -> Result<()> {
  match command {
    | "run" => run::run(&run::Args {
      data:    o.data(),
      out:     PathBuf::from(o.required("out")?),
      arm:     o.required("arm")?.to_owned(),
      run:     o.required("run")?.parse()?,
      tier:    o.get("tier").map(str::parse).transpose()?,
      sandbox: o.get("sandbox").map(PathBuf::from),
      best:    o.get("best").map(str::to_owned),
    }),
    | "score" => score_arms(o),
    | "rows" => rows(o),
    | "census" => print(&score::census(&o.data())?),
    | _ => Err("usage: pr-agent-eval run|score|rows|census (see the README)".into()),
  }
}

fn print(value: &Value) -> Result<()> {
  println!("{}", serde_json::to_string_pretty(value)?);
  Ok(())
}

/// Scores each arm, writes its report and the findings that need hand labels next to its runs,
/// and with a baseline applies the stop rule: automatic runs end unless some arm halves A0.
fn score_arms(o: &Options) -> Result<()> {
  let out = PathBuf::from(o.required("out")?);
  let baseline = o.get("baseline").map(|a0| score::score(&o.data(), &out.join(a0))).transpose()?;
  let mut reports = Vec::new();
  for name in &o.positional {
    let arm = score::score(&o.data(), &out.join(name))?;
    let report = score::report(&o.data(), name, &arm, baseline.as_ref())?;
    score::write(&out.join(name).join("report.json"), &report)?;
    score::write(&out.join(name).join("unlabelled.json"), &serde_json::to_value(&arm.unlabelled)?)?;
    reports.push(report);
  }
  let mut summary = json!({"arms": reports});
  if baseline.is_some() {
    let any_halves = reports.iter().any(|r| r["halves"] == json!(true));
    summary["automatic_runs"] = json!(if any_halves { "keep" } else { "off" });
  }
  print(&summary)
}

fn rows(o: &Options) -> Result<()> {
  let manifest = data::manifest(&o.data())?;
  let dir = PathBuf::from(o.positional.first().ok_or("rows needs a run directory")?);
  let mut rows = Vec::new();
  for (id, entry) in manifest.entries() {
    for command in &manifest.commands {
      let path = dir.join(format!("{id}.{command}.json"));
      if !path.exists() {
        continue;
      }
      let output: Value = data::read_json(&path)?;
      rows.extend(data::parse(&id, entry.pr, command, &output));
    }
  }
  print(&serde_json::to_value(rows)?)
}
