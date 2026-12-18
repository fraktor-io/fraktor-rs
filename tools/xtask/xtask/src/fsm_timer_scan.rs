// SPDX-License-Identifier: Apache-2.0
//! Checks from coverage counters that cancelling an FSM timer does not scan
//! unrelated timers (#1163). The decisions live in `fsm-timer-scan-domain`.
//!
//! `--binary <test binary> --out <dir>` runs each measured test and records
//! the counters of the files that define the measured methods in
//! `<dir>/<test>-<group>-<size>-<setup|cancel>.json`, then judges them.
//! `--judge <dir>` judges recorded counters again.

mod source;

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  process::{Command, ExitCode},
};

use fsm_timer_scan_domain::{
  compare, entered, extra, grown, scan, scanned, Extra, Finding, Growth, MeasuredTest, Rows, Site,
};
use serde_json::{json, Value};
use source::{locate, Located, Pos};

const TEST_MODULE: &str = "kernel_crate::kernel::executor::executor_value::tests::";
const SOURCE: &str = "crates/fraktor-actor-kernel/src";
const GROUPS: [&str; 3] = ["peer-state", "own-named", "peer-named"];
const LOW: u32 = 1000;
const HIGH: u32 = 2000;

type Counters = BTreeMap<Pos, u64>;
type Extras = BTreeMap<Pos, Extra>;

/// Exits with 0 when every sample passes, 1 when the check found failures,
/// and 2 when it could not measure or judge.
pub fn main(args: &[String]) -> ExitCode {
  match execute(args) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::from(1),
    | Err(e) => {
      eprintln!("fsm-timer-scan-coverage: {e}");
      ExitCode::from(2)
    },
  }
}

fn execute(args: &[String]) -> Result<bool, String> {
  let mut options: BTreeMap<&str, &str> = BTreeMap::new();
  let mut rest = args.iter();
  while let Some(flag) = rest.next() {
    if !matches!(flag.as_str(), "--binary" | "--out" | "--judge" | "--source") {
      return Err(format!("unknown argument {flag}"));
    }
    let value = rest.next().ok_or_else(|| format!("{flag} needs a value"))?;
    if options.insert(flag, value).is_some() {
      return Err(format!("{flag} given twice"));
    }
  }
  let methods = locate(Path::new(options.get("--source").copied().unwrap_or(SOURCE)))?;
  let records = match (options.get("--binary"), options.get("--out"), options.get("--judge")) {
    | (Some(binary), Some(out), None) => {
      measure(&fs::canonicalize(binary).map_err(|e| format!("{binary}: {e}"))?, Path::new(out), &methods)?;
      PathBuf::from(out)
    },
    | (None, None, Some(records)) => PathBuf::from(records),
    | _ => {
      return Err(
        "usage: fsm-timer-scan-coverage (--binary <test binary> --out <dir> | --judge <dir>) [--source <dir>]".into(),
      )
    },
  };
  let failures = judge(&records, &methods)?;
  for failure in &failures {
    println!("::error::{failure}");
  }
  Ok(failures.is_empty())
}

fn samples() -> impl Iterator<Item = (&'static str, u32)> {
  [("none", 0)].into_iter().chain(GROUPS.into_iter().flat_map(|group| [(group, LOW), (group, HIGH)]))
}

fn sample_name(test: MeasuredTest, group: &str, size: u32) -> String {
  format!("{}-{group}-{size}", test.name())
}

fn run(command: &mut Command, what: &str) -> Result<String, String> {
  let output = command.output().map_err(|e| format!("{what}: {e}"))?;
  if !output.status.success() {
    return Err(format!("{what}: {}\n{}", output.status, String::from_utf8_lossy(&output.stderr)));
  }
  String::from_utf8(output.stdout).map_err(|e| format!("{what}: {e}"))
}

fn measure(binary: &Path, out: &Path, methods: &[Located]) -> Result<(), String> {
  fs::create_dir_all(out).map_err(|e| format!("{}: {e}", out.display()))?;
  let libdir = run(Command::new("rustc").args(["--print", "target-libdir"]), "rustc --print target-libdir")?;
  let llvm = Path::new(libdir.trim()).parent().ok_or("target-libdir has no parent")?.join("bin");
  let files: BTreeSet<&Path> = methods.iter().map(|located| located.file.as_path()).collect();
  for test in MeasuredTest::ALL {
    for (group, size) in samples() {
      for mode in ["setup", "cancel"] {
        let name = format!("{}-{mode}", sample_name(test, group, size));
        let (raw, data) = (out.join(format!("{name}.profraw")), out.join(format!("{name}.profdata")));
        if raw.exists() {
          fs::remove_file(&raw).map_err(|e| format!("{}: {e}", raw.display()))?;
        }
        let mut command = Command::new(binary);
        command
          .args([format!("{TEST_MODULE}{}", test.name()).as_str(), "--exact", "--test-threads=1"])
          .env("FRAKTOR_FSM_TIMER_SCAN_GROUP", group)
          .env("FRAKTOR_FSM_TIMER_SCAN_SIZE", size.to_string())
          .env("LLVM_PROFILE_FILE", &raw)
          .env_remove("FRAKTOR_FSM_TIMER_SCAN_SETUP_ONLY");
        if mode == "setup" {
          command.env("FRAKTOR_FSM_TIMER_SCAN_SETUP_ONLY", "1");
        }
        if !run(&mut command, &name)?.contains("running 1 test\n") {
          return Err(format!("{name}: expected one passing test"));
        }
        run(
          Command::new(llvm.join("llvm-profdata")).arg("merge").arg("-sparse").arg(&raw).arg("-o").arg(&data),
          "llvm-profdata",
        )?;
        let export = run(
          Command::new(llvm.join("llvm-cov"))
            .arg("export")
            .arg("-skip-functions")
            .arg(format!("-instr-profile={}", data.display()))
            .arg(binary),
          "llvm-cov export",
        )?;
        record(&export, &files, &out.join(format!("{name}.json")))?;
      }
    }
  }
  Ok(())
}

fn file_entries(export: &Value) -> Result<&Vec<Value>, String> {
  export["data"][0]["files"].as_array().ok_or_else(|| "coverage export has no data[0].files".into())
}

fn same_file(entry: &Value, file: &Path) -> bool {
  entry["filename"].as_str().and_then(|name| fs::canonicalize(name).ok()).is_some_and(|name| name == file)
}

/// Keeps the export's entries for the files that define the measured methods.
fn record(export: &str, files: &BTreeSet<&Path>, path: &Path) -> Result<(), String> {
  let export: Value = serde_json::from_str(export).map_err(|e| format!("llvm-cov export: {e}"))?;
  let kept: Vec<&Value> =
    file_entries(&export)?.iter().filter(|entry| files.iter().any(|file| same_file(entry, file))).collect();
  let text = json!({ "data": [{ "files": kept }] }).to_string();
  fs::write(path, text).map_err(|e| format!("{}: {e}", path.display()))
}

fn counters(records: &Path, name: &str, file: &Path) -> Result<Counters, String> {
  let path = records.join(format!("{name}.json"));
  let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
  let export: Value = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
  let entries: Vec<&Value> = file_entries(&export)?.iter().filter(|entry| same_file(entry, file)).collect();
  let [entry] = entries.as_slice() else {
    return Err(format!("{}: {} coverage entries for {}, expected one", path.display(), entries.len(), file.display()));
  };
  let mut counters = Counters::new();
  for segment in entry["segments"].as_array().ok_or_else(|| format!("{}: no segments", path.display()))? {
    let field = |index: usize| segment.get(index).ok_or_else(|| format!("{}: short segment {segment}", path.display()));
    let number = |index: usize| -> Result<u64, String> {
      field(index)?.as_u64().ok_or_else(|| format!("{}: bad segment {segment}", path.display()))
    };
    let flag = |index: usize| -> Result<bool, String> {
      field(index)?.as_bool().ok_or_else(|| format!("{}: bad segment {segment}", path.display()))
    };
    if flag(3)? && !flag(5)? {
      let line = u32::try_from(number(0)?).map_err(|e| e.to_string())?;
      let column = u32::try_from(number(1)?).map_err(|e| e.to_string())?;
      counters.insert((line, column), number(2)?);
    }
  }
  Ok(counters)
}

/// What the cancelling run executed beyond its setup-only run, per counter of `file`.
fn sample(records: &Path, name: &str, file: &Path) -> Result<Extras, String> {
  let setup = counters(records, &format!("{name}-setup"), file)?;
  let cancelled = counters(records, &format!("{name}-cancel"), file)?;
  if !setup.keys().eq(cancelled.keys()) {
    return Err(format!("{name}: coverage mappings differ between setup and cancellation"));
  }
  setup
    .iter()
    .map(|(at, count)| {
      let after = cancelled[at];
      extra(*count, after).map(|added| (*at, added)).ok_or_else(|| {
        format!(
          "{name}: {} line {} column {} counted {after} when cancelling, below {count} in setup",
          file.display(),
          at.0,
          at.1
        )
      })
    })
    .collect()
}

fn at(extras: &Extras, point: Pos) -> Result<Extra, String> {
  extras.range(..=point).next_back().map(|(_, added)| *added).ok_or_else(|| format!("no coverage at {point:?}"))
}

fn message(label: &str, finding: Finding) -> String {
  match finding {
    | Finding::Entered { method, times } => format!("{label}: {} executed {times} times, expected 1", method.name()),
    | Finding::Unmeasured { method, line } => {
      format!("{label}: {} has no row count for the iterator at line {line}", method.name())
    },
    | Finding::Scanned { method, rows, expected } => {
      format!("{label}: {} row processing {rows}, expected {expected}", method.name())
    },
    | Finding::Grew { method, line, low, high } => format!(
      "{label}: {} line {line} changed from {low} to {high} as unrelated timers grew from {LOW} to {HIGH}",
      method.name()
    ),
  }
}

fn check_sample(test: MeasuredTest, located: &Located, extras: &Extras, label: &str) -> Result<Vec<String>, String> {
  let mut read = Rows::Counted { rows: 0 };
  for lookup in &located.lookups {
    read = scan(read, Site::Lookup { executions: at(extras, *lookup)? });
  }
  for iteration in &located.iterations {
    let body = iteration.body.map(|point| at(extras, point)).transpose()?;
    read = scan(read, Site::Iteration { line: iteration.entry.0, entries: at(extras, iteration.entry)?, body });
  }
  if let Rows::Counted { rows } = read {
    let expected = fsm_timer_scan_domain::expected_rows(test, located.method);
    println!("{label}: {} row processing {rows}; expected {expected}", located.method.name());
  }
  Ok(
    [entered(located.method, at(extras, located.entry)?), scanned(test, located.method, read)]
      .into_iter()
      .flatten()
      .map(|finding| message(label, finding))
      .collect(),
  )
}

fn growth(located: &Located, low: &Extras, high: &Extras) -> Result<Option<Finding>, String> {
  let mut widest = Growth::Steady;
  for (point, before) in low.range((located.first, 0)..=(located.last, u32::MAX)) {
    let after = high.get(point).ok_or_else(|| format!("no coverage at {point:?} with {HIGH} timers"))?;
    widest = compare(widest, point.0, *before, *after);
  }
  Ok(grown(located.method, widest))
}

fn check_all(test: MeasuredTest, methods: &[Located], samples: &[Extras], label: &str) -> Result<Vec<String>, String> {
  let mut failures = vec![];
  for (located, extras) in methods.iter().zip(samples) {
    failures.extend(check_sample(test, located, extras, label)?);
  }
  Ok(failures)
}

fn judge(records: &Path, methods: &[Located]) -> Result<Vec<String>, String> {
  let read = |name: String| -> Result<Vec<Extras>, String> {
    methods.iter().map(|located| sample(records, &name, &located.file)).collect()
  };
  let mut failures = vec![];
  for test in MeasuredTest::ALL {
    let none = read(sample_name(test, "none", 0))?;
    failures.extend(check_all(test, methods, &none, &format!("{}/none", test.name()))?);
    for group in GROUPS {
      let low = read(sample_name(test, group, LOW))?;
      let high = read(sample_name(test, group, HIGH))?;
      failures.extend(check_all(test, methods, &low, &format!("{}/{group}/{LOW}", test.name()))?);
      failures.extend(check_all(test, methods, &high, &format!("{}/{group}/{HIGH}", test.name()))?);
      for ((located, low), high) in methods.iter().zip(&low).zip(&high) {
        if let Some(finding) = growth(located, low, high)? {
          failures.push(message(&format!("{}/{group}", test.name()), finding));
        }
      }
    }
  }
  Ok(failures)
}
