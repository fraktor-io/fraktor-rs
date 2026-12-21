// SPDX-License-Identifier: Apache-2.0
//! Linux workspace coverage. The test runner and compiler wrapper re-enter this binary.
mod hashes;
mod inventory;
mod reconcile;
mod report;
mod summary;
mod workspace;

use std::{
  env,
  error::Error,
  fs,
  io::Write,
  path::{Path, PathBuf},
  process::{Command, ExitCode},
  result,
  time::Instant,
};

use coverage_domain::accept;
use serde_json::{json, Value};
type Result<T> = result::Result<T, Box<dyn Error>>;

fn checked(cmd: &mut Command) -> Result<String> {
  let result = cmd.output()?;
  if !result.status.success() {
    return Err(format!("{}: {}", result.status, String::from_utf8_lossy(&result.stderr)).into());
  }
  Ok(String::from_utf8(result.stdout)?)
}

fn log(line: &str) -> Result<()> {
  let mut file = fs::OpenOptions::new().create(true).append(true).open("diagnostics/inventory.log")?;
  writeln!(file, "{line}")?;
  Ok(())
}

fn collect() -> Result<()> {
  let collect_start = Instant::now();
  let metadata: Value = serde_json::from_slice(&fs::read("diagnostics/metadata.json")?)?;
  let src_roots: Vec<PathBuf> = workspace::measured_packages(&metadata)?.into_iter().map(|(_, src)| src).collect();
  let mut stages = vec![json!(["discover", true, false, false])];
  let (groups, mut complete) = inventory::discover()?;
  complete &= !groups.is_empty();
  stages.push(json!(["dense", complete, false, false]));
  let mut ready = Vec::new();
  for (id, (binary, profiles)) in groups {
    let dir = PathBuf::from("diagnostics").join(&id);
    fs::create_dir(&dir)?;
    let index = PathBuf::from("coverage-work").join(format!("{id}.profdata"));
    fs::write(dir.join("object"), binary.to_string_lossy().as_bytes())?;
    match inventory::dense(&id, &profiles, &index) {
      | Ok(()) => ready.push((dir, binary, index)),
      | Err(e) => {
        complete = false;
        fs::write(dir.join("status"), format!("merge failed: {e}"))?;
      },
    }
  }
  stages.push(json!(["export", complete, false, false]));
  let mut lines = report::Coverage::new();
  let mut exported = true;
  let mut reconciled = true;
  let merged_count = ready.len();
  let mut exported_count = 0usize;
  for (dir, binary, index) in ready {
    match report::export(&dir, &binary, &index) {
      | Err(e) => {
        exported = false;
        log(&format!("{}: {e}", binary.display()))?;
      },
      | Ok(verified) => {
        exported_count += 1;
        match verified {
          | Ok(records) => {
            if let Err(e) = report::include(&mut lines, &records, &src_roots) {
              reconciled = false;
              fs::write(dir.join("reconciliation.log"), e.to_string())?;
            }
          },
          | Err(e) => {
            reconciled = false;
            fs::write(dir.join("reconciliation.log"), e)?;
          },
        }
      },
    }
  }
  stages.push(json!(["reconcile", complete, exported, false]));
  if let Err(e) = workspace::verify_scope(&lines, &metadata) {
    reconciled = false;
    log(&e.to_string())?;
  }
  let verified = exported && reconciled && !lines.is_empty();
  stages.push(json!(["gate", complete, verified, false]));
  let publish = accept(complete, verified, false, false);
  if publish {
    report::write(&lines, &metadata, collect_start.elapsed().as_secs())?;
  } else {
    summary::write_failure(summary::RunOutcomes {
      complete,
      merged_count,
      exported_count,
      export_failed: !exported,
      reconcile_ok: reconciled,
      has_lines: !lines.is_empty(),
    })?;
  }
  stages.push(json!(["done", complete, verified, publish]));
  fs::write("diagnostics/trace.json", serde_json::to_string(&stages)?)?;
  if !publish {
    return Err("coverage inputs or reports failed verification".into());
  }
  Ok(())
}

fn main() -> ExitCode {
  let mut args = env::args_os().skip(1);
  let first = args.next().unwrap_or_default();
  let result = match first.to_str() {
    | Some("run") => workspace::run(),
    | Some("collect") => collect(),
    | Some("launch") => workspace::launch(args),
    | _ if env::var_os("COVERAGE_RAW").is_some() => workspace::compile(&first, args),
    | _ => Err("expected run, collect or launch".into()),
  };
  match result {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(e) => {
      eprintln!("{e}");
      ExitCode::FAILURE
    },
  }
}
