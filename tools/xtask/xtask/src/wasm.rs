// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm deps`: lists the directories of the rlibs a cargo build wrote for one target, read
//! from its `--message-format=json` output, for the `-L dependency=` flags of
//! `tools/wasm-registration/replay.sh`, the #751 registration replay (#1718).
use std::{collections::BTreeSet, fs, path::Path, process};

use serde_json::Value;

/// The directories of the rlibs built for `target`, each once. Host rlibs of build scripts and
/// proc macros sit in the same output outside `<target-dir>/<target>/`, so they are left out.
fn deps(artifacts: &str, target: &str) -> Result<(), String> {
  let raw = fs::read_to_string(artifacts).map_err(|e| format!("{artifacts}: {e}"))?;
  let component = format!("/{target}/");
  let mut dirs = BTreeSet::new();
  for line in raw.lines() {
    let row: Value = serde_json::from_str(line).map_err(|e| format!("{artifacts}: {e}"))?;
    if row["reason"] != "compiler-artifact" {
      continue;
    }
    for file in row["filenames"].as_array().into_iter().flatten().filter_map(Value::as_str) {
      if file.ends_with(".rlib") && file.contains(&component) {
        let dir = Path::new(file).parent().ok_or_else(|| format!("{file}: no directory"))?;
        dirs.insert(dir.display().to_string());
      }
    }
  }
  if dirs.is_empty() {
    return Err(format!("{artifacts}: no rlib built for {target}"));
  }
  for dir in dirs {
    println!("{dir}");
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [mode, artifacts, target] if mode == "deps" => deps(artifacts, target),
    | _ => Err("expected wasm deps <artifacts.jsonl> <target>".into()),
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
