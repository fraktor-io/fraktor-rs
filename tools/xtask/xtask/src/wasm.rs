// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm deps`: lists the directories of the rlibs a cargo build wrote for one target, read
//! from its `--message-format=json` output, for the `-L dependency=` flags of
//! `tools/wasm-registration/replay.sh`, the #751 registration replay (#1718).
use std::{fs, path::Path, process};

use serde_json::Value;
use wasm_deps_domain::{first, listed, outcome, Outcome};

/// The directories of the rlibs built for `target`, each once and in order.
/// `wasm_deps_domain::listed` picks the files, `wasm_deps_domain::first` leaves out every directory
/// already listed, and `wasm_deps_domain::outcome` decides whether the listing passes.
fn deps(artifacts: &str, target: &str) -> Result<(), String> {
  let raw = fs::read_to_string(artifacts).map_err(|e| format!("{artifacts}: {e}"))?;
  let mut dirs: Vec<Vec<u8>> = Vec::new();
  for line in raw.lines() {
    let row: Value = serde_json::from_str(line).map_err(|e| format!("{artifacts}: {e}"))?;
    let compiler_artifact = row["reason"] == "compiler-artifact";
    for file in row["filenames"].as_array().into_iter().flatten().filter_map(Value::as_str) {
      if listed(compiler_artifact, file.as_bytes(), target.as_bytes()) {
        let dir = Path::new(file).parent().ok_or_else(|| format!("{file}: no directory"))?;
        dirs.push(dir.display().to_string().into_bytes());
      }
    }
  }
  let mut printed: Vec<&[u8]> = (0..dirs.len()).filter(|&i| first(&dirs, i)).map(|i| dirs[i].as_slice()).collect();
  if outcome(!printed.is_empty()) == Outcome::NoRlib {
    return Err(format!("{artifacts}: no rlib built for {target}"));
  }
  printed.sort_unstable();
  for dir in printed {
    println!("{}", String::from_utf8_lossy(dir));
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
