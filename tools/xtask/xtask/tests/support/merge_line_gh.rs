// SPDX-License-Identifier: Apache-2.0
//! Zero-dependency mock `gh` binary for real-path `xtask merge-line` CLI MBT replays.
use std::{env, fs, path::PathBuf, process};

fn main() {
  let args: Vec<String> = env::args().skip(1).collect();
  let line = args.join(" ");
  let dir = PathBuf::from(env::var("GH_MOCK_DIR").expect("GH_MOCK_DIR must be set"));
  let routes = fs::read_to_string(dir.join("routes.txt")).expect("read routes.txt");
  for entry in routes.lines() {
    let Some((name, needle)) = entry.split_once('\t') else { continue };
    if line.contains(needle) {
      let count_path = dir.join(format!("count_{name}"));
      let count: usize = fs::read_to_string(&count_path).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
      fs::write(&count_path, (count + 1).to_string()).expect("write count");
      let indexed = dir.join(format!("resp_{name}_{count}"));
      let fallback = dir.join(format!("resp_{name}"));
      let body = fs::read_to_string(&indexed).or_else(|_| fs::read_to_string(&fallback)).expect("read response");
      if let Some(err) = body.strip_prefix("ERR:") {
        eprintln!("{err}");
        process::exit(1);
      }
      print!("{body}");
      return;
    }
  }
  print!("{{\"data\":{{}}}}");
}
