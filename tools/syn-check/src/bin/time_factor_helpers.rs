// SPDX-License-Identifier: Apache-2.0

//! CLI entrypoint that prints local non-wall-clock wait call sites as JSON.

use std::{
  collections::BTreeMap,
  env, fs,
  io::{self, Read},
  process::ExitCode,
};

use serde_json::{from_str, to_string};
use syn_check::non_wall_clock_call_sites;

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  let serialized = if args.len() == 1 && args[0] == "--stdin" {
    let Some(source) = read_stdin() else {
      return ExitCode::from(1);
    };
    to_string(&non_wall_clock_call_sites(&source))
  } else if args.len() == 1 && args[0] == "--batch-stdin" {
    let Some(raw) = read_stdin() else {
      return ExitCode::from(1);
    };
    let inputs: BTreeMap<String, String> = match from_str(&raw) {
      | Ok(map) => map,
      | Err(error) => {
        eprintln!("time_factor_helpers: invalid batch json: {error}");
        return ExitCode::from(1);
      },
    };
    let by_file: BTreeMap<String, Vec<(usize, usize)>> =
      inputs.into_iter().map(|(path, source)| (path, non_wall_clock_call_sites(&source))).collect();
    to_string(&by_file)
  } else {
    let mut by_file = BTreeMap::new();
    for path in &args {
      match fs::read_to_string(path) {
        | Ok(source) => {
          by_file.insert(path.clone(), non_wall_clock_call_sites(&source));
        },
        | Err(error) => {
          eprintln!("time_factor_helpers: failed to read {path}: {error}");
          return ExitCode::from(1);
        },
      }
    }
    to_string(&by_file)
  };
  match serialized {
    | Ok(json) => {
      println!("{json}");
      ExitCode::SUCCESS
    },
    | Err(error) => {
      eprintln!("time_factor_helpers: failed to serialize json: {error}");
      ExitCode::from(1)
    },
  }
}

fn read_stdin() -> Option<String> {
  let mut source = String::new();
  if let Err(error) = io::stdin().read_to_string(&mut source) {
    eprintln!("time_factor_helpers: failed to read stdin: {error}");
    return None;
  }
  Some(source)
}
