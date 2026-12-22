// SPDX-License-Identifier: Apache-2.0
use std::{env, fs::OpenOptions, io::Write, os::unix::process::CommandExt, path::Path, process::Command};

fn main() {
  let mut args = env::args();
  let exe = args.next().unwrap();
  let tool = Path::new(&exe).file_name().unwrap().to_str().unwrap();
  let args: Vec<_> = args.collect();
  if tool == "python3" {
    match args.first().and_then(|p| Path::new(p).file_name()?.to_str()) {
      | Some("select_fast_gates.py") if args.iter().any(|a| a == "--python-tests") => return,
      | Some("select_fast_gates.py") => {
        panic!("{}", Command::new(env::var_os("REAL_PYTHON").unwrap()).args(&args).exec());
      },
      | _ => (),
    }
  }
  if tool == "cargo" {
    if let Some(pos) = args.iter().position(|arg| arg == "--") {
      if args.get(pos + 1).map(String::as_str) == Some("fast-gates-run") {
        panic!("{}", Command::new(env::var_os("REAL_XTASK").unwrap()).args(&args[pos + 1..]).exec());
      }
    }
  }
  let call = format!("{tool}\t{}", args.join("\t"));
  let mut log = OpenOptions::new().append(true).open("calls").unwrap();
  writeln!(log, "{call}").unwrap();
  if env::var("FAIL_CALL").as_deref() == Ok(&call) {
    std::process::exit(19);
  }
}
