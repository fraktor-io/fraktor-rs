// SPDX-License-Identifier: Apache-2.0
//! Stand-ins for the programs invoked by the isolated fast gates.
use std::{
  env,
  fs::OpenOptions,
  io::Write,
  os::unix::process::CommandExt,
  path::Path,
  process::{exit, Command},
};

fn main() {
  let mut argv = env::args();
  let exe = argv.next().unwrap();
  let tool = Path::new(&exe).file_name().unwrap().to_str().unwrap();
  let args: Vec<_> = argv.collect();
  if tool == "python3" {
    let mut python = Command::new(env::var_os("TEST_PYTHON").unwrap());
    if env::var_os("NO_SITE").is_some() {
      python.arg("-S");
    }
    panic!("{}", python.args(args).exec());
  }
  if tool == "uv" && args.starts_with(&["run".into(), "--quiet".into(), "--with".into(), "pyyaml".into()]) {
    panic!(
      "{}",
      Command::new(env::var_os("TEST_UV").unwrap()).env("PATH", env::var_os("TEST_PATH").unwrap()).args(args).exec()
    );
  }
  let call = match tool {
    | "bash" => {
      assert_eq!(args, ["tools/pekko-source/prepare_pekko_source.sh"]);
      "prepare_pekko_source.sh".to_owned()
    },
    | _ => {
      let mut call = tool.to_owned();
      for arg in &args {
        call.push(' ');
        if arg.is_empty() || arg.contains(['"', '\\']) || arg.chars().any(char::is_whitespace) {
          call.push_str(&format!("{arg:?}"));
        } else {
          call.push_str(arg);
        }
      }
      call
    },
  };
  let mut log = OpenOptions::new().append(true).create(true).open(env::var_os("TEST_CALLS").unwrap()).unwrap();
  log.write_all(format!("{call}\n").as_bytes()).unwrap();
  if let Some(xtask) = env::var_os("TEST_XTASK") {
    if tool == "cargo" && args.iter().any(|arg| arg == "check-workflows") {
      let start = args.iter().position(|s| s == "--").unwrap() + 1;
      panic!("{}", Command::new(xtask).args(&args[start..]).exec());
    }
  }
  if env::var("FAIL_CALL").as_deref() == Ok(&call) {
    println!("gate-stdout-marker");
    eprintln!("gate-stderr-marker");
    exit(7);
  }
}
