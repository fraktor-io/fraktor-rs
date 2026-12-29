// SPDX-License-Identifier: Apache-2.0
//! Stand-ins for the programs invoked by the isolated fast gates.
use std::{
  env,
  fs::OpenOptions,
  io::Write,
  os::unix::process::CommandExt,
  path::Path,
  process::{exit, Command, Stdio},
};

// The scanner reports warnings in JSON with exit 0. Count both warnings and errors as gate failures.
fn scan() {
  let mut child = Command::new("node")
    .arg(env::var_os("TEST_AISLOP").unwrap())
    .args(["scan", "--json"])
    .env("AISLOP_NO_TELEMETRY", "1")
    .env("AISLOP_NO_UPDATE_NOTIFIER", "1")
    .stdout(Stdio::piped())
    .spawn()
    .unwrap();
  let fields = Command::new("jq")
    .args(["-r", r#".diagnostics[] | [.severity, .filePath, .line, .engine, .rule, .message] | @tsv"#])
    .stdin(child.stdout.take().unwrap())
    .output()
    .unwrap();
  assert!(child.wait().unwrap().success());
  assert!(fields.status.success(), "{}", String::from_utf8_lossy(&fields.stderr));
  let mut failed = false;
  for row in String::from_utf8(fields.stdout).unwrap().lines() {
    let columns: Vec<_> = row.split('\t').collect();
    if let ["warning" | "error", path, line, engine, rule, message] = columns.as_slice() {
      eprintln!("{path}:{line}  {engine}  {rule}  {message}");
      failed = true;
    }
  }
  exit(i32::from(failed));
}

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
  if tool == "cargo" {
    if let Some(pos) = args.iter().position(|arg| arg == "--") {
      if args.get(pos + 1).map(String::as_str) == Some("fast-gates-run") {
        let runner = env::var_os("TEST_FAST_GATES_RUNNER").unwrap();
        panic!("{}", Command::new(runner).args(&args[pos + 1..]).exec());
      }
    }
  }
  let call = match tool {
    | "bash" => {
      assert_eq!(args, ["tools/pekko-source/prepare_pekko_source.sh"]);
      format!("PEKKO_SOURCE_SKIP_NPM={} prepare_pekko_source.sh", env::var("PEKKO_SOURCE_SKIP_NPM").unwrap())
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
  if env::var_os("TEST_AISLOP").is_some() {
    // Keep the isolated target list and empty workspace graph of the original scope test.
    match call.as_str() {
      | "scan-aislop" => scan(),
      | "rustup target list --installed" => println!("thumbv7em-none-eabihf"),
      | "cargo metadata --no-deps --format-version 1 --offline" => {
        println!(r#"{{"workspace_root": {:?}, "packages": []}}"#, env::current_dir().unwrap());
      },
      | _ => (),
    }
  }
  if let Some(xtask) = env::var_os("TEST_XTASK") {
    if tool == "cargo" && args.iter().any(|arg| arg == "check-workflows") {
      if env::var_os("TEST_AISLOP").is_some() {
        assert_eq!(env::var("CARGO_MAKE_TASK").as_deref(), Ok("ci-check-workflows-if-needed"));
      }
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
