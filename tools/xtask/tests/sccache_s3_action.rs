// SPDX-License-Identifier: Apache-2.0
//! `.github/actions/sccache-s3` turns the shared cache on only where it works, and never fails a build.
#![cfg(unix)]

use std::{fs, process::Command};

use serde_json::Value;

/// Committed stand-ins, because a test must not run a file it has just written (`ETXTBSY`, #2337).
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/sccache-s3-stubs");
const KEY: &str = "stub-key-id";
const SECRET: &str = "stub-secret-key";

#[derive(Clone, Copy)]
struct Runner {
  environment: &'static str,
  key: &'static str,
  secret: &'static str,
  has_sccache: bool,
  endpoint: &'static str,
  server: &'static str,
}

const READY: Runner =
  Runner { environment: "self-hosted", key: KEY, secret: SECRET, has_sccache: true, endpoint: "up", server: "starts" };

struct Run {
  code: Option<i32>,
  log: String,
  env: String,
  output: String,
  calls: String,
}

fn start(runner: Runner) -> Run {
  let action = include_str!("../../../.github/actions/sccache-s3/action.yml");
  let action: Value = pr_signal_yaml::parse(action.as_bytes()).unwrap();
  let step = &action["runs"]["steps"][0];
  let dir = tempfile::tempdir().unwrap();
  let file = |name: &str| {
    let path = dir.path().join(name);
    fs::write(&path, "").unwrap();
    path
  };
  let (env, output, calls) = (file("env"), file("output"), file("calls"));
  let path = if runner.has_sccache { format!("{STUBS}/tools:{STUBS}/sccache") } else { format!("{STUBS}/tools") };
  let mut command = Command::new("/bin/bash");
  command.args(["--noprofile", "--norc", "-eo", "pipefail", "-c", step["run"].as_str().unwrap()]).env_clear();
  for (name, value) in step["env"].as_object().unwrap() {
    command.env(name, value.as_str().unwrap());
  }
  let out = command
    .env("PATH", path)
    .env("AWS_ACCESS_KEY_ID", runner.key)
    .env("AWS_SECRET_ACCESS_KEY", runner.secret)
    .env("RUNNER_ENVIRONMENT", runner.environment)
    .env("MOCK_ENDPOINT", runner.endpoint)
    .env("MOCK_SERVER", runner.server)
    .env("CALLS", &calls)
    .env("GITHUB_ENV", &env)
    .env("GITHUB_OUTPUT", &output)
    .output()
    .unwrap();
  Run {
    code: out.status.code(),
    log: format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr)),
    env: fs::read_to_string(env).unwrap(),
    output: fs::read_to_string(output).unwrap(),
    calls: fs::read_to_string(calls).unwrap(),
  }
}

#[test]
fn a_ready_runner_compiles_through_sccache() {
  let run = start(READY);
  assert_eq!(run.code, Some(0), "{}", run.log);
  assert_eq!(run.output, "enabled=true\n");
  assert_eq!(
    run.env,
    "RUSTC_WRAPPER=sccache\nCARGO_INCREMENTAL=0\nSCCACHE_IDLE_TIMEOUT=0\nSCCACHE_IGNORE_SERVER_IO_ERROR=1\n"
  );
  assert_eq!(run.calls, "curl\nsccache --start-server\n");
  assert!(!run.log.contains(KEY) && !run.log.contains(SECRET), "{}", run.log);
}

#[test]
fn every_missing_condition_keeps_the_plain_build() {
  for (runner, reason, calls) in [
    (Runner { environment: "github-hosted", ..READY }, "not a self-hosted runner", ""),
    (Runner { environment: "", ..READY }, "not a self-hosted runner", ""),
    (Runner { key: "", secret: "", ..READY }, "no S3 credentials", ""),
    (Runner { key: "", ..READY }, "no S3 credentials", ""),
    (Runner { secret: "", ..READY }, "no S3 credentials", ""),
    (Runner { has_sccache: false, ..READY }, "no sccache on this runner", ""),
    (Runner { endpoint: "down", ..READY }, "endpoint does not answer", "curl\n"),
    (
      Runner { server: "refuses", ..READY },
      "server did not start",
      "curl\nsccache --start-server\nsccache --stop-server\n",
    ),
  ] {
    let run = start(runner);
    assert_eq!(run.code, Some(0), "{reason}: {}", run.log);
    assert!(run.log.contains("::notice::") && run.log.contains(reason), "{reason}: {}", run.log);
    assert_eq!(run.env, "", "{reason}: no variable may reach later steps");
    assert_eq!(run.output, "enabled=false\n", "{reason}");
    assert_eq!(run.calls, calls, "{reason}");
    assert!(!run.log.contains(KEY) && !run.log.contains(SECRET), "{reason}: {}", run.log);
  }
}
