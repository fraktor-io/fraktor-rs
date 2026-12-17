// SPDX-License-Identifier: Apache-2.0

use std::process::Command;

const TELL: &str = "typed_actor/tell_100";
const ASK: &str = "typed_actor/ask_10";
const SPAWN_STOP: &str = "typed_actor/spawn_stop";
const PING_PONG: &str = "typed_actor/ping_pong";

fn check_process(success: bool, stdout: &str, stderr: &str) -> Result<(), &'static str> {
  for output in [stdout, stderr] {
    if output.contains("panicked at") || output.contains("cannot create children while terminating or terminated") {
      return Err("caught panic");
    }
  }
  if !success {
    return Err("benchmark failed");
  }
  Ok(())
}

#[test]
fn rejects_caught_panics_on_either_stream_even_on_success() {
  for message in
    ["thread 'main' panicked at executor_value.rs", "cannot create children while terminating or terminated"]
  {
    assert_eq!(check_process(true, message, ""), Err("caught panic"));
    assert_eq!(check_process(true, "", message), Err("caught panic"));
  }
  assert!(check_process(false, "", "").is_err());
}

fn check_filter(filter: Option<&str>, expected: &[&str]) {
  let output = Command::new(env!("CARGO"))
    .args(["test", "--locked", "--offline", "--bench", "typed_actor", "--", "--bench"])
    .args(["--warm-up-time", "0.1", "--measurement-time", "0.2", "--sample-size", "10", "--nresamples", "1000"])
    .args(filter)
    .output()
    .expect("run the typed actor benchmark");
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  if let Err(reason) = check_process(output.status.success(), &stdout, &stderr) {
    panic!("{filter:?} {reason} ({})\n{stdout}\n{stderr}", output.status);
  }
  let started: Vec<_> =
    stderr.lines().filter_map(|line| line.strip_prefix("Benchmarking ")).filter(|id| !id.contains(":")).collect();
  assert_eq!(started, expected, "{filter:?}\n{stderr}");
  let measured: Vec<_> = stdout
    .lines()
    .filter_map(|line| {
      let (id, _) = line.split_once("time:")?;
      id.starts_with("typed_actor/").then_some(id.trim_end())
    })
    .collect();
  assert_eq!(measured, expected, "{filter:?}\n{stdout}");
  let shutdowns = stdout.matches("Running CoordinatedShutdown with reason [ActorSystemTerminateReason]").count();
  assert_eq!(shutdowns, expected.len(), "{filter:?}\n{stdout}");
  println!("filter={filter:?} started={started:?} measured={measured:?} shutdowns={shutdowns}");
}

#[test]
fn only_selected_systems_run_and_terminate() {
  check_filter(Some("^typed_actor/tell_100$"), &[TELL]);
  check_filter(Some("^typed_actor/ask_10$"), &[ASK]);
  check_filter(Some("^typed_actor/spawn_stop$"), &[SPAWN_STOP]);
  check_filter(Some("^typed_actor/ping_pong$"), &[PING_PONG]);
  check_filter(None, &[TELL, ASK, SPAWN_STOP, PING_PONG]);
  check_filter(Some("^typed_actor/no_match$"), &[]);
}
