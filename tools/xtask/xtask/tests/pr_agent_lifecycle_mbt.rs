// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
  sync::atomic::{AtomicUsize, Ordering},
};
use workflows_domain::{after_attempt, exit_code, preflight, run_outcome, Attempt, Outcome};

// The CI workflow replay package and xtask both run this test.
const WORKFLOW: &str = include_str!("../../../../.github/workflows/pr-agent.yml");
const ENDPOINT: &str = "endpoint-sentinel/v1/";
const TOKEN: &str = "token-sentinel";

// Each mock fails the run's secrecy checks if it inherits fd 3 or if its output reaches the runner.
const LEAK: &str = r#"#!/bin/bash
if { true >&3; } 2>/dev/null; then echo "$0" >> "$MOCK/fd3"; fi
echo "$OPENAI__API_BASE $GITHUB__USER_TOKEN" >&2
"#;
const CURL: &str = r#"echo "$*" >> "$MOCK/curl"
printf '%03d' "$HTTP_CODE"
exit "$CURL_EXIT"
"#;
const PYTHON: &str = r#"echo "$OPENAI__API_BASE $GITHUB__USER_TOKEN"
if [ "$1" = -c ]; then exit "$VERSION_EXIT"; fi
command="${*: -1}"
echo "$command" >> "$MOCK/attempts"
made=$(grep -cx "$command" "$MOCK/attempts")
[ "$made" -gt "$(sed -n "s/^$command=//p" "$MOCK/failing")" ]
"#;
const SLEEP: &str = r#"echo "$1" >> "$MOCK/sleeps"
"#;

struct Observed {
  exit: i64,
  diagnostics: Vec<String>,
  // Commands the step started, in order of their first attempt.
  ran: Vec<String>,
  attempts: Vec<i64>,
}

fn int(value: &Value) -> i64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

fn commands(command: &str) -> Vec<&str> {
  if command == "auto" {
    vec!["review"]
  } else {
    vec![command]
  }
}

fn agent_step(mutation: Option<(&str, &str)>) -> (String, String) {
  let doc: Value = pr_signal_yaml::parse(WORKFLOW.as_bytes()).unwrap();
  let step = &doc["jobs"]["agent"]["steps"][0];
  let mut run = step["run"].as_str().unwrap().to_owned();
  if let Some((from, to)) = mutation {
    assert!(run.contains(from), "{from}");
    run = run.replacen(from, to, 1);
  }
  (step["shell"].as_str().unwrap().to_owned(), run)
}

fn mock(bin: &Path, name: &str, body: &str) {
  let path = bin.join(name);
  fs::write(&path, format!("{LEAK}{body}")).unwrap();
  #[cfg(unix)]
  fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
}

// Runs the workflow's own script with the workflow's own shell, as the runner does.
fn execute(scenario: &Value, (shell, run): &(String, String)) -> Observed {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let dir = env::temp_dir().join(format!("pr-agent-{}-{}", id(), RUNS.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&dir).unwrap();
  let root = dir.as_path();
  let bin = root.join("bin");
  fs::create_dir(&bin).unwrap();
  mock(&bin, "curl", CURL);
  mock(&bin, "python3", PYTHON);
  mock(&bin, "sleep", SLEEP);
  let command = scenario["command"].as_str().unwrap();
  let names = commands(command);
  let failing: Vec<i64> = scenario["failing"].as_array().unwrap().iter().map(int).collect();
  let plan: String = names.iter().enumerate().map(|(i, n)| format!("{n}={}\n", failing.get(i).unwrap_or(&0))).collect();
  fs::write(root.join("failing"), plan).unwrap();
  let script = root.join("step.sh");
  fs::write(&script, run).unwrap();
  let summary = root.join("summary.md");
  fs::write(&summary, "").unwrap();
  let words: Vec<String> =
    shell.replace("{0}", script.to_str().unwrap()).split_whitespace().map(str::to_owned).collect();
  let endpoint = if scenario["endpoint"].as_bool().unwrap() { ENDPOINT } else { "" };
  let output = Command::new(&words[0])
    .args(&words[1..])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
    .env("MOCK", root)
    .env("OPENAI__API_BASE", endpoint)
    .env("GITHUB__USER_TOKEN", TOKEN)
    .env("PR_NUMBER", "42")
    .env("COMMAND", command)
    .env("GITHUB_SERVER_URL", "https://github.example")
    .env("GITHUB_REPOSITORY", "org/project")
    .env("GITHUB_STEP_SUMMARY", &summary)
    .env("CURL_EXIT", int(&scenario["curlExit"]).to_string())
    .env("HTTP_CODE", int(&scenario["httpCode"]).to_string())
    .env("VERSION_EXIT", if scenario["version"].as_bool().unwrap() { "0" } else { "1" })
    .output()
    .unwrap();
  let read = |name: &str| fs::read_to_string(root.join(name)).unwrap_or_default();
  let stderr = String::from_utf8(output.stderr).unwrap();
  let summary = read("summary.md");
  assert!(output.stdout.is_empty(), "client stdout reached the runner");
  assert_eq!(read("fd3"), "", "a client inherited fd 3");
  for text in [&stderr, &summary] {
    assert!(!text.contains("sentinel"), "endpoint or token leaked: {text}");
  }
  let diagnostics: Vec<String> = stderr
    .lines()
    .map(|line| {
      let (_, code) = line.split_once(" title=PR-Agent::").unwrap_or_else(|| panic!("unreviewed output: {line}"));
      assert!(line.starts_with("::warning ") || line.starts_with("::error "), "{line}");
      assert!(summary.contains(&format!("`{code}`")), "{code} missing from the step summary");
      code.split_whitespace().next().unwrap().to_owned()
    })
    .collect();
  assert_eq!(summary.is_empty(), diagnostics.is_empty());
  if scenario["endpoint"].as_bool().unwrap() && scenario["version"].as_bool().unwrap() {
    assert_eq!(read("curl").trim_end().rsplit(' ').next(), Some("endpoint-sentinel/v1/models"));
  }
  let attempts = read("attempts");
  let mut ran: Vec<&str> = vec![];
  for line in attempts.lines() {
    if !ran.contains(&line) {
      ran.push(line);
    }
  }
  let made = ran.iter().map(|n| attempts.lines().filter(|l| l == n).count() as i64).collect::<Vec<_>>();
  assert_eq!(read("sleeps").lines().count() as i64, made.iter().map(|m| m - 1).sum::<i64>());
  let ran = ran.into_iter().map(str::to_owned).collect();
  fs::remove_dir_all(root).unwrap();
  Observed { exit: i64::from(output.status.code().unwrap()), diagnostics, ran, attempts: made }
}

// The production decision for the same scenario, from workflows-domain.
fn decide(scenario: &Value) -> (i64, Option<String>, Vec<i64>) {
  let probe = u8::try_from(int(&scenario["curlExit"])).unwrap();
  let http = u16::try_from(int(&scenario["httpCode"])).unwrap();
  let found = preflight(scenario["endpoint"].as_bool().unwrap(), scenario["version"].as_bool().unwrap(), probe, http);
  let mut made = vec![];
  let mut exhausted = false;
  if found.is_none() {
    for failing in scenario["failing"].as_array().unwrap().iter().map(int) {
      let mut attempt = 1;
      loop {
        match after_attempt(attempt, i64::from(attempt) > failing) {
          | Attempt::Retry(next) => attempt = next,
          | Attempt::Succeeded => break,
          | Attempt::Exhausted => {
            exhausted = true;
            break;
          },
        }
      }
      made.push(i64::from(attempt));
    }
  }
  let outcome = run_outcome(found, exhausted);
  let code = match outcome {
    | Outcome::Pass => None,
    | Outcome::AdvisoryWarn(d) | Outcome::HardFail(d) => Some(d.code().to_owned()),
  };
  (i64::from(exit_code(outcome)), code, made)
}

fn replay(mutation: Option<(&str, &str)>) -> Result<(), usize> {
  let trace: Value = serde_json::from_str(include_str!("data/pr_agent_lifecycle.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 12);
  let step = agent_step(mutation);
  for (index, state) in states.iter().enumerate() {
    let scenario = &state["scenario"];
    let expected: Vec<String> =
      state["diagnostics"].as_array().unwrap().iter().map(|d| d.as_str().unwrap().to_owned()).collect();
    let attempts: Vec<i64> = state["attempts"].as_array().unwrap().iter().map(int).collect();
    let (exit, code, made) = decide(scenario);
    assert_eq!((exit, code.as_ref(), &made), (int(&state["exitCode"]), expected.first(), &attempts), "domain {index}");
    let ran = &commands(scenario["command"].as_str().unwrap())[..attempts.len()];
    let seen = execute(scenario, &step);
    if seen.exit != exit || seen.diagnostics != expected || seen.ran != ran || seen.attempts != attempts {
      return Err(index);
    }
  }
  Ok(())
}

#[test]
fn pr_agent_lifecycle() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_failing_advisory_outage() {
  assert_eq!(
    replay(Some(("diagnose warning \"$reason\"\n  exit 0", "diagnose warning \"$reason\"\n  exit 1"))),
    Err(4)
  );
}

#[test]
fn rejects_automatic_improve() {
  assert_eq!(replay(Some(("auto) set -- review ;;", "auto) set -- review improve ;;"))), Err(0));
}

#[test]
fn rejects_missing_retry() {
  assert_eq!(replay(Some(("for attempt in 1 2; do", "for attempt in 2; do"))), Err(1));
}
