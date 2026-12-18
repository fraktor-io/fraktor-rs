// SPDX-License-Identifier: Apache-2.0
//! The PR-Agent evaluation harness (#1118) end to end: census reproduction, the integer Wilson
//! rule, and the runner against a stand-in for the pinned CLI.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::OnceLock,
};

use pr_agent_eval_domain::{non_finding, wilson_lower_above_30};
use serde_json::Value;

fn binary() -> &'static Path {
  static BINARY: OnceLock<PathBuf> = OnceLock::new();
  BINARY.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "pr-agent-eval", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

fn data() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("pr-agent-eval")
}

fn eval(args: &[&str]) -> Command {
  let mut cmd = Command::new(binary());
  cmd.arg(args[0]).arg("--data").arg(data()).args(&args[1..]);
  cmd
}

fn json(output: &Output) -> Value {
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn census_reproduces_issue_1117() {
  let c = json(&eval(&["census"]).output().unwrap());
  assert_eq!((c["findings"].as_u64(), c["valid"].as_u64(), c["false"].as_u64()), (Some(162), Some(5), Some(73)));
  assert_eq!(c["precision_all"]["ci95"], serde_json::json!([0.0133, 0.0702]));
  assert_eq!(c["precision_decided"]["of"], 78);
  assert_eq!(c["precision_decided"]["ci95"], serde_json::json!([0.0277, 0.1414]));
  assert_eq!(c["unique_rate"]["ci95"], serde_json::json!([0.0034, 0.0439]));
  assert_eq!(c["false_rate"]["ci95"], serde_json::json!([0.376, 0.5275]));
  assert_eq!(
    c["patterns"],
    serde_json::json!({"confirm_request": 35, "generic_header": 9, "hypothesis_label": 11, "self_retraction": 5})
  );
  assert_eq!((c["pattern_matches"].as_u64(), c["valid_matching_patterns"].as_u64()), (Some(50), Some(0)));
  assert_eq!((c["tier1_labels"].as_u64(), c["tier2_labels"].as_u64()), (Some(66), Some(37)));
  assert_eq!(c["bar"], "rejected:PrecisionBelowHalf");
}

fn float_lower(k: u32, n: u32) -> f64 {
  let (k, n, z) = (f64::from(k), f64::from(n), 1.96_f64);
  let p = k / n;
  ((p + z * z / (2.0 * n)) - z * (p * (1.0 - p) / n + z * z / (4.0 * n * n)).sqrt()) / (1.0 + z * z / n)
}

#[test]
fn integer_wilson_rule_matches_the_interval() {
  for n in 1..=400 {
    for k in 0..=n {
      let lower = float_lower(k, n);
      if (lower - 0.3).abs() > 1e-9 {
        assert_eq!(wilson_lower_above_30(k, n - k), lower > 0.3, "{k}/{n}");
      }
    }
  }
  assert!(!wilson_lower_above_30(0, 0));
  assert!(!wilson_lower_above_30(5, 73));
}

#[test]
fn patterns_follow_the_issue_regexes() {
  assert!(non_finding("Possible Issue\n", "x"));
  assert!(!non_finding("Possible Issue in parser", "x"));
  assert!(non_finding("h", "Please Confirm that it holds"));
  assert!(non_finding("h", "ensure `x` is set"));
  assert!(!non_finding("h", "reconfirm that it holds"));
  assert!(non_finding("h", "worth verifying later"));
  assert!(non_finding("h", "Hypothesis: requires empirical verification"));
  assert!(non_finding("h", "this is rather than a correctness bug"));
  assert!(!non_finding("Off-by-one", "the loop skips the last element"));
}

/// A stand-in for `python3 -m pr_agent.cli`. It records the three isolation settings and the
/// prompt, and builds the prompt the way the 0.50.0 wheel does: the findings of an earlier
/// PR-Agent comment are added only when publishing, persistent state and a previous-findings
/// budget are all on. It also echoes the endpoint, the model and the token into its stdout,
/// stderr and model output. Like the wheel's parser, it fails when `--json-output` follows the
/// command.
const STUB: &str = r#"#!/bin/sh
for arg in "$@"; do case "$arg" in --json-output=*) [ -z "$cmd" ] || exit 2; out="${arg#--json-output=}";; --pr_url=*) url="${arg#--pr_url=}";; review|improve) cmd="$arg";; esac; done
printf '%s %s %s\n' "$CONFIG__PUBLISH_OUTPUT" "$PR_REVIEWER__PERSISTENT_FINDING_STATE" "$PR_REVIEWER__MAX_PREVIOUS_FINDINGS_CHARS" >> "$STUB_DIR/settings"
printf '%s\n' "${PR_REVIEWER__EXTRA_INSTRUCTIONS:-unset}" >> "$STUB_DIR/instructions"
printf '%s\n' "${OPENAI__KEY:-missing}" >> "$STUB_DIR/keys"
repo=$(printf '%s' "$url" | sed -e 's#^https://github.com/##' -e 's#/pull/.*##')
prompt="diff"
if [ "$CONFIG__PUBLISH_OUTPUT" != false ] && [ "$PR_REVIEWER__PERSISTENT_FINDING_STATE" != false ] && [ "${PR_REVIEWER__MAX_PREVIOUS_FINDINGS_CHARS:-8000}" != 0 ] && [ -f "$STUB_DIR/comment" ]; then
  prompt="$prompt $(cat "$STUB_DIR/comment")"
fi
printf '%s\n' "$prompt" >> "$STUB_DIR/prompts"
echo "$OPENAI__API_BASE $CONFIG__MODEL"; echo "$GITHUB__USER_TOKEN" >&2
leak="calls $OPENAI__API_BASE/models as $CONFIG__MODEL with $GITHUB__USER_TOKEN on $url in $repo"
if [ "$cmd" = review ]; then
  body="{\"review\": {\"key_issues_to_review\": [{\"relevant_file\": \"a.rs\", \"issue_header\": \"Leak\", \"issue_content\": \"$leak\", \"start_line\": 3, \"end_line\": 4}]}, \"usage\": {\"prompt_tokens\": 1}}"
else
  body="{\"code_suggestions\": [{\"relevant_file\": \"b.rs\", \"relevant_lines_start\": \"7\", \"relevant_lines_end\": 9, \"one_sentence_summary\": \"Leak\", \"suggestion_content\": \"$leak\", \"score\": 6}]}"
fi
printf '%s' "$body" | tee -a "$STUB_DIR/raw" > "$out"
"#;

struct Runner {
  root:     PathBuf,
  endpoint: String,
  model:    String,
  token:    String,
}

impl Runner {
  fn new(name: &str) -> Self {
    let root = env::temp_dir().join(format!("pr-agent-eval-{name}-{}", id()));
    fs::create_dir_all(root.join("stub")).unwrap();
    let stub = root.join("pr-agent");
    fs::write(&stub, STUB).unwrap();
    #[cfg(unix)]
    {
      use std::os::unix::fs::PermissionsExt;
      fs::set_permissions(&stub, fs::Permissions::from_mode(0o755)).unwrap();
    }
    Self {
      endpoint: ["http://", "endpoint", ".invalid:8000/v1"].concat(),
      model: ["eval-", "model-x"].concat(),
      token: ["tok", "en-abc"].concat(),
      root,
    }
  }

  fn run(&self, arm: &str, out: &str) -> Output {
    self.run_tier(arm, out, "1", &[])
  }

  fn run_tier(&self, arm: &str, out: &str, tier: &str, extra: &[&str]) -> Output {
    eval(&["run", "--arm", arm, "--run", "1", "--tier", tier])
      .args(extra)
      .arg("--out")
      .arg(self.root.join(out))
      .env("PR_AGENT_EVAL_PYTHON", self.root.join("pr-agent"))
      .env("STUB_DIR", self.root.join("stub"))
      .env("OPENAI__API_BASE", &self.endpoint)
      .env("CONFIG__MODEL", &self.model)
      .env("GITHUB__USER_TOKEN", &self.token)
      .env("CONFIG__PUBLISH_OUTPUT", "true")
      .env("PR_REVIEWER__EXTRA_INSTRUCTIONS", "operator shell")
      .output()
      .unwrap()
  }

  fn stub(&self, file: &str) -> String {
    fs::read_to_string(self.root.join("stub").join(file)).unwrap_or_default()
  }

  fn stored(&self, out: &str) -> String {
    let dir = self.root.join(out).join("A0/run-1");
    let mut names: Vec<_> = fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).collect();
    names.sort();
    names.iter().map(|p| fs::read_to_string(p).unwrap()).collect()
  }
}

impl Drop for Runner {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.root).ok();
  }
}

#[test]
fn every_arm_runs_isolated_from_earlier_reviews() {
  let runner = Runner::new("isolation");
  assert!(runner.run("A0", "fresh").status.success());
  let fresh = runner.stub("prompts");
  fs::write(runner.root.join("stub/comment"), "earlier finding F001").unwrap();
  assert!(runner.run("A0", "primed").status.success());
  let primed = runner.stub("prompts")[fresh.len()..].to_owned();
  assert_eq!(fresh.lines().count(), 34);
  assert_eq!(primed, fresh, "an existing PR-Agent comment changed the prompt");
  assert!(runner.stub("settings").lines().all(|l| l == "false false 0"));
  assert!(runner.stub("keys").lines().all(|l| l == "unused"), "a runner without a key gets the placeholder");
  assert!(!runner.stub("instructions").contains("operator shell"));
  assert_eq!(runner.stored("fresh"), runner.stored("primed"));

  let out = format!("--json-output={}", runner.root.join("direct.json").display());
  let direct = |args: [&str; 2]| {
    Command::new(runner.root.join("pr-agent"))
      .args(args)
      .env("STUB_DIR", runner.root.join("stub"))
      .env("CONFIG__PUBLISH_OUTPUT", "true")
      .status()
      .unwrap()
  };
  assert_eq!(direct(["review", &out]).code(), Some(2), "--json-output after the command is not parsed");
  assert!(direct([&out, "review"]).success());
  assert_eq!(
    runner.stub("prompts").lines().last(),
    Some("diff earlier finding F001"),
    "the stand-in must be primeable"
  );
}

#[test]
fn stored_output_and_logs_never_carry_the_endpoint() {
  let runner = Runner::new("secrets");
  let output = runner.run("A0", "out");
  assert!(output.status.success());
  let raw = runner.stub("raw");
  let host = ["endpoint", ".invalid"].concat();
  let host = host.as_str();
  for secret in [runner.endpoint.as_str(), host, &runner.model, &runner.token] {
    assert!(raw.contains(secret), "negative control: the stand-in leaks {secret}");
  }
  let stored = runner.stored("out");
  let logs = [output.stdout, output.stderr].concat();
  for secret in [runner.endpoint.as_str(), host, &runner.model, &runner.token] {
    assert!(!stored.contains(secret), "stored output carries {secret}");
    assert!(!String::from_utf8_lossy(&logs).contains(secret), "logs carry {secret}");
  }
  assert!(!stored.contains("prompt_tokens"), "only model output is stored");
  let rows: Value = json(&eval(&["rows"]).arg(runner.root.join("out/A0/run-1")).output().unwrap());
  let first = &rows[0];
  assert_eq!(
    (first["entry"].as_str(), first["command"].as_str(), first["path"].as_str(), &first["lines"]),
    (Some("t1-961"), Some("review"), Some("a.rs"), &serde_json::json!([3, 4]))
  );
  assert_eq!(
    first["text"],
    "calls [redacted] as [redacted] with [redacted] on https://github.com/fraktor-io/fraktor-rs/pull/961 in \
     fraktor-io/fraktor-rs"
  );
  assert_eq!((&rows[1]["lines"], rows[1]["self_score"].as_u64()), (&serde_json::json!([7, 9]), Some(6)));
}

#[test]
fn arms_cannot_weaken_isolation_or_carry_secrets() {
  let root = env::temp_dir().join(format!("pr-agent-eval-arms-{}", id()));
  fs::create_dir_all(&root).unwrap();
  fs::copy(data().join("manifest.json"), root.join("manifest.json")).unwrap();
  for (key, value) in
    [("PR_REVIEWER__PERSISTENT_FINDING_STATE", "true"), ("OPENAI__API_BASE", "x"), ("OPENAI__KEY", "arm-key")]
  {
    let arms = serde_json::json!({"arms": {"A0": {"extends": null, "env": {key: value}}}});
    fs::write(root.join("arms.json"), arms.to_string()).unwrap();
    let output = Command::new(binary())
      .args(["run", "--arm", "A0", "--run", "1", "--out"])
      .arg(root.join("out"))
      .arg("--data")
      .arg(&root)
      .output()
      .unwrap();
    assert!(!output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stderr).trim(), format!("pr-agent-eval: arm may not set {key}"));
  }
  let m1 = eval(&["run", "--arm", "M1", "--run", "1", "--out"]).arg(root.join("out")).output().unwrap();
  assert_eq!(String::from_utf8_lossy(&m1.stderr).trim(), "pr-agent-eval: this arm needs --best <arm>");
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn sandbox_repository_never_reaches_stored_output() {
  let runner = Runner::new("sandbox");
  let repo = ["eval-owner/", "sandbox-x"].concat();
  let manifest: Value = serde_json::from_str(&fs::read_to_string(data().join("manifest.json")).unwrap()).unwrap();
  let map: serde_json::Map<String, Value> = manifest["tier2"]
    .as_array()
    .unwrap()
    .iter()
    .enumerate()
    .map(|(i, e)| (e["pr"].to_string(), Value::from(format!("https://github.com/{repo}/pull/{}", i + 1))))
    .collect();
  let map_path = runner.root.join("sandbox.json");
  fs::write(&map_path, Value::Object(map).to_string()).unwrap();
  let output = runner.run_tier("A0", "out", "2", &["--sandbox", map_path.to_str().unwrap()]);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  assert!(
    runner.stub("raw").contains(&format!("in {repo}")),
    "negative control: the stand-in leaks the bare repository"
  );
  let stored = runner.stored("out");
  assert!(stored.contains("Leak"));
  assert!(!stored.contains(&repo), "stored output carries the sandbox repository");
  assert!(!stored.contains("sandbox-x"), "stored output carries the sandbox name");
  let logs = [output.stdout, output.stderr].concat();
  assert!(!String::from_utf8_lossy(&logs).contains("sandbox-x"), "logs carry the sandbox name");
}
