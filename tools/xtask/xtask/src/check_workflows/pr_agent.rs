// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
use std::error::Error;
use workflows_domain::{fails_closed, Diagnostic, MAX_ATTEMPTS};

const SHELL: &str = "bash --noprofile --norc -o pipefail {0}";
const REQUIRED: &[&str] = &[
  "exec 3>&2\n",
  "exec >/dev/null 2>&1\n",
  "echo \"::$1 title=PR-Agent::$2\" >&3\n",
  ">> \"${GITHUB_STEP_SUMMARY:-/dev/null}\"\n",
  "curl -s -o /dev/null -w '%{http_code}' --connect-timeout 3 --max-time 5 ",
  "3>&-) ||\ncurl_exit=$?\n",
  "diagnose warning \"$reason\"\nexit 0\n",
  "if python3 -m pr_agent.cli ",
];
// The live PR must be open, target main, and come from this repository. Drafts qualify.
const AUTHORIZE: &[&str] = &[
  "--jq 'select(.state == \"open\" and .base.ref == \"main\") | .head.repo.full_name')\n",
  "if [[ \"$head_repo\" == \"$GITHUB_REPOSITORY\" ]]; then\n",
];
// Commands that start a process which could write to the runner if it inherited fd 3.
const CLIENTS: &[&str] = &["python3", "curl", "sleep"];
// Settings that keep every finding in a summary comment, so no review thread can hold a pull request.
const NON_BLOCKING: &[(&str, &str)] =
  &[("PR_REVIEWER__INLINE_KEY_ISSUES", "false"), ("PR_CODE_SUGGESTIONS__DUAL_PUBLISHING_SCORE_THRESHOLD", "-1")];
const AUTO_COMMANDS: &str = "auto) set -- review ;;\n";

/// Keeps the agent step's preflight, bounded retry, fixed diagnostics, and advisory isolation in place.
pub(super) fn check(doc: &Value) -> Result<(), Box<dyn Error>> {
  let guard =
    doc["jobs"]["authorize"]["steps"][0]["run"].as_str().ok_or("pr-agent.yml: authorize step has no script")?;
  let guard = guard.lines().map(str::trim).collect::<Vec<_>>().join("\n") + "\n";
  if let Some(fragment) = AUTHORIZE.iter().find(|fragment| !guard.contains(*fragment)) {
    return Err(format!("pr-agent.yml: PR authorization changed: {}", fragment.trim()).into());
  }
  let step = &doc["jobs"]["agent"]["steps"][0];
  if step["shell"] != SHELL {
    return Err("pr-agent.yml: agent step must run without errexit until the endpoint check".into());
  }
  for (key, value) in NON_BLOCKING {
    if step["env"][key] != *value {
      return Err(format!("pr-agent.yml: output must not open review threads: {key} must be '{value}'").into());
    }
  }
  let run = step["run"].as_str().ok_or("pr-agent.yml: agent step has no script")?;
  let lines: Vec<&str> = run.lines().map(str::trim).collect();
  let script = lines.join("\n") + "\n";
  let attempts: Vec<String> = (1..=MAX_ATTEMPTS).map(|n| n.to_string()).collect();
  let retry = [format!("for attempt in {}; do\n", attempts.join(" ")), format!("(( attempt == {MAX_ATTEMPTS} ))")];
  for fragment in REQUIRED.iter().copied().chain(retry.iter().map(String::as_str)) {
    if !script.contains(fragment) {
      return Err(format!("pr-agent.yml: missing preflight or isolation: {}", fragment.trim()).into());
    }
  }
  if !script.contains(AUTO_COMMANDS) {
    return Err("pr-agent.yml: automatic run must be review only".into());
  }
  for diagnostic in Diagnostic::ALL {
    let code = diagnostic.code();
    let emitted = match diagnostic {
      | Diagnostic::CommandFailed => format!("diagnose warning \"{code} command=$command\"\n"),
      | _ if fails_closed(diagnostic) => format!("diagnose error {code}\nexit 1\n"),
      | _ => format!("reason={code} ;;\n"),
    };
    if !script.contains(&emitted) {
      return Err(format!("pr-agent.yml: diagnostic {code} is not emitted as reviewed").into());
    }
  }
  for (index, line) in lines.iter().enumerate() {
    if line.starts_with('#') {
      continue;
    }
    let words: Vec<&str> = line.split_whitespace().collect();
    let starts_client = words.iter().any(|word| {
      let command = word.rsplit("$(").next().unwrap_or(word).trim_start_matches(['"', '\'']);
      CLIENTS.contains(&command)
    });
    if starts_client && !line.contains("3>&-") {
      return Err(format!("pr-agent.yml: client keeps fd 3: {line}").into());
    }
    if line.contains(">&3") && !line.starts_with("echo \"::$1 title=PR-Agent::$2\"") {
      return Err(format!("pr-agent.yml: unreviewed runner output: {line}").into());
    }
    let hard_fail = index > 0 && lines[index - 1].starts_with("diagnose error ");
    let failing = words.windows(2).any(|pair| pair[0] == "exit" && pair[1] != "0");
    if failing && !(*line == "exit 1" && hard_fail) {
      return Err(format!("pr-agent.yml: advisory failure can fail main: {line}").into());
    }
  }
  Ok(())
}
