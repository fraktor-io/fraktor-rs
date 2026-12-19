// SPDX-License-Identifier: Apache-2.0
//! Pins every key and value of `.github/workflows/claude-review.yml` except the review prompt's
//! wording. YAML comments and the spacing inside a `claude_args` line carry no meaning and are not
//! compared.
//! A change fails with the path of the first differing value, so a reviewer sees what moved.
use claude_review_domain::{literal_read, SecretRead, SecretSelector, SCOPE};
use serde_json::{json, Value};
use std::error::Error;

type Check = Result<(), Box<dyn Error>>;

const NUMBER: &str = "${{ github.event.pull_request.number }}";
/// Same-repository pull requests only; GitHub gives a fork's `pull_request` run no secrets anyway.
const AUTHORIZE: &str = "github.event.pull_request.head.repo.full_name == github.repository";
const RUN: &str = "needs.gate.outputs.run == 'true'";
/// Only runs the gate lets review share a group, so a skipping run cannot cancel a review.
const REVIEWING: &str = "${{ needs.gate.outputs.run == 'true' && 'review' || github.run_id }}";
/// The secret an attempt step uses: a static map from the key the gate put in `place` of its try
/// order to that secret's literal name. A dynamic `secrets[...]` makes Actions send the runner
/// every organization and repository secret; literal names send only these three.
fn key_for(place: u8) -> String {
  let pick = |key: u8| format!("(needs.gate.outputs.key_{place} == '{key}' && secrets.CLAUDE_API_KEY_{key})");
  format!("${{{{ {} || {} || {} || '' }}}}", pick(1), pick(2), pick(3))
}

/// The gate reads only whether each secret is registered.
fn registered(place: u8) -> String {
  format!("${{{{ secrets.CLAUDE_API_KEY_{place} != '' }}}}")
}

/// Whether a secret starts like a Console API key: a boolean, never the value.
fn api_prefix(key: u8) -> String {
  format!("${{{{ startsWith(secrets.CLAUDE_API_KEY_{key}, 'sk-ant-api') }}}}")
}

/// Whether a secret holds a space, a line break or a tab. The control characters come from
/// `fromJSON` of a JSON literal, so the secret itself is only compared, never serialized.
fn whitespace(key: u8) -> String {
  let secret = format!("secrets.CLAUDE_API_KEY_{key}");
  let has = |c: &str| format!("contains({secret}, fromJSON('\"\\{c}\"'))");
  format!("${{{{ contains({secret}, ' ') || {} || {} || {} }}}}", has("n"), has("r"), has("t"))
}
const TOKEN: &str = "${{ github.token }}";
const SHA: &str = "${{ needs.gate.outputs.sha }}";
/// The only flags the model session gets, in order. No flag may use the `--flag=value` form,
/// which the action also accepts.
const ARGS: [(&str, &str); 7] = [
  ("--model", "${{ needs.gate.outputs.model }}"),
  ("--max-turns", "8"),
  ("--max-budget-usd", "5"),
  ("--permission-mode", "default"),
  ("--setting-sources", "user"),
  (
    "--disallowedTools",
    "\"Bash,Edit,Write,NotebookEdit,WebFetch,WebSearch,Read(./.git/**),Read(//proc/**),Read(~/work/_temp/**)\"",
  ),
  ("--json-schema", "'{\"type\":\"object\",\"properties\":{\"summary\":{\"type\":\"string\"}},\"required\":[\"summary\"]}'"),
];

fn fail(what: &str) -> Box<dyn Error> {
  format!("claude-review.yml: {what}").into()
}

fn ensure(ok: bool, what: &str) -> Check {
  if ok {
    Ok(())
  } else {
    Err(fail(what))
  }
}

/// The path of the first value that differs, or `None` when both are equal. A key present on one
/// side only differs even when its value is null, so a bare `merge_group:` or input counts.
fn differ(path: &str, actual: &Value, expected: &Value) -> Option<String> {
  match (actual, expected) {
    | (Value::Object(a), Value::Object(e)) => a.keys().chain(e.keys()).find_map(|key| match (a.get(key), e.get(key)) {
      | (Some(a), Some(e)) => differ(&format!("{path}.{key}"), a, e),
      | _ => Some(format!("{path}.{key}")),
    }),
    | (Value::Array(a), Value::Array(e)) if a.len() == e.len() => {
      a.iter().zip(e).enumerate().find_map(|(i, (a, e))| differ(&format!("{path}[{i}]"), a, e))
    },
    | _ => (actual != expected).then(|| path.to_owned()),
  }
}

fn same(path: &str, actual: &Value, expected: &Value) -> Check {
  match differ(path, actual, expected) {
    | Some(at) => Err(fail(&format!("{at} differs from the reviewed contract"))),
    | None => Ok(()),
  }
}

/// Every step reports its own failure without failing its job, and has a timeout.
fn step(timeout: u64, body: Value) -> Value {
  let mut step = serde_json::Map::new();
  step.insert("continue-on-error".into(), json!(true));
  step.insert("timeout-minutes".into(), json!(timeout));
  step.extend(body.as_object().cloned().unwrap_or_default());
  Value::Object(step)
}

fn gate() -> Value {
  let outputs = ["run", "number", "sha", "base"].map(|key| (key, format!("${{{{ steps.gate.outputs.{key} }}}}")));
  let mut outputs: serde_json::Map<String, Value> = outputs.into_iter().map(|(k, v)| (k.to_owned(), json!(v))).collect();
  for key in ["order", "key_1", "key_2", "key_3", "model", "checks"] {
    outputs.insert(key.into(), json!(format!("${{{{ steps.gate.outputs.{key} }}}}")));
  }
  outputs.insert("artifact".into(), json!("${{ steps.package.outputs.artifact-id }}"));
  outputs.insert("digest".into(), json!("${{ steps.hash.outputs.digest }}"));
  json!({
    "name": "Claude review gate", "if": AUTHORIZE, "runs-on": "ubuntu-latest", "timeout-minutes": 25,
    "permissions": {"contents": "read", "issues": "read", "pull-requests": "read"},
    "outputs": outputs,
    "steps": [
      step(1, json!({"id": "source",
        "run": "gh api \"repos/$GITHUB_REPOSITORY/commits/main\" --jq '\"main=\" + .sha' >> \"$GITHUB_OUTPUT\"",
        "env": {"GH_TOKEN": TOKEN}})),
      step(2, json!({"run": "gh api \"repos/$GITHUB_REPOSITORY/tarball/$SOURCE\" > \"$RUNNER_TEMP/main.tar.gz\"",
        "env": {"SOURCE": "${{ steps.source.outputs.main }}", "GH_TOKEN": TOKEN}})),
      step(1, json!({"run": "tar -xzf \"$RUNNER_TEMP/main.tar.gz\" --strip-components=1 --wildcards '*/tools/xtask/*' '*/tools/quint-shards-domain/*'"})),
      step(12, json!({"run": "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask"})),
      step(1, json!({"id": "hash",
        "run": "echo \"digest=$(sha256sum tools/xtask/target/debug/xtask | cut -d' ' -f1)\" >> \"$GITHUB_OUTPUT\""})),
      step(2, json!({"id": "gate", "run": "UNIX_SECONDS=\"$(date +%s)\" tools/xtask/target/debug/xtask claude-review gate",
        "env": {"GH_TOKEN": TOKEN, "KEY_1_SET": registered(1), "KEY_2_SET": registered(2), "KEY_3_SET": registered(3),
          "KEY_1_API_PREFIX": api_prefix(1), "KEY_2_API_PREFIX": api_prefix(2), "KEY_3_API_PREFIX": api_prefix(3),
          "KEY_1_WHITESPACE": whitespace(1), "KEY_2_WHITESPACE": whitespace(2), "KEY_3_WHITESPACE": whitespace(3),
          "MODEL": "${{ vars.CLAUDE_REVIEW_MODEL }}"}})),
      step(2, json!({"id": "package", "if": "steps.gate.outputs.run == 'true'",
        "uses": "actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02",
        "with": {"name": "claude-review-xtask-${{ github.run_id }}-${{ github.run_attempt }}",
          "path": "tools/xtask/target/debug/xtask", "if-no-files-found": "error", "retention-days": 1}})),
    ],
  })
}

/// One attempt: the review action with the key in `place` of the gate's try order.
fn attempt(place: u8, condition: String, with: &Value) -> Value {
  step(10, json!({"id": format!("attempt{place}"), "if": condition,
    "uses": "anthropics/claude-code-action@bbf0250c9672175517039bce8e01e0ec1dfc7b23",
    "with": {"anthropic_api_key": key_for(place), "github_token": TOKEN, "allow_fork_prs": "false",
      "prompt": with["prompt"], "claude_args": with["claude_args"]}}))
}

/// After attempt `tried`, the trusted xtask decides whether the next attempt runs.
fn next(tried: u8) -> Value {
  step(1, json!({"id": format!("next{tried}"),
    "if": format!("steps.attempt{tried}.outcome != 'skipped' && steps.verify.outcome == 'success'"),
    "run": "\"$RUNNER_TEMP/claude-review-bin/xtask\" claude-review next",
    "env": {"ORDER": "${{ needs.gate.outputs.order }}", "TRIED": tried.to_string(),
      "CONCLUSION": format!("${{{{ steps.attempt{tried}.outputs.conclusion }}}}"),
      "EXECUTION_FILE": format!("${{{{ steps.attempt{tried}.outputs.execution_file }}}}"),
      "CHECKS": "${{ needs.gate.outputs.checks }}"}}))
}

/// The review job with the prompt and `claude_args` of the first attempt, which `review_args` and
/// `prompt` check on their own; the other two attempts must carry the same.
fn review(actual: &Value) -> Value {
  let with = &actual["steps"][4]["with"];
  let summary = "${{ steps.next1.outputs.report == 'reviewed' && steps.attempt1.outputs.structured_output || steps.next2.outputs.report == 'reviewed' && steps.attempt2.outputs.structured_output || steps.next3.outputs.report == 'reviewed' && steps.attempt3.outputs.structured_output }}";
  let failure = "${{ steps.next3.outputs.report == 'failed' && steps.next3.outputs.failure || steps.next2.outputs.report == 'failed' && steps.next2.outputs.failure || steps.next1.outputs.report == 'failed' && steps.next1.outputs.failure }}";
  json!({
    "name": "Claude review", "needs": "gate", "runs-on": "ubuntu-latest", "timeout-minutes": 45,
    "permissions": {"contents": "read", "pull-requests": "read"},
    "concurrency": {"group": format!("claude-review-{NUMBER}-{REVIEWING}"), "cancel-in-progress": true},
    "outputs": {"summary": summary, "failure": failure, "report": "${{ steps.next3.outputs.report || steps.next2.outputs.report || steps.next1.outputs.report }}"},
    "steps": [
      step(3, json!({"id": "checkout", "if": RUN,
        "uses": "actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803",
        "with": {"ref": SHA, "fetch-depth": 1, "persist-credentials": false}})),
      step(2, json!({"if": RUN, "uses": "actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093",
        "with": {"artifact-ids": "${{ needs.gate.outputs.artifact }}", "path": "${{ runner.temp }}/claude-review-bin",
          "merge-multiple": true}})),
      step(1, json!({"id": "verify", "if": RUN, "working-directory": "${{ runner.temp }}/claude-review-bin",
        "run": "echo \"$DIGEST  xtask\" | sha256sum --check --strict - && chmod +x xtask",
        "env": {"DIGEST": "${{ needs.gate.outputs.digest }}"}})),
      // The trusted xtask, not a shell redirect, writes into the checkout the pull request controls.
      step(1, json!({"id": "prepare",
        "if": format!("{RUN} && steps.checkout.outcome == 'success' && steps.verify.outcome == 'success'"),
        "run": "\"$RUNNER_TEMP/claude-review-bin/xtask\" claude-review prepare",
        "env": {"BASE": "${{ needs.gate.outputs.base }}", "SHA": SHA, "GH_TOKEN": TOKEN}})),
      attempt(1, format!("{RUN} && steps.prepare.outcome == 'success'"), with),
      next(1),
      attempt(2, "steps.next1.outputs.go == 'true'".into(), with),
      next(2),
      attempt(3, "steps.next2.outputs.go == 'true'".into(), with),
      next(3),
    ],
  })
}

fn post() -> Value {
  json!({
    "name": "Claude review post", "needs": ["gate", "review"], "runs-on": "ubuntu-latest", "timeout-minutes": 10,
    "permissions": {"pull-requests": "write"},
    "steps": [
      step(2, json!({"if": RUN, "uses": "actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093",
        "with": {"artifact-ids": "${{ needs.gate.outputs.artifact }}", "merge-multiple": true}})),
      step(1, json!({"id": "verify", "if": RUN,
        "run": "echo \"$DIGEST  xtask\" | sha256sum --check --strict - && chmod +x xtask",
        "env": {"DIGEST": "${{ needs.gate.outputs.digest }}"}})),
      step(2, json!({"if": format!("{RUN} && steps.verify.outcome == 'success'"), "run": "./xtask claude-review post",
        "env": {"GH_TOKEN": TOKEN, "PR_NUMBER": "${{ needs.gate.outputs.number }}", "SHA": SHA,
          "REPORT": "${{ needs.review.outputs.report }}", "FAILURE": "${{ needs.review.outputs.failure }}",
          "SUMMARY": "${{ needs.review.outputs.summary }}"}})),
    ],
  })
}

fn review_args(args: &str) -> Check {
  let mut seen: Vec<&str> = vec![];
  for line in args.lines().map(str::trim).filter(|line| !line.is_empty()) {
    let (flag, value) = line.split_once(' ').unwrap_or((line, ""));
    ensure(!flag.contains('='), "claude_args must not use --flag=value")?;
    let expected = ARGS.iter().find(|(name, _)| *name == flag);
    let Some((_, expected)) = expected else { return Err(fail(&format!("unreviewed claude_args flag {flag}"))) };
    ensure(!seen.contains(&flag), &format!("duplicate claude_args flag {flag}"))?;
    ensure(value.trim() == *expected, &format!("claude_args {flag} changed"))?;
    seen.push(flag);
  }
  let order: Vec<&str> = ARGS.iter().map(|(name, _)| *name).collect();
  if let Some((missing, _)) = ARGS.iter().find(|(name, _)| !seen.contains(name)) {
    return Err(fail(&format!("missing claude_args flag {missing}")));
  }
  ensure(seen == order, "claude_args order changed")
}

/// Every `${{ ... }}` in the prompt is the gate SHA, so no event text reaches the model.
fn prompt(text: &str) -> Check {
  let interpolated = text.match_indices("${{").count();
  ensure(interpolated == text.matches(SHA).count(), "the prompt may interpolate only the gate SHA")
}

/// `secrets` as a word, so `secrets.X`, `secrets['X']` and `toJSON(secrets)` all count.
fn names_secrets(text: &str) -> bool {
  let word = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
  text.match_indices("secrets").any(|(at, found)| {
    !text[..at].ends_with(word) && !text[at + found.len()..].starts_with(word)
  })
}

/// The key reaches only the gate, as a presence test, and the review action.
fn secrets(path: &str, value: &Value, found: &mut Vec<String>) {
  match value {
    | Value::Object(map) => map.iter().for_each(|(k, v)| secrets(&format!("{path}.{k}"), v, found)),
    | Value::Array(items) => items.iter().enumerate().for_each(|(i, v)| secrets(&format!("{path}[{i}]"), v, found)),
    | Value::String(text) if names_secrets(text) => found.push(path.to_owned()),
    | _ => (),
  }
}

/// A workflow-level `env`, `defaults`, `run-name` or `concurrency` would reach every job, so none
/// may exist.
const TOP: [&str; 4] = ["name", "on", "permissions", "jobs"];

pub(super) fn check(doc: &Value) -> Check {
  let top = doc.as_object().ok_or_else(|| fail("not a mapping"))?;
  if let Some(key) = top.keys().find(|key| !TOP.contains(&key.as_str())) {
    return Err(fail(&format!("unreviewed top-level key {key}")));
  }
  if let Some(key) = TOP.iter().find(|key| !top.contains_key(**key)) {
    return Err(fail(&format!("missing top-level key {key}")));
  }
  let mut read = vec![];
  expressions("", doc, &mut read);
  ensure(
    read.iter().all(|expression| reads_secrets_literally(expression)),
    "may read a secret only by a literal name and never inside toJSON",
  )?;
  same("name", &doc["name"], &json!("Claude Review"))?;
  let on = &doc["on"];
  // A comment, `pull_request_target` or `workflow_run` event runs with the base branch's secrets
  // for a pull request another author controls, so a job that holds a key would act on its code.
  if let Some(event) = on.as_object().into_iter().flat_map(|events| events.keys()).find(|event| *event != "pull_request") {
    return Err(fail(&format!("only pull_request may start a review, not {event}")));
  }
  ensure(!on["pull_request"]["types"].to_string().contains("synchronize"), "synchronize must not trigger a review")?;
  ensure(on["pull_request"]["paths"] == json!(SCOPE), "paths differ from claude_review_domain::SCOPE")?;
  let triggers = json!({
    "pull_request": {"branches": ["main"], "types": ["opened", "ready_for_review"], "paths": SCOPE},
  });
  same("on", on, &triggers)?;
  let mut found = vec![];
  secrets("", doc, &mut found);
  // The gate sees only booleans computed from each key: registered, prefix and whitespace.
  let allowed = [
    ".jobs.gate.steps[5].env.KEY_1_API_PREFIX",
    ".jobs.gate.steps[5].env.KEY_1_SET",
    ".jobs.gate.steps[5].env.KEY_1_WHITESPACE",
    ".jobs.gate.steps[5].env.KEY_2_API_PREFIX",
    ".jobs.gate.steps[5].env.KEY_2_SET",
    ".jobs.gate.steps[5].env.KEY_2_WHITESPACE",
    ".jobs.gate.steps[5].env.KEY_3_API_PREFIX",
    ".jobs.gate.steps[5].env.KEY_3_SET",
    ".jobs.gate.steps[5].env.KEY_3_WHITESPACE",
    ".jobs.review.steps[4].with.anthropic_api_key",
    ".jobs.review.steps[6].with.anthropic_api_key",
    ".jobs.review.steps[8].with.anthropic_api_key",
  ];
  ensure(found == allowed, "the API key is referenced outside the gate presence tests and the attempt steps")?;
  same("permissions", &doc["permissions"], &json!({}))?;
  let jobs = doc["jobs"].as_object().ok_or_else(|| fail("missing jobs"))?;
  ensure(jobs.keys().eq(["gate", "post", "review"]), "only the gate, review and post jobs may run")?;
  for (name, job) in jobs {
    let steps = job["steps"].as_array().map(Vec::as_slice).unwrap_or_default();
    let total: u64 = steps.iter().map(|step| step["timeout-minutes"].as_u64().unwrap_or(u64::MAX / 64)).sum();
    let limit = job["timeout-minutes"].as_u64().unwrap_or_default();
    ensure(total < limit, &format!("step timeouts of jobs.{name} must sum below its timeout"))?;
  }
  let actual = &doc["jobs"]["review"];
  same("jobs.gate", &doc["jobs"]["gate"], &gate())?;
  review_args(actual["steps"][4]["with"]["claude_args"].as_str().ok_or_else(|| fail("missing claude_args"))?)?;
  prompt(actual["steps"][4]["with"]["prompt"].as_str().ok_or_else(|| fail("missing prompt"))?)?;
  same("jobs.review", actual, &review(actual))?;
  same("jobs.post", &doc["jobs"]["post"], &post())
}

/// The key contract covers claude-review.yml alone, so no other workflow may name a key, in any
/// letter case as GitHub matches secret names, nor read `secrets` other than by a literal name:
/// the whole context (`toJSON(secrets)`, `secrets.*`), a computed index, or `secrets: inherit` to a
/// called workflow reaches a key without naming it.
pub(super) fn other_workflow(name: &str, text: &str) -> Check {
  if text.to_ascii_lowercase().contains("claude_api_key") {
    return Err(format!("{name}: only claude-review.yml may reference CLAUDE_API_KEY_").into());
  }
  let doc: Value = pr_signal_yaml::parse(text.as_bytes())?;
  if inherits_secrets(&doc) {
    return Err(format!("{name}: may not pass secrets: inherit outside claude-review.yml").into());
  }
  let mut found = vec![];
  expressions("", &doc, &mut found);
  if found.iter().any(|expression| !reads_secrets_literally(expression)) {
    return Err(format!("{name}: may read a secret only by a literal name and never inside toJSON").into());
  }
  Ok(())
}

/// The expression text of every string: all of an `if`, and each `${{ ... }}` elsewhere.
fn expressions<'a>(key: &str, value: &'a Value, found: &mut Vec<&'a str>) {
  match value {
    | Value::Object(map) => map.iter().for_each(|(k, v)| expressions(k, v, found)),
    | Value::Array(items) => items.iter().for_each(|v| expressions(key, v, found)),
    | Value::String(text) if key == "if" => found.push(text),
    | Value::String(text) => {
      let mut rest = text.as_str();
      while let Some(start) = rest.find("${{") {
        let inner = &rest[start + 3..];
        let end = expression_end(inner);
        found.push(&inner[..end]);
        rest = &inner[end..];
      }
    },
    | _ => (),
  }
}

/// Where the expression at the start of `text` ends: the first `}}` outside a quoted literal, as
/// GitHub reads it, so `format('}}{0}', ...)` does not end it early.
fn expression_end(text: &str) -> usize {
  let bytes = text.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    match bytes[i] {
      | b'\'' => {
        i += 1;
        while i < bytes.len() && !(bytes[i] == b'\'' && bytes.get(i + 1) != Some(&b'\'')) {
          i += if bytes[i] == b'\'' { 2 } else { 1 };
        }
        i += 1;
      },
      | b'}' if bytes.get(i + 1) == Some(&b'}') => return i,
      | _ => i += 1,
    }
  }
  bytes.len()
}

/// Whether any `secrets:` in `value` is `inherit`, which hands a called workflow every secret.
fn inherits_secrets(value: &Value) -> bool {
  match value {
    | Value::Object(map) => map.iter().any(|(key, v)| {
      (key == "secrets" && v.as_str().is_some_and(|text| text.trim().eq_ignore_ascii_case("inherit"))) || inherits_secrets(v)
    }),
    | Value::Array(items) => items.iter().any(inherits_secrets),
    | _ => false,
  }
}

/// The end of the quoted literal that starts at `chars[at]`, past its closing quote; `''` escapes.
fn skip_literal(chars: &[char], at: usize) -> usize {
  let mut i = at + 1;
  while i < chars.len() {
    if chars[i] == '\'' {
      if chars.get(i + 1) != Some(&'\'') {
        return i + 1;
      }
      i += 1;
    }
    i += 1;
  }
  i
}

fn skip_space(chars: &[char], mut at: usize) -> usize {
  while chars.get(at).is_some_and(|c| c.is_whitespace()) {
    at += 1;
  }
  at
}

fn secret_selector(chars: &[char], at: usize) -> SecretSelector {
  let next = skip_space(chars, at);
  match chars.get(next) {
    // A property name, never `*`, which selects every secret.
    | Some('.') if chars.get(skip_space(chars, next + 1)).is_some_and(|c| c.is_ascii_alphanumeric() || *c == '_') => {
      SecretSelector::Property
    },
    | Some('[') => {
      let quote = skip_space(chars, next + 1);
      if chars.get(quote) == Some(&'\'') && chars.get(skip_space(chars, skip_literal(chars, quote))) == Some(&']') {
        SecretSelector::Quoted
      } else {
        SecretSelector::Other
      }
    },
    | _ => SecretSelector::Other,
  }
}

/// Whether every use of the `secrets` context in `expression` is `secrets.NAME` or
/// `secrets['NAME']` outside `toJSON`. Quoted text and properties such as `steps.secrets` do not
/// count; context names match without regard to case.
fn reads_secrets_literally(expression: &str) -> bool {
  let chars: Vec<char> = expression.chars().collect();
  let word = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
  let (mut i, mut previous) = (0, ' ');
  // The functions whose argument lists enclose the current position, `""` for a bare parenthesis.
  let mut calls: Vec<String> = vec![];
  let mut name = String::new();
  while i < chars.len() {
    let c = chars[i];
    if c == '\'' {
      i = skip_literal(&chars, i);
      previous = '\'';
    } else if word(c) {
      let start = i;
      while i < chars.len() && word(chars[i]) {
        i += 1;
      }
      name = chars[start..i].iter().collect();
      if previous != '.' && name.eq_ignore_ascii_case("secrets") {
        let selector = secret_selector(&chars, i);
        let serialized = calls.iter().any(|call| call.eq_ignore_ascii_case("tojson"));
        if !literal_read(SecretRead { selector, serialized }) {
          return false;
        }
      }
      previous = 'a';
    } else {
      match c {
        | '(' => calls.push(if previous == 'a' { std::mem::take(&mut name) } else { String::new() }),
        | ')' => drop(calls.pop()),
        | _ => (),
      }
      if !c.is_whitespace() {
        previous = c;
      }
      i += 1;
    }
  }
  true
}
