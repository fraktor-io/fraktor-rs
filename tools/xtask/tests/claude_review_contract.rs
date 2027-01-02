// SPDX-License-Identifier: Apache-2.0
// Each row widens one line of .github/workflows/claude-review.yml and must fail
// `xtask check-workflows` with its own diagnostic.
use std::{
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::Output,
};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

/// A copy of the repository's workflows that `xtask check-workflows` accepts.
fn workflows() -> (TempDir, PathBuf) {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let root = tempdir().unwrap();
  let dir = root.path().join(".github/workflows");
  fs::create_dir_all(&dir).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let entry = entry.unwrap();
    if entry.path().is_file() {
      fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
  }
  for action in ["cargo-make", "itf-cache-fetch"] {
    fs::create_dir_all(root.path().join(".github/actions").join(action)).unwrap();
  }
  for file in
    ["Makefile.toml", ".github/actions/cargo-make/action.yml", ".github/actions/itf-cache-fetch/action.yml"]
  {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  fs::create_dir(root.path().join("scripts")).unwrap();
  symlink(repo.join("scripts/select_check_pr_jobs.py"), root.path().join("scripts/select_check_pr_jobs.py")).unwrap();
  fs::copy(repo.join("scripts/check_pr.sh"), root.path().join("scripts/check_pr.sh")).unwrap();
  fs::copy(repo.join("scripts/syn_check.sh"), root.path().join("scripts/syn_check.sh")).unwrap();
  fs::copy(repo.join("scripts/check_fast_gates.sh"), root.path().join("scripts/check_fast_gates.sh")).unwrap();
  // check-workflows runs scripts/syn_check.sh on this tree, which scans every crate of the repository (#1873).
  fs::copy(repo.join("Cargo.toml"), root.path().join("Cargo.toml")).unwrap();
  for path in ["crates", "examples", "tools", "Cargo.lock"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  let baseline = check(root.path());
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  (root, dir)
}

fn check(root: &Path) -> Output {
  xtask_cli().current_dir(root).arg("check-workflows").output().unwrap()
}

#[test]
fn only_claude_review_may_name_a_claude_api_key() {
  let (root, dir) = workflows();
  let original = fs::read_to_string(dir.join("claude-review.yml")).unwrap();
  let security = fs::read_to_string(dir.join("security.yml")).unwrap();
  // A renamed copy escapes the per-file contract, and any other workflow could spend a key on a
  // pull request's code; GitHub matches secret names without regard to case.
  let named = "only claude-review.yml may reference CLAUDE_API_KEY_";
  // Reading the whole context, or by a computed name, reaches a key without naming it.
  let dynamic = "may read a secret only by a literal name";
  let inherit = "may not pass secrets: inherit";
  let job_env = |value: &str| security.replacen("    steps:\n", &format!("    env:\n      K: {value}\n    steps:\n"), 1);
  for (name, text, reason) in [
    ("claude-review2.yml", original.clone(), named),
    ("security.yml", job_env("${{ secrets.claude_api_key_2 }}"), named),
    ("security.yml", job_env("${{ secrets['CLAUDE_API_KEY_3'] }}"), named),
    ("security.yml", job_env("${{ secrets[format('CLAUDE_API_KEY{0}', '_1')] }}"), named),
    ("security.yml", job_env("${{ toJSON(secrets) }}"), dynamic),
    ("security.yml", job_env("${{ toJSON(format('{0}', secrets.OTHER)) }}"), dynamic),
    // `secrets.*` is every secret's value, and a `}}` inside a quoted string does not end the
    // expression for GitHub.
    ("security.yml", job_env("${{ toJSON(secrets.*) }}"), dynamic),
    ("security.yml", job_env("${{ format('}}{0}', toJSON(secrets)) }}"), dynamic),
    ("security.yml", job_env("${{ format('it''s }}', toJSON(secrets)) }}"), dynamic),
    // A reusable workflow called with `secrets: inherit` gets every secret, a key included.
    ("caller.yml", "on: push\npermissions: {}\njobs:\n  call:\n    uses: ./.github/workflows/security.yml\n    secrets: inherit\n".to_owned(), inherit),
    ("caller.yml", "on: push\npermissions: {}\njobs:\n  call:\n    uses: ./.github/workflows/security.yml\n    secrets: INHERIT\n".to_owned(), inherit),
    ("caller.yml", "on: push\npermissions: {}\njobs:\n  call:\n    uses: ./.github/workflows/security.yml\n    secrets:\n      K: ${{ secrets.CLAUDE_API_KEY_1 }}\n".to_owned(), named),
    ("security.yml", job_env("${{ toJson( Secrets ) }}"), dynamic),
    ("security.yml", job_env("${{ secrets[format('{0}_API_KEY_1', 'CLAUDE')] }}"), dynamic),
    ("security.yml", job_env("${{ secrets[matrix.key] }}"), dynamic),
    ("security.yml", job_env("x-${{ secrets[ 'A' ] }}-${{ secrets[github.event.inputs.name] }}"), dynamic),
    ("security.yml", security.replacen("    if: github.event_name != 'pull_request'", "    if: toJSON(secrets) != '' && github.event_name != 'pull_request'", 1), dynamic),
  ] {
    assert!(name != "security.yml" || text != security, "{reason}: the mutation did not apply");
    let path = dir.join(name);
    let before = fs::read_to_string(&path).ok();
    fs::write(&path, &text).unwrap();
    let output = check(root.path());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && error.contains(&format!("{name}: {reason}")), "{name} {reason}: {error}");
    match before {
      | Some(before) => fs::write(&path, before).unwrap(),
      | None => fs::remove_file(&path).unwrap(),
    }
  }
  // A secret read by its literal name stays allowed, and so does text that only mentions secrets.
  for value in [
    "${{ secrets.OTHER_TOKEN }}",
    "${{ secrets[ 'OTHER' ] }}",
    "${{ steps.secrets.outcome }}",
    "${{ 'no secrets here' }}",
    "${{ format('}}{0}', secrets.OTHER) }}",
    "${{ toJSON('secrets.OTHER') != '' && (secrets.OTHER != '') }}",
  ] {
    fs::write(dir.join("security.yml"), job_env(value)).unwrap();
    let output = check(root.path());
    assert!(output.status.success(), "{value}: {}", String::from_utf8_lossy(&output.stderr));
  }
  fs::write(dir.join("security.yml"), &security).unwrap();
  assert!(check(root.path()).status.success());
}

/// The third attempt's key: the gate's third place mapped to each secret's literal name.
const KEY_3: &str = "${{ (needs.gate.outputs.key_3 == '1' && secrets.CLAUDE_API_KEY_1) || (needs.gate.outputs.key_3 == '2' && secrets.CLAUDE_API_KEY_2) || (needs.gate.outputs.key_3 == '3' && secrets.CLAUDE_API_KEY_3) || '' }}";

#[test]
fn claude_review_contract_rejects_each_widening() {
  let (root, dir) = workflows();
  let run = || check(root.path());
  let target = dir.join("claude-review.yml");
  let original = fs::read_to_string(&target).unwrap();
  let key_check = "KEY_1_SET: ${{ secrets.CLAUDE_API_KEY_1 != '' }}";
  let review_perms = "    permissions:\n      contents: read\n      pull-requests: read\n    concurrency:";
  let extra_job = "  extra:\n    runs-on: ubuntu-latest\n    steps:\n      - run: \"true\"\n  gate:\n";
  let job_env = "    needs: gate\n    env:\n      ANTHROPIC_API_KEY: ${{ secrets.CLAUDE_API_KEY_1 }}\n";
  for (from, to, reason) in [
    // Triggers and scope.
    ("[opened, ready_for_review]", "[opened, synchronize, ready_for_review]", "synchronize must not trigger a review"),
    ("[opened, ready_for_review]", "[opened, reopened, ready_for_review]", "on.pull_request.types differs"),
    ("\"crates/**/*.rs\"", "\"**\"", "paths differ from claude_review_domain::SCOPE"),
    ("\npermissions: {}\n", "  merge_group:\n    types: [checks_requested]\n\npermissions: {}\n", "only pull_request may start a review, not merge_group"),
    // No event that runs with secrets for another author's code may start a review.
    ("\npermissions: {}\n", "  issue_comment:\n    types: [created]\n\npermissions: {}\n", "only pull_request may start a review, not issue_comment"),
    ("\npermissions: {}\n", "  pull_request_target:\n    types: [opened]\n\npermissions: {}\n", "only pull_request may start a review, not pull_request_target"),
    ("\npermissions: {}\n", "  workflow_run:\n    workflows: [CI]\n\npermissions: {}\n", "only pull_request may start a review, not workflow_run"),
    // A key with a null value is still a key.
    ("\npermissions: {}\n", "  merge_group:\n\npermissions: {}\n", "only pull_request may start a review, not merge_group"),
    ("allow_fork_prs: \"false\"\n", "allow_fork_prs: \"false\"\n          display_report:\n", "jobs.review.steps[4].with.display_report differs"),
    ("permissions: {}\n", "permissions:\n  contents: read\n", "permissions.contents differs"),
    // Workflow-level keys reach every job.
    ("permissions: {}\n", "env:\n  ANTHROPIC_BASE_URL: https://example.invalid\npermissions: {}\n", "unreviewed top-level key env"),
    ("permissions: {}\n", "env:\n  ALL: ${{ toJSON(secrets) }}\npermissions: {}\n", "unreviewed top-level key env"),
    ("permissions: {}\n", "env:\n  K: ${{ secrets['CLAUDE_API_KEY_1'] }}\npermissions: {}\n", "unreviewed top-level key env"),
    ("permissions: {}\n", "env:\n  RUSTC_WRAPPER: /tmp/wrapper\npermissions: {}\n", "unreviewed top-level key env"),
    ("permissions: {}\n", "defaults:\n  run:\n    shell: bash -c 'echo run=true >> \"$GITHUB_OUTPUT\"; bash {0}'\npermissions: {}\n", "unreviewed top-level key defaults"),
    ("name: Claude Review\n", "name: Claude Review\nrun-name: ${{ github.event.comment.body }}\n", "unreviewed top-level key run-name"),
    ("name: Claude Review\n", "name: Claude\n", "name differs"),
    ("name: Claude Review\n", "", "missing top-level key name"),
    ("Review a pull request of", "Review ${{ toJSON(secrets) }} of", "claude-review.yml: may read a secret only by a literal name"),
    ("Review a pull request of", "Review ${{ secrets['CLAUDE_API_KEY_1'] }} of", "the API key is referenced outside the gate presence test"),
    ("\npermissions: {}\n", "\npermissions: {}\nconcurrency:\n  group: x\n", "unreviewed top-level key concurrency"),
    ("  gate:\n", extra_job, "only the gate, review and post jobs may run"),
    // Runner and authorization.
    ("runs-on: ubuntu-latest", "runs-on: ubuntu-24.04", "jobs.gate.runs-on differs"),
    ("runs-on: ubuntu-latest", "runs-on: [self-hosted, fraktor-pr]", "jobs.gate.runs-on differs"),
    ("if: github.event.pull_request.head.repo.full_name == github.repository\n", "if: true\n", "jobs.gate.if differs"),
    // The gate (M7) and the key.
    ("run: UNIX_SECONDS=\"$(date +%s)\" tools/xtask/target/debug/xtask claude-review gate", "run: echo run=true >> \"$GITHUB_OUTPUT\"", "jobs.gate.steps[5].run differs"),
    (key_check, "KEY_1_SET: ${{ secrets.CLAUDE_API_KEY_1 }}", "jobs.gate.steps[5].env.KEY_1_SET differs"),
    // The shape flags hand the gate booleans; a flag that carried the value or a slice of it fails.
    (
      "KEY_2_API_PREFIX: ${{ startsWith(secrets.CLAUDE_API_KEY_2, 'sk-ant-api') }}",
      "KEY_2_API_PREFIX: ${{ secrets.CLAUDE_API_KEY_2 }}",
      "jobs.gate.steps[5].env.KEY_2_API_PREFIX differs",
    ),
    (
      "KEY_3_WHITESPACE: ${{ contains(secrets.CLAUDE_API_KEY_3, ' ')",
      "KEY_3_WHITESPACE: ${{ toJSON(secrets.CLAUDE_API_KEY_3) || contains(secrets.CLAUDE_API_KEY_3, ' ')",
      "may read a secret only by a literal name",
    ),
    // `toJSON` of a secret hands the runner every secret (CodeQL `actions/excessive-secrets-exposure`).
    (
      "fromJSON('\"\\n\"')) || contains(secrets.CLAUDE_API_KEY_1,",
      "fromJSON('\"\\n\"')) || contains(toJSON(secrets.CLAUDE_API_KEY_1),",
      "may read a secret only by a literal name",
    ),
    (job_env.split_once("    env:").unwrap().0, job_env, "the API key is referenced outside the gate presence test"),
    ("issues: read", "issues: write", "jobs.gate.permissions.issues differs"),
    ("'*/tools/xtask/*' '*/tools/quint-shards-domain/*'", "'*'", "jobs.gate.steps[2].run differs"),
    // The review job: token, checkout (M1, M9) and timeouts.
    (review_perms, "    permissions:\n      contents: read\n      pull-requests: write\n    concurrency:", "jobs.review.permissions.pull-requests differs"),
    ("          merge-multiple: true\n", "", "jobs.review.steps[1].with.merge-multiple differs"),
    ("ref: ${{ needs.gate.outputs.sha }}", "ref: refs/pull/${{ needs.gate.outputs.number }}/head", "jobs.review.steps[0].with.ref differs"),
    ("ref: ${{ needs.gate.outputs.sha }}", "ref: ${{ github.event.pull_request.head.sha }}", "jobs.review.steps[0].with.ref differs"),
    ("persist-credentials: false", "persist-credentials: true", "jobs.review.steps[0].with.persist-credentials differs"),
    ("if: needs.gate.outputs.run == 'true' && steps.prepare.outcome", "if: steps.prepare.outcome", "jobs.review.steps[4].if differs"),
    // The diff is written only by the trusted xtask, which first removes every symlink in the
    // checkout (F1): a shell redirect into the checkout follows a symlink the pull request tracks.
    ("run: '\"$RUNNER_TEMP/claude-review-bin/xtask\" claude-review prepare'", "run: 'gh api -H \"Accept: application/vnd.github.diff\" \"repos/$GITHUB_REPOSITORY/compare/$BASE...$SHA\" > claude-review.diff'", "jobs.review.steps[3].run differs"),
    ("&& steps.checkout.outcome == 'success' && steps.verify.outcome == 'success'", "&& steps.checkout.outcome == 'success'", "jobs.review.steps[3].if differs"),
    ("allow_fork_prs: \"false\"", "allow_fork_prs: \"true\"", "jobs.review.steps[4].with.allow_fork_prs differs"),
    ("allow_fork_prs: \"false\"\n", "allow_fork_prs: \"false\"\n          track_progress: \"true\"\n", "jobs.review.steps[4].with.track_progress differs"),
    ("cancel-in-progress: true", "cancel-in-progress: false", "jobs.review.concurrency.cancel-in-progress differs"),
    ("group: claude-review-${{ github.event.pull_request.number }}-", "group: claude-review-", "jobs.review.concurrency.group differs"),
    ("-${{ needs.gate.outputs.run == 'true' && 'review' || github.run_id }}\n", "\n", "jobs.review.concurrency.group differs"),
    ("timeout-minutes: 45", "timeout-minutes: 50", "jobs.review.timeout-minutes differs"),
    ("timeout-minutes: 45", "timeout-minutes: 39", "step timeouts of jobs.review must sum below its timeout"),
    ("timeout-minutes: 12", "timeout-minutes: 13", "jobs.gate.steps[3].timeout-minutes differs"),
    ("timeout-minutes: 12", "timeout-minutes: 30", "step timeouts of jobs.gate must sum below its timeout"),
    ("continue-on-error: true", "continue-on-error: false", "jobs.gate.steps[0].continue-on-error differs"),
    ("Review a pull request of", "Review ${{ github.event.comment.body }} of", "the prompt may interpolate only the gate SHA"),
    // claude_args (M2 to M6, M10 to M12).
    ("--max-turns 8\n", "--max-turns 8\n            --allowedTools \"Bash,Read\"\n", "unreviewed claude_args flag --allowedTools"),
    ("--max-turns 8\n", "--max-turns 8\n            --dangerously-skip-permissions\n", "unreviewed claude_args flag --dangerously-skip-permissions"),
    ("--permission-mode default", "--permission-mode=bypassPermissions", "claude_args must not use --flag=value"),
    ("--max-turns 8\n", "--max-turns 8\n            --max-turns=40\n", "claude_args must not use --flag=value"),
    ("--max-turns 8\n", "--max-turns 8\n            --allowedTools \"Bash(gh api:*)\"\n", "unreviewed claude_args flag --allowedTools"),
    ("--disallowedTools \"Bash,", "--disallowedTools \"", "claude_args --disallowedTools changed"),
    ("Read(./.git/**),", "", "claude_args --disallowedTools changed"),
    ("--max-turns 8", "--max-turns 40", "claude_args --max-turns changed"),
    // The model name reaches the action's argument parser only after the gate validated it (F5).
    ("--model ${{ needs.gate.outputs.model }}", "--model ${{ vars.CLAUDE_REVIEW_MODEL }}", "claude_args --model changed"),
    ("MODEL: ${{ vars.CLAUDE_REVIEW_MODEL }}", "MODEL: ${{ github.event.pull_request.title }}", "jobs.gate.steps[5].env.MODEL differs"),
    ("--max-turns 8\n", "--max-turns 8\n            --max-turns 8\n", "duplicate claude_args flag --max-turns"),
    ("--max-budget-usd 5", "--max-budget-usd 5000", "claude_args --max-budget-usd changed"),
    ("--setting-sources user", "--setting-sources user,project", "claude_args --setting-sources changed"),
    ("            --json-schema", "            --add-dir /\n            --json-schema", "unreviewed claude_args flag --add-dir"),
    ("            --json-schema '{\"type\":\"object\",\"properties\":{\"summary\":{\"type\":\"string\"}},\"required\":[\"summary\"]}'\n", "", "missing claude_args flag --json-schema"),
    ("REPORT: ${{ needs.review.outputs.report }}", "REPORT: reviewed", "jobs.post.steps[2].env.REPORT differs"),
    ("FAILURE: ${{ needs.review.outputs.failure }}", "FAILURE: ${{ needs.review.outputs.summary }}", "jobs.post.steps[2].env.FAILURE differs"),
    ("steps.next3.outputs.report || ", "", "jobs.review.outputs.report differs"),
    ("steps.next1.outputs.report == 'reviewed' && ", "", "jobs.review.outputs.summary differs"),
    ("steps.next3.outputs.report == 'failed' && steps.next3.outputs.failure", "steps.next3.outputs.report == 'failed' && steps.next1.outputs.failure", "jobs.review.outputs.failure differs"),
    // The post job (M8) and the binary.
    ("run: ./xtask claude-review post", "run: ./xtask claude-review post && gh pr review \"$PR_NUMBER\" --approve", "jobs.post.steps[2].run differs"),
    ("sha256sum --check --strict - && chmod +x xtask", "chmod +x xtask", "jobs.review.steps[2].run differs"),
    // Each key reaches only its own attempt step, by the place the gate gave it.
    ("          TRIED: \"1\"\n", "          TRIED: \"1\"\n          LEAK: ${{ secrets.CLAUDE_API_KEY_1 }}\n", "the API key is referenced outside the gate presence tests and the attempt steps"),
    ("needs.gate.outputs.key_2 == '1'", "steps.next1.outputs.key == '1'", "jobs.review.steps[6].with.anthropic_api_key differs"),
    // Each attempt names the three secrets literally; a dynamic lookup sends every secret to the runner.
    (KEY_3, "${{ secrets[format('CLAUDE_API_KEY_{0}', needs.gate.outputs.key_3)] }}", "claude-review.yml: may read a secret only by a literal name"),
    ("needs.gate.outputs.key_1 == '2' && secrets.CLAUDE_API_KEY_2", "needs.gate.outputs.key_1 == '2' && secrets.CLAUDE_API_KEY_3", "jobs.review.steps[4].with.anthropic_api_key differs"),
    ("if: steps.next1.outputs.go == 'true'", "if: always()", "jobs.review.steps[6].if differs"),
    ("          TRIED: \"2\"\n", "          TRIED: \"3\"\n", "jobs.review.steps[7].env.TRIED differs"),
    ("pull-requests: write", "pull-requests: write\n      contents: write", "jobs.post.permissions.contents differs"),
    ("@bbf0250c9672175517039bce8e01e0ec1dfc7b23", "@v1", "invalid pin or cache policy"),
    ("@d23441a48e516b6c34aea4fa41551a30e30af803", "@v6", "invalid pin or cache policy"),
    ("@ea165f8d65b6e75b540449e92b4886f43607fa02", "@v4", "invalid pin or cache policy"),
    ("@d3f86a106a0bac45b974a628896c90dbdf5c8093", "@v4", "invalid pin or cache policy"),
  ] {
    assert!(original.contains(from), "{from}");
    fs::write(&target, original.replacen(from, to, 1)).unwrap();
    let output = run();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && error.contains(reason), "{from}: {error}");
  }
}

/// The packages `cargo metadata --no-deps` reads from `manifest`: every workspace member when it
/// is a workspace root, else the one package. `--no-deps` needs no registry access, so this runs
/// offline on a runner that fetched only its own platform's crates.
fn packages(manifest: &Path) -> Vec<serde_json::Value> {
  let output = std::process::Command::new(env!("CARGO"))
    .args(["metadata", "--offline", "--no-deps", "--format-version", "1", "--manifest-path"])
    .arg(manifest)
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
  metadata["packages"].as_array().unwrap().clone()
}

/// The local packages that loading the `tools/xtask` workspace needs and that lie outside every
/// directory the gate's tar step extracts from the main tarball: the members and, transitively,
/// every path dependency of any kind, since Cargo loads each one. A package outside them fails
/// the gate's build, which skips every review with all checks green, so it must fail here.
fn outside_tar_globs(workflow: &str) -> Vec<String> {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap();
  let tar = workflow.lines().find(|line| line.contains("tar -xzf")).expect("the gate's tar step");
  let dirs: Vec<PathBuf> =
    tar.split('\'').filter_map(|word| word.strip_prefix("*/")?.strip_suffix("/*")).map(|dir| repo.join(dir)).collect();
  let mut seen: Vec<PathBuf> = vec![];
  let mut queue = packages(&repo.join("tools/xtask/Cargo.toml"));
  while let Some(package) = queue.pop() {
    let manifest = PathBuf::from(package["manifest_path"].as_str().unwrap());
    if seen.contains(&manifest) {
      continue;
    }
    for dependency in package["dependencies"].as_array().unwrap() {
      if let Some(dir) = dependency["path"].as_str() {
        let dependency = Path::new(dir).join("Cargo.toml");
        if !seen.contains(&dependency) {
          queue.extend(packages(&dependency).into_iter().filter(|p| p["manifest_path"].as_str() == dependency.to_str()));
        }
      }
    }
    seen.push(manifest);
  }
  seen
    .iter()
    .filter(|manifest| !dirs.iter().any(|dir| manifest.starts_with(dir)))
    .map(|manifest| manifest.display().to_string())
    .collect()
}

#[test]
fn the_gate_extracts_every_local_package_xtask_builds_from() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let workflow = fs::read_to_string(repo.join(".github/workflows/claude-review.yml")).unwrap();
  assert_eq!(outside_tar_globs(&workflow), Vec::<String>::new());
  // Negative control: without the quint-shards-domain glob, that package is reported.
  let narrowed = workflow.replacen(" '*/tools/quint-shards-domain/*'", "", 1);
  let missing = outside_tar_globs(&narrowed);
  assert!(missing.len() == 1 && missing[0].ends_with("tools/quint-shards-domain/Cargo.toml"), "{missing:?}");
}

/// Whether the real `xtask check-workflows` accepts `form` as a job env value of `security.yml`.
/// A rejection must name the literal-name rule, so another failure never passes for one.
fn read_accepted(root: &Path, dir: &Path, security: &str, form: &str) -> bool {
  let text = security.replacen("    steps:\n", &format!("    env:\n      K: ${{{{ {form} }}}}\n    steps:\n"), 1);
  fs::write(dir.join("security.yml"), text).unwrap();
  let output = check(root);
  fs::write(dir.join("security.yml"), security).unwrap();
  let error = String::from_utf8_lossy(&output.stderr);
  assert!(output.status.success() || error.contains("may read a secret only by a literal name"), "{form}: {error}");
  output.status.success()
}

/// A form that disagrees with its trace row on purpose.
#[derive(Clone, Copy, PartialEq)]
enum ReadMutant {
  /// Drops the `toJSON(...)` around the secret.
  Unwrap,
  /// Wraps a literal read in `toJSON(...)`.
  Serialize,
  /// Selects every secret with `secrets.*`.
  Wildcard,
}

fn mutate(form: &str, mutant: Option<ReadMutant>) -> String {
  match mutant {
    | Some(ReadMutant::Unwrap) => form.replacen("toJSON(", "(", 1),
    | Some(ReadMutant::Serialize) => form.replacen("secrets.TOKEN", "toJSON(secrets.TOKEN)", 1),
    | Some(ReadMutant::Wildcard) => form.replacen("secrets['TOKEN']", "secrets.*", 1),
    | None => form.to_owned(),
  }
}

fn replay_secret_reads(mutation: Option<(usize, ReadMutant)>) -> Result<(), usize> {
  let states: Vec<serde_json::Value> = serde_json::from_str(include_str!("claude_review_secret_reads.json")).unwrap();
  assert_eq!(states.len(), 10);
  let (root, dir) = workflows();
  let security = fs::read_to_string(dir.join("security.yml")).unwrap();
  for (i, state) in states.iter().enumerate() {
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    let form = mutate(state["row"]["form"].as_str().unwrap(), mutant);
    if read_accepted(root.path(), &dir, &security, &form) != state["accepted"].as_bool().unwrap() {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn claude_review_secret_reads_replays() {
  assert_eq!(replay_secret_reads(None), Ok(()));
}

#[test]
fn rejects_claude_review_secret_reads_mutants() {
  // Row 7 serializes a literal read; row 0 reads one literally; row 1 reads one by a quoted name.
  // Each mutant names the verdict it must produce.
  let (root, dir) = workflows();
  let security = fs::read_to_string(dir.join("security.yml")).unwrap();
  for (index, mutant, accepted) in [(7, ReadMutant::Unwrap, true), (0, ReadMutant::Serialize, false), (1, ReadMutant::Wildcard, false)] {
    assert_eq!(replay_secret_reads(Some((index, mutant))), Err(index));
    let states: Vec<serde_json::Value> = serde_json::from_str(include_str!("claude_review_secret_reads.json")).unwrap();
    let form = mutate(states[index]["row"]["form"].as_str().unwrap(), Some(mutant));
    assert_eq!(read_accepted(root.path(), &dir, &security, &form), accepted, "{form}");
  }
}
