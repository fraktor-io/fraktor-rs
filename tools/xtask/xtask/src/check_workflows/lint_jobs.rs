// SPDX-License-Identifier: Apache-2.0
//! Contracts of the jobs `check-lints` and `check-lints-build` of `ci.yml` (#1983, #2070).
use std::collections::BTreeSet;

use serde_json::{json, Value};
use workflows_domain::{LINTS, LINTS_BUILD, SELECT};

use super::{
  cargo_jobs::{has_inline_cargo_jobs_override, job_uses_cargo_build_jobs},
  structural::has_step_run,
};

fn cargo_lines_inherit_build_jobs(run: &str) -> bool {
  let mut saw_cargo = false;
  for line in run.lines().map(str::trim) {
    if line.starts_with("cargo test ") || line.starts_with("cargo check ") {
      saw_cargo = true;
    }
  }
  saw_cargo && !has_inline_cargo_jobs_override(run)
}

/// The step `id` lets `cargo-build-jobs` set the parallelism of its Cargo commands.
fn inherits_build_jobs(steps: &[Value], id: &str, label: &str) -> bool {
  let ok = steps.iter().any(|s| s["id"] == id && s["run"].as_str().is_some_and(cargo_lines_inherit_build_jobs));
  if !ok {
    eprintln!("expected reviewed step: {label}");
  }
  ok
}

/// Every step of `required` runs unconditionally, and none that the other lint job proves is here.
fn lint_steps_unique_and_unskipped(steps: &[Value], required: &[&str]) -> bool {
  let mut ids = BTreeSet::new();
  let mut names = BTreeSet::new();
  for step in steps {
    if let Some(id) = step["id"].as_str() {
      if !ids.insert(id) {
        return false;
      }
      if required.contains(&id) && id != "Syn" && step.get("if").is_some() {
        return false;
      }
    }
    if let Some(name) = step["name"].as_str() {
      if !names.insert(name) {
        return false;
      }
    }
    if step.get("continue-on-error").is_some() && step["name"].as_str() != Some("PR public API additions") {
      return false;
    }
  }
  let here = LINTS.iter().chain(LINTS_BUILD).filter(|id| ids.contains(**id)).count();
  required.iter().all(|id| ids.contains(*id)) && here == required.len() && ids.contains("receipt")
}

struct LintStepContract {
  id: &'static str,
  shell: Option<&'static str>,
  env: &'static [(&'static str, Option<&'static str>)],
  commands: &'static [&'static str],
}

const LINT_STEP_CONTRACTS: &[LintStepContract] = &[
  LintStepContract {
    id:       "Dependencies",
    shell:    None,
    env:      &[],
    commands: &[
      "python3 scripts/check_crate_dependencies_test.py",
      "python3 scripts/check_crate_dependencies.py",
      "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- crate-boundary",
    ],
  },
  LintStepContract {
    id:       "Architecture",
    shell:    None,
    env:      &[],
    commands: &["cargo test --locked --manifest-path tools/actor-architecture/Cargo.toml"],
  },
  LintStepContract {
    id:       "Hosts",
    shell:    None,
    env:      &[],
    commands: &[
      "python3 scripts/check_execution_host_definers_test.py",
      "python3 scripts/check_execution_host_definers.py",
    ],
  },
  LintStepContract {
    id:       "Manifest",
    shell:    None,
    env:      &[],
    commands: &[
      "python3 scripts/check_kernel_source_tests_manifest_test.py",
      "python3 scripts/check_kernel_source_tests_manifest.py",
    ],
  },
  LintStepContract {
    id:       "Clippy",
    shell:    None,
    env:      &[],
    commands: &[
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy --workspace --all-targets -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy --locked -p fraktor-actor --features tokio --test port_contract -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy --locked -p fraktor-actor -p fraktor-actor-adaptor-std --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_message_mbt_test --test tracing_logger_test -- -D warnings",
    ],
  },
  LintStepContract {
    id:       "KernelClippy",
    shell:    None,
    env:      &[],
    commands: &[
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy -p fraktor-actor-kernel --all-targets -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy -p fraktor-actor-kernel --all-targets --features test-support -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy -p fraktor-actor-kernel --all-targets --features test-support,blocking-api -- -D warnings",
    ],
  },
  LintStepContract {
    id:       "Thumb",
    shell:    None,
    env:      &[("RUSTFLAGS", Some("-D warnings"))],
    commands: &[
      "cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf",
      "cargo check -p 'fraktor-actor-*domain' --target thumbv7em-none-eabihf",
      "cargo check -p fraktor-actor-kernel --target thumbv7em-none-eabihf",
      "cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf",
      "cargo check -p 'fraktor-actor-typed*' --no-default-features --target thumbv7em-none-eabihf",
      "cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf",
    ],
  },
  LintStepContract {
    id:       "Blocking",
    shell:    None,
    env:      &[],
    commands: &["cargo check -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf"],
  },
  LintStepContract {
    id:       "Suppression",
    shell:    Some("bash"),
    env:      &[],
    commands: &[
      "if git grep -n -I -i -E '(//[/!]?|/\\*[*!]?)[[:space:]]*syn-check:|^[[:space:]]*(\\*[[:space:]]*)?syn-check:' -- 'crates/*.rs' 'crates/**/*.rs'; then",
      "exit 1",
    ],
  },
  LintStepContract {
    id:       "BaseSyn",
    shell:    Some("bash"),
    env:      &[("BASE_SHA", None)],
    commands: &[
      "base=\"$BASE_SHA\"",
      "driver=\"$RUNNER_TEMP/syn_check_at_base.sh\"",
      "git show \"${base}:scripts/syn_check_at_base.sh\" > \"$driver\"",
      "bash \"$driver\" \"$base\"",
    ],
  },
];

fn normalized_command_lines(run: &str) -> Vec<String> {
  run
    .replace("\\\r\n", " ")
    .replace("\\\n", " ")
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty() && !line.starts_with('#'))
    .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
    .collect()
}

fn disables_errexit(line: &str) -> bool {
  let tokens: Vec<&str> = line.split_whitespace().collect();
  tokens == ["exit", "0"]
    || (tokens.first() == Some(&"set") && (tokens.contains(&"+e") || tokens.windows(2).any(|w| w == ["+o", "errexit"])))
}

fn matches_lint_contract(step: &Value, contract: &LintStepContract) -> bool {
  if step.get("working-directory").is_some() {
    return false;
  }
  if let Some(shell) = contract.shell {
    if step["shell"] != shell {
      return false;
    }
  }
  let env_ok = contract.env.iter().all(|(key, expected)| match expected {
    | Some(value) => step["env"][*key] == *value,
    | None => step["env"][*key].as_str().is_some_and(|v| !v.trim().is_empty()),
  });
  let Some(run) = step["run"].as_str() else { return false };
  let lines = normalized_command_lines(run);
  env_ok
    && !lines.iter().any(|line| disables_errexit(line))
    && contract.commands.iter().all(|cmd| lines.iter().any(|line| line == cmd))
}

fn lint_contracts(steps: &[Value], required: &[&str], rust_idx: usize) -> bool {
  for contract in LINT_STEP_CONTRACTS.iter().filter(|contract| required.contains(&contract.id)) {
    let idx = steps.iter().position(|s| s["id"] == contract.id);
    let ok = idx.is_some_and(|i| i > rust_idx && i + 1 < steps.len() && matches_lint_contract(&steps[i], contract));
    if !ok {
      eprintln!("expected reviewed step: {}", contract.id);
      return false;
    }
  }
  true
}

fn is_step(step: &Value, id: &str, run: &str) -> bool {
  step["id"] == id && step["run"] == run
}

/// What the two lint jobs have in common, and the contracts of the steps that `job` has to prove.
/// `lane` names its receipt, and `targets` what its Rust toolchain compiles for.
fn lint_job(job: &Value, name: &str, lane: &str, required: &[&str], targets: &[&str]) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let uses = |found: &dyn Fn(&str) -> bool| steps.iter().position(|s| s["uses"].as_str().is_some_and(found));
  if uses(&|action| action.to_ascii_lowercase().starts_with("swatinem/rust-cache@")).is_some() {
    eprintln!("expected {name} to omit Swatinem/rust-cache (#2175)");
    return false;
  }
  let checkout_idx = uses(&|action| action.starts_with("actions/checkout@"));
  let rust_idx = steps.iter().position(|s| {
    s["uses"] == "./.github/actions/workspace-rust"
      && s["with"]["targets"]
        .as_str()
        .is_some_and(|listed| targets.iter().all(|target| listed.split_whitespace().any(|triple| triple == *target)))
  });
  let (Some(checkout_idx), Some(rust_idx)) = (checkout_idx, rust_idx) else {
    eprintln!("expected {name} to check out and install {targets:?}");
    return false;
  };
  if checkout_idx > rust_idx || !lint_contracts(steps, required, rust_idx) {
    return false;
  }
  let receipt = format!(
    "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt {lane}"
  );
  let receipt_ok =
    steps.last().is_some_and(|s| is_step(s, "receipt", &receipt) && s["env"]["CHECK_STEPS"] == "${{ toJSON(steps) }}");
  receipt_ok
    && job["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && job["if"] == SELECT
    && job["timeout-minutes"] == 54
    && job["env"]["CHECK_TIMEOUT_MINUTES"] == 54
    && job["env"]["CARGO_PROFILE_TEST_DEBUG"] == "line-tables-only"
    && job["strategy"].is_null()
    && job["outputs"]["receipt"] == "${{ steps.receipt.outputs.receipt }}"
    && lint_steps_unique_and_unskipped(steps, required)
    && job_uses_cargo_build_jobs(name, job, None, None)
    && has_step_run(job, "elapsed * 2 > limit")
}

/// `syn checker` stays here: the audit of the evidence accepts it on a pull request only from this
/// job (`xtask_domain::audit`), and it reads issue states with the token of this job.
pub(super) fn check_lints_structural(job: &Value) -> bool {
  const TARGETS: &[&str] =
    &["thumbv6m-none-eabi", "thumbv7em-none-eabihf", "thumbv8m.main-none-eabihf", "wasm32-unknown-unknown"];
  let steps = job["steps"].as_array().map(Vec::as_slice).unwrap_or_default();
  let syn_ok = steps.iter().any(|s| {
    s["id"] == "Syn"
      && s["name"] == "syn checker"
      && s["if"] == "${{ !cancelled() }}"
      && s["run"].as_str().is_some_and(|run| run.contains("bash scripts/syn_check.sh") && run.contains("lock-issues ."))
  });
  if !syn_ok {
    eprintln!("expected reviewed step: syn checker");
    return false;
  }
  inherits_build_jobs(steps, "Lock", "lock discipline trial (#1286,")
    && job["permissions"] == json!({"contents":"read","issues":"read","pull-requests":"read"})
    && lint_job(job, "check-lints", "lints", LINTS, TARGETS)
    && steps.iter().any(|s| is_step(s, "Fmt", "cargo fmt --check"))
    && has_step_run(job, "git rev-list --first-parent")
}

/// The lint steps that compile most. None of them reads an issue or a pull request.
pub(super) fn check_lints_build_structural(job: &Value) -> bool {
  let steps = job["steps"].as_array().map(Vec::as_slice).unwrap_or_default();
  let wasm32_cmd = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check";
  let wasm32_ok = steps
    .iter()
    .any(|s| s["name"] == "wasm32 compile gate (#1711)" && s["run"] == wasm32_cmd && s.get("if").is_none());
  if !wasm32_ok {
    eprintln!("expected reviewed step: wasm32 compile gate (#1711)");
    return false;
  }
  let tree_ok = steps.iter().any(|s| {
    s["name"] == "no-test-support dependency tree (#440)"
      && s["run"].as_str().is_some_and(|run| run.contains("cargo tree --locked -e features -i fraktor-actor"))
      && s.get("if").is_none()
  });
  let doctests = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --doctests";
  inherits_build_jobs(steps, "Support", "no-test-support verify (#440)")
    && tree_ok
    && job["permissions"] == json!({"contents":"read"})
    && lint_job(job, "check-lints-build", "lints-build", LINTS_BUILD, &["wasm32-unknown-unknown"])
    && steps.iter().any(|s| is_step(s, "Docs", doctests))
}
