// SPDX-License-Identifier: Apache-2.0
use std::{
  env,
  ffi::{OsStr, OsString},
  io::{self, Read, Write},
  process::{self, Command, ExitCode},
  str::from_utf8,
};
mod bench_report;
mod bench_suite;
mod cargo_mutants;
mod check;
mod check_workflows;
mod claude_review;
mod cluster_boundary;
mod crate_boundary;
mod crate_layout;
mod crate_moves;
mod crate_status_matrix;
mod dhat_report;
mod docs_deploy;
mod domain_primitives;
mod envelope;
mod evidence_audit;
mod fast_gates_run;
mod forward_trace;
mod goal_complete_gate;
mod heavy_dispatch;
mod issue_labeler;
mod itf_cache;
mod lean_kernel_targets;
mod lean_layout;
mod lean_lint;
mod lean_lock;
mod lean_omega;
mod lean_targets;
mod ledger_scala_cases;
mod license_origin;
mod light_check;
mod matrix_plan;
mod mbt_fidelity;
mod mbt_manifest;
mod mbt_negative;
mod mbt_proof_part;
mod mbt_replay_policy;
mod mbt_trace_evidence;
mod md_links;
mod merge_group_gate;
mod merge_group_scope;
mod merge_group_split;
mod merge_line;
mod mq_concurrency;
mod non_xtask_report;
mod pekko_differences;
mod per_crate_check;
mod protection_pin;
mod public_api_coverage;
mod qnt_coverage;
mod qnt_imports;
mod qnt_spec_lint;
mod quint_fixtures;
mod quint_net;
mod quint_shards;
mod release_notes;
mod replay_pool;
mod resource_report;
mod retry_backoff;
mod sample_statistics;
mod scope_select;
mod script_tree;
mod spec_kind;
mod src_hygiene;
mod statistics_table;
mod tool_replays;
mod tools_check;
mod trace_read;
mod typed_actor_context_tests;
mod veil;
mod wasm;
mod wasm32_check;
mod workflow_route;
mod workspace_crates;
mod xtask_tests;
use xtask_domain::selection::{select, Change};

fn oid(s: &str) -> bool {
  s.len() == 40 && s.bytes().all(|x| x.is_ascii_hexdigit()) && !s.bytes().all(|x| x == b'0')
}

fn read_diff(event: &str, base: &str, head: &str, source: Option<&str>) -> Result<Vec<u8>, envelope::PlanError> {
  use envelope::PlanError;
  if !oid(base) || !oid(head) || base == head {
    return Err(PlanError::InvalidBinding);
  }
  if event == "pull_request" {
    let p = Command::new("git")
      .args(["--no-replace-objects", "rev-list", "--parents", "-1", head])
      .output()
      .map_err(|_| PlanError::InvalidGitParents)?;
    let stdout = from_utf8(&p.stdout).map_err(|_| PlanError::InvalidGitParents)?;
    let fields: Vec<_> = stdout.split_whitespace().collect();
    if !p.status.success()
      || fields.len() != 3
      || fields[1] != base
      || fields[0] != head
      || Some(fields[2]) != source
      || fields[2] == base
    {
      return Err(PlanError::InvalidGitParents);
    }
  } else {
    if source.is_some() {
      return Err(PlanError::InvalidBinding);
    }
    let history = Command::new("git")
      .args(["--no-replace-objects", "rev-list", "--first-parent", "--skip=1", head])
      .output()
      .map_err(|_| PlanError::InvalidGitParents)?;
    let stdout = from_utf8(&history.stdout).map_err(|_| PlanError::InvalidGitParents)?;
    if !history.status.success() || !stdout.lines().any(|s| s == base) {
      return Err(PlanError::InvalidGitParents);
    }
  }
  let out = Command::new("git")
    .args([
      "--no-replace-objects",
      "diff",
      "--no-ext-diff",
      "--no-textconv",
      "--ignore-submodules=none",
      "--raw",
      "--no-abbrev",
      "-z",
      "--no-renames",
      base,
      head,
      "--",
    ])
    .output()
    .map_err(|_| PlanError::UnreadableGitDiff)?;
  out.status.success().then_some(out.stdout).ok_or(PlanError::UnreadableGitDiff)
}

fn parse(raw: &str) -> Option<Vec<Change<'_>>> {
  let mut fields = raw.strip_suffix('\0')?.split('\0');
  let mut changes = vec![];
  while let Some(header) = fields.next() {
    let cols: Vec<_> = header.strip_prefix(':')?.split(' ').collect();
    let [old, new, before, blob, op] = cols.as_slice() else {
      return None;
    };
    let zero = "0000000000000000000000000000000000000000";
    let valid = match *op {
      | "A" => *old == "000000" && *before == zero && oid(blob),
      | "D" => *new == "000000" && *blob == zero && oid(before),
      | "M" | "T" => oid(before) && oid(blob),
      | _ => false,
    };
    if !valid {
      return None;
    }
    if ![old, new].iter().all(|m| matches!(**m, "000000" | "100644" | "100755" | "120000" | "160000")) {
      return None;
    }
    if (*op != "A" && *old == "000000") || (*op != "D" && *new == "000000") {
      return None;
    }
    let file = |m: &str| matches!(m, "100644" | "100755");
    let regular = file(new) && (*op == "A" || (*op == "M" && file(old)));
    changes.push(Change { path: fields.next()?, blob, regular, added: *op == "A", before });
  }
  Some(changes)
}

fn dispatch_subcommand(args: &[String]) -> Option<Option<()>> {
  let cmd = args.first().map(String::as_str)?;
  let rest = &args[1..];
  match cmd {
    | "bench-report" => Some(exit_on_err(bench_report::execute(rest))),
    | "check-workflows" => Some(check_workflows::run(args).map_err(|e| eprintln!("{e}")).ok()),
    // One error line on failure, without the generic message below (#1269).
    | "cargo-mutants" => Some(exit_on_err(cargo_mutants::execute(rest))),
    | "per-crate-check" => Some(exit_on_err(per_crate_check::execute(rest))),
    | "protection-pin" => Some(exit_on_err(protection_pin::execute(rest))),
    | "public-api-coverage" => Some(exit_on_err(public_api_coverage::execute(rest))),
    | "dhat-report" => Some(exit_on_err(dhat_report::execute(rest))),
    | "docs-deploy" => Some(exit_on_err(docs_deploy::execute(rest))),
    | "lean-layout" if rest.is_empty() => Some(exit_on_err(lean_layout::run())),
    | "md-links" if rest.is_empty() => Some(exit_on_err(md_links::run())),
    | "ledger-scala-cases" => Some(ledger_scala_cases::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "veil" => {
      veil::execute(rest);
      Some(Some(()))
    },
    | "domain-primitives" => {
      domain_primitives::execute(rest);
      Some(Some(()))
    },
    | "wasm" => {
      wasm::execute(rest);
      Some(Some(()))
    },
    | "wasm32-check" => {
      wasm32_check::execute(rest);
      Some(Some(()))
    },
    | "spec-kind" => Some(exit_on_err(spec_kind::execute(rest))),
    | "qnt-spec-lint" => Some(exit_on_err(qnt_spec_lint::execute(rest))),
    | "cluster-boundary" => Some(exit_on_err(cluster_boundary::execute(rest))),
    | "crate-layout" => Some(exit_on_err(crate_layout::execute(rest))),
    | "crate-status-matrix" => Some(exit_on_err(crate_status_matrix::execute(rest))),
    | "crate-boundary" => Some(crate_boundary::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "forward-trace" => Some(forward_trace::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "trace-read" => Some(trace_read::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "mbt-fidelity" => Some(mbt_fidelity::execute(args).map_err(|e| eprintln!("{e}")).ok()),
    | "mbt-manifest" => Some(mbt_manifest::execute(args).map_err(|e| eprintln!("{e}")).ok()),
    | "mbt-negative" => Some(mbt_negative::execute(args).map_err(|e| eprintln!("{e}")).ok()),
    | "license-origin" => Some(exit_on_err(license_origin::execute(rest))),
    | "mbt-proof-part" => Some(exit_on_err(mbt_proof_part::execute(rest))),
    | "mbt-replay-policy" => Some(exit_on_err(mbt_replay_policy::execute(rest))),
    | "mbt-trace-evidence" => Some(mbt_trace_evidence::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "quint-shards" => Some(quint_shards::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "claude-review" => Some(claude_review::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "qnt-coverage" => Some(exit_on_err(qnt_coverage::execute(rest))),
    | "release-notes" => Some(exit_on_err(release_notes::execute(rest))),
    | "quint-net" => Some(exit_on_err(quint_net::execute(rest))),
    | "heavy-due" => Some(heavy_dispatch::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "issue-labeler" => Some(exit_on_err(issue_labeler::execute(rest))),
    | "itf-cache" => Some(exit_on_err(itf_cache::execute(rest))),
    | "workflow-route" => Some(workflow_route::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "merge-group-gate" => Some(merge_group_gate::execute(args).map_err(|e| eprintln!("{e}")).ok()),
    | "matrix-plan" => Some(exit_on_err(matrix_plan::execute(rest))),
    | "merge-group-scope" => Some(merge_group_scope::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "merge-group-split" if rest.is_empty() => Some(exit_on_err(merge_group_split::run())),
    | "merge-line" => Some(exit_on_err(merge_line::execute(rest))),
    | "mq-concurrency" => Some(exit_on_err(mq_concurrency::execute(rest))),
    | "check-inventory" | "check-run" | "check-verify" | "install-nextest" => {
      Some(check::execute(args).map_err(|e| eprintln!("{e}")).ok())
    },
    | "xtask-tests" => {
      if xtask_tests::execute(rest) != 0 {
        process::exit(1);
      }
      Some(Some(()))
    },
    | "scope-select" => {
      if scope_select::execute(rest) != 0 {
        process::exit(1);
      }
      Some(Some(()))
    },
    | "check-tools-needed" => Some(tools_check::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | "retry-backoff" => Some(retry_backoff::execute(rest).map_err(|e| eprintln!("{e}")).ok()),
    | _ => None,
  }
}

fn exit_on_err<E: std::fmt::Display>(result: Result<(), E>) -> Option<()> {
  if let Err(e) = result {
    drop(io::stdout().flush());
    eprintln!("{e}");
    drop(io::stderr().flush());
    process::exit(1);
  }
  Some(())
}

fn run() -> Option<()> {
  let args: Vec<_> = env::args().skip(1).collect();
  if let Some(outcome) = dispatch_subcommand(&args) {
    return outcome;
  }
  if let [mode, rev] = args.as_slice() {
    if mode == "inventory" {
      return envelope::snapshot(rev);
    }
  }
  let [mode, event, rest @ ..] = args.as_slice() else {
    return None;
  };
  if !matches!(event.as_str(), "pull_request" | "merge_group") {
    return None;
  }
  let summary = match (mode.as_str(), rest) {
    | ("shadow", []) => {
      let mut raw = vec![];
      io::stdin().read_to_end(&mut raw).ok()?;
      let p = select(&parse(from_utf8(&raw).ok()?)?)?;
      format!("{} {}", p.route, p.summary())
    },
    | ("trees" | "compare", [base, head]) => envelope::evaluate(mode, event, base, head)?,
    | _ => return None,
  };
  println!("{summary}");
  Some(())
}

fn main() -> ExitCode {
  let mut os_args = env::args_os();
  let _program = os_args.next();
  if os_args.next().as_deref() == Some(OsStr::new("lean-lock")) {
    let rest: Vec<OsString> = os_args.collect();
    return lean_lock::execute(&rest);
  }
  let args: Vec<_> = env::args().skip(1).collect();
  if args.first().is_some_and(|s| s == "fast-gates-run") {
    return fast_gates_run::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "light-check") {
    return light_check::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "lean-lint") {
    return lean_lint::execute_lint(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "lean-check") {
    return lean_lint::execute_check(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "lean-seed-layer1") {
    return lean_lint::execute_seed_layer1(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "non-xtask-report") {
    return non_xtask_report::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "quint-fixtures") {
    return quint_fixtures::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "replay-pool") {
    return replay_pool::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "tool-replays") {
    return tool_replays::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "goal-complete-gate") {
    return goal_complete_gate::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "src-hygiene") {
    return src_hygiene::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "lean-omega") {
    return lean_omega::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "lean-targets") {
    return lean_targets::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "lean-kernel-targets") {
    return lean_kernel_targets::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "typed-actor-context-tests") {
    return typed_actor_context_tests::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "pekko-differences") {
    return pekko_differences::execute(&args[1..]);
  }
  if matches!(args.first().map(String::as_str), Some("audit" | "capture" | "verify")) {
    return match evidence_audit::execute(&args) {
      | Ok(()) => ExitCode::SUCCESS,
      | Err(e) => {
        eprintln!("{e}");
        ExitCode::FAILURE
      },
    };
  }
  if run().is_some() {
    ExitCode::SUCCESS
  } else {
    eprintln!("invalid diff or incomplete verification");
    ExitCode::FAILURE
  }
}
