// SPDX-License-Identifier: Apache-2.0
use alloc::{collections::BTreeSet, vec, vec::Vec};

pub(crate) const JOBS: [&str; 5] = [
  "heavy/no-std-reentry",
  "heavy/kernel-no-std",
  "heavy/embedded-link-check",
  "heavy/execution-host-link-check",
  "heavy/condition-one-coverage",
];
const ALL: u8 = 31;
const REENTRY: u8 = 1;
const EMBED: u8 = 4;
const KERNEL: u8 = 2 | 16;

pub struct Change<'a> {
  pub path:    &'a str,
  pub blob:    &'a str,
  pub regular: bool,
  pub added:   bool,
  pub before:  &'a str,
}

pub struct Plan {
  pub route:       &'static str,
  pub independent: Vec<&'static str>,
  pub required:    Vec<&'static str>,
}

enum Impact {
  Docs,
  Tool,
  Product(u8),
  Shared,
}

const ISOLATED_MODELS: [(&str, &str); 6] = [
  ("quint-verify/merge_line.json", "d349ba6c37ae8ca4b8651cfa9de3931472e17643"),
  ("quint-verify/review_gate.json", "c7c0f81d70f5a6d0ec934190eb1de570f4c0b9e0"),
  ("quint-verify/review_scan.json", "fc93e1faabaf84feb7db236b0e8f12de853501f6"),
  ("tools/xtask/xtask/merge_line.qnt", "03fb5b489b0e21e7d50ec6ef983913acbcd8b2dc"),
  ("tools/xtask/xtask/review_gate.qnt", "51ffce8797d341f018aef3af1a47f1cc1734afd7"),
  ("tools/xtask/xtask/review_scan.qnt", "da90c7ddcf3313295968a24d4ad1eb80235dbba8"),
];

fn pinned(path: &str, blob: &str) -> bool {
  ISOLATED_MODELS.contains(&(path, blob))
}

fn product(path: &str) -> Option<u8> {
  let (owner, rest) = path.strip_prefix("crates/")?.split_once('/')?;
  Some(match owner {
    | "fraktor-actor-kernel" | "fraktor-actor-port" | "fraktor-actor-domain" => ALL,
    | "fraktor-actor-adaptor-std" => REENTRY | EMBED,
    | "fraktor-actor" if rest.starts_with("tests/") => KERNEL | EMBED,
    | "fraktor-actor" | "fraktor-actor-adaptor-tokio" => EMBED,
    | "fraktor-actor-typed-kernel" | "fraktor-stream-kernel" | "fraktor-stream-domain" | "fraktor-stream-port" => {
      REENTRY
    },
    | "fraktor-stream-testkit" | "fraktor-stream-typed-kernel" | "fraktor-testkit" | "fraktor-testkit-typed" => 0,
    | owner if owner == "fraktor-config" || owner.starts_with("fraktor-config-") => 0,
    | _ => return None,
  })
}

/// Text and the images it shows: the file names that are documentation outside the excluded
/// directories, as `DOCS_ONLY_SUFFIXES` in `scripts/select_pr_ci_jobs.py`.
fn md_or_png(p: &str) -> bool {
  p.ends_with(".md") || p.ends_with(".png")
}

/// The pages whose templates the tests of `qnt-spec-lint` read (#3000).
fn read_by_tests(p: &str) -> bool {
  matches!(p, "docs/design/spec-kind.md" | "docs/design/spec-kind.ja.md")
}

/// True when `p` is a documentation path the Clippy selection may skip (#1656).
pub fn docs_path(p: &str) -> bool {
  if p.starts_with("website/") || p.starts_with("tools/doc-semantic-verify/") {
    return !p.ends_with(".qnt");
  }
  if p.starts_with(".github/") {
    if p.starts_with(".github/actions/") || p.starts_with(".github/tests/") {
      return false;
    }
    return p == ".github/CODEOWNERS"
      || p.ends_with(".md")
      || (p.starts_with(".github/ISSUE_TEMPLATE/") && (p.ends_with(".yaml") || p.ends_with(".yml")));
  }
  md_or_png(p)
    && !read_by_tests(p)
    && !p.starts_with("crates/")
    && !(p.starts_with("tools/") && (p.contains("/src/") || p.contains("/tests/")))
}

fn impact(c: &Change<'_>, consumer: bool) -> Impact {
  use Impact::*;
  let p = c.path;
  if !c.regular || p.ends_with("/Cargo.lock") || p == "Cargo.lock" || p == "Cargo.toml" {
    return Shared;
  }
  if p.ends_with("/Cargo.toml") {
    if !consumer {
      return Shared;
    }
    if matches!(p, "tools/xtask/xtask/Cargo.toml" | "tools/xtask/xtask-domain/Cargo.toml") {
      return Tool;
    }
    if docs_path(p) {
      return Shared;
    }
    if matches!(
      p,
      "benchmarks/actor-compare/Cargo.toml"
        | "benchmarks/codspeed/Cargo.toml"
        | "scripts/issue-263/arm-link/Cargo.toml"
        | "tools/no-test-support-verify/Cargo.toml"
        | "crates/fraktor-stream/Cargo.toml"
        | "crates/fraktor-stream-adaptor-deflate/Cargo.toml"
        | "crates/fraktor-stream-adaptor-std/Cargo.toml"
        | "crates/fraktor-stream-adaptor-zstd/Cargo.toml"
        | "crates/fraktor-remote-kernel/Cargo.toml"
    ) {
      return Product(ALL);
    }
    if p == "tools/embedded-link-check/Cargo.toml" {
      return Product(EMBED);
    }
  }
  if docs_path(p) {
    return Docs;
  }
  if (c.added || consumer) && pinned(p, c.blob) {
    return Tool;
  }
  match p {
    | "tools/xtask/xtask/src/merge_line.rs"
    | "tools/xtask/xtask-domain/src/merge_line.rs"
    | "tools/xtask/xtask-domain/src/release.rs"
    | "tools/xtask/xtask/src/bin/release.rs"
    | "tools/xtask/xtask/tests/release.rs" => Tool,
    | _ if read_by_tests(p) => Tool,

    | _ if p.starts_with("tools/kernel-source-tests/") || p.starts_with("tools/kernel-test-host/") => Product(KERNEL),
    | _ if p.starts_with("tools/no-std-reentry-verify/") => Product(REENTRY),
    | _ if p.starts_with("examples/") => Product(0),
    | _ => product(p).map_or(Shared, Product),
  }
}

pub fn select(changes: &[Change<'_>]) -> Option<Plan> {
  resolve(changes, &[], false)
}

pub(crate) fn resolve(changes: &[Change<'_>], consumers: &[Change<'_>], uncertain: bool) -> Option<Plan> {
  let (mut docs, mut tool, mut product, mut mask) = (false, false, false, 0);
  let mut paths = BTreeSet::new();
  if changes.is_empty() {
    return None;
  }
  for (i, c) in changes.iter().chain(consumers).enumerate() {
    if !paths.insert(c.path) || c.path.contains('\\') || c.path.split('/').any(|s| matches!(s, "" | "." | "..")) {
      return None;
    }
    match impact(c, i >= changes.len()) {
      | Impact::Docs => docs = true,
      | Impact::Tool => tool = true,
      | Impact::Product(m) => {
        product = true;
        mask |= m;
      },
      | Impact::Shared => {
        tool = true;
        product = true;
      },
    }
  }
  if uncertain {
    tool = true;
    product = true;
  }
  if tool && product {
    mask = ALL;
  }
  let route = match (tool, product) {
    | (true, true) => "both",
    | (true, false) => "tools",
    | (false, true) => "product",
    | _ => "docs",
  };
  let mut required = vec!["trusted-base", "candidate"];
  if docs && route == "docs" {
    required.push("docs-check");
  }
  if product || tool {
    required.push("fast-gates");
  }
  if tool {
    required.extend(["tools-locked", "tools-quint", "tools-cli-mbt", "tools-negative", "tools-lean", "tools-axioms"]);
  }
  if product {
    required.extend([
      "check",
      "syn_checker",
      "itf-cache-verify",
      "itf-mbt",
      "quint-pr-checks",
      "windows",
      "id-allocator",
      "quint-shards",
      "quint-shards-accepts-any-split",
      "quint-shards-accepts-unreceived-plan",
      "quint-shards-leaves-out-when-all",
      "quint-shards-publishes-without-every",
    ]);
    for (i, job) in JOBS.iter().enumerate() {
      if mask & (1 << i) != 0 {
        required.push(*job);
      }
    }
  }
  let independent = docs_targets(changes, consumers);
  Some(Plan { route, required, independent })
}

fn docs_targets(changes: &[Change<'_>], consumers: &[Change<'_>]) -> Vec<&'static str> {
  let mut targets = Vec::new();
  let (mut hygiene, mut site, mut semantic) = (false, false, false);
  for c in changes.iter().chain(consumers) {
    let p = c.path;
    let meta = matches!(p, "scripts/detect_docs_ci_changes.py" | ".github/workflows/docs-ci.yml");
    site |= meta || p.starts_with("website/");
    semantic |= meta || p.starts_with("website/docs/") || p.starts_with("tools/doc-semantic-verify/");
    hygiene |= site || semantic || p.starts_with("docs/") || md_or_png(p) || docs_path(p);
  }
  if hygiene {
    targets.push("docs-ci/hygiene");
  }
  if site {
    targets.push("docs-ci/website");
  }
  if semantic {
    targets.push("docs-ci/semantic");
  }
  targets
}

impl Plan {
  pub fn summary(&self) -> alloc::string::String {
    self.required.iter().chain(&self.independent).copied().collect::<Vec<_>>().join(" ")
  }

  pub fn apply_stage(
    &mut self,
    stage: &str,
    attempt: u32,
    website: bool,
    semantic: bool,
    check_tools: bool,
    quint_pr_checks: bool,
  ) {
    let stage_kind = crate::evidence_policy::classify_stage(stage);
    let route_kind = crate::evidence_policy::classify_route(self.route);
    self.independent.retain(|s| {
      crate::evidence_policy::retain_independent(
        crate::evidence_policy::classify_independent(s),
        stage_kind,
        attempt,
        website,
        semantic,
      )
    });
    self.required.retain(|s| {
      crate::evidence_policy::retain_required(
        crate::evidence_policy::classify_required(s),
        route_kind,
        stage_kind,
        check_tools,
        quint_pr_checks,
      )
    });
    if crate::evidence_policy::adds_merge_group_pipeline(route_kind, stage_kind) {
      self.required.extend(["merge-group-preflight", "syn_checker", "merge-group-tests"]);
    }
  }
}
