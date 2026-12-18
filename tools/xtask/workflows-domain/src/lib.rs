// SPDX-License-Identifier: Apache-2.0
#![no_std]
mod contract;
mod routing;
pub use contract::{
  Layout, CHECK, CHECK_LINTS, CHECK_TESTS, CI_ONLY, DOCS_CHECK, EVENTS, FAST_GATES, GATE, IGNORED_TESTS, ISSUE_READERS,
  LINTS, LOCAL, ROUTED, SELECT, SELECTED, SINGLE, SONAR, TESTS,
};
pub use routing::{
  holds, route, rules, takes_self_hosted, DispatchRunner, Draft, Event, Job, Origin, Os, Phase, Run, Runner, When,
};

/// One action and one event valuation, checked universally by the workflow reader.
pub struct Policy {
  pub layout:          bool,
  pub gate:            bool,
  pub routing:         bool,
  pub cache_write:     bool,
  pub push:            bool,
  pub main:            bool,
  pub external:        bool,
  pub revision_length: usize,
  pub lower_hex:       bool,
  pub cancelled:       bool,
  pub tests:           bool,
  pub lints:           bool,
}

/// Reject incomplete or cancelled dependencies even if both producers report success.
pub fn accepts_workflow(p: &Policy) -> bool {
  p.layout
    && p.gate
    && p.routing
    && (!p.cache_write || (p.push && p.main))
    && (!p.external || (p.revision_length == 40 && p.lower_hex))
    && !p.cancelled
    && p.tests
    && p.lints
}

/// Accept only repository-local actions or external actions pinned to a commit.
pub fn action_allowed(policy: &Policy, uses: &str, save: Option<&str>) -> bool {
  let (name, revision) = uses.split_once('@').unwrap_or((uses, ""));
  let cache = name.eq_ignore_ascii_case("Swatinem/rust-cache") && save != Some("false");
  let guard =
    save.and_then(|s| s.strip_prefix("${{ ")).and_then(|s| s.strip_suffix(" }}")).and_then(|s| s.split_once(" && "));
  let (event, reference) = guard.unwrap_or_default();
  accepts_workflow(&Policy {
    external: !name.starts_with("./"),
    revision_length: revision.len(),
    lower_hex: revision.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
    cache_write: cache || policy.cache_write,
    push: if cache { event == "github.event_name == 'push'" } else { policy.push },
    main: if cache { reference == "github.ref == 'refs/heads/main'" } else { policy.main },
    ..*policy
  })
}

/// Run the checker on Python gate inputs or a changed or unreadable local tooling diff.
pub fn should_run_workflows(python_selected: bool, docs_only: bool, xtask_changed: bool, diff_readable: bool) -> bool {
  python_selected || (!docs_only && (xtask_changed || !diff_readable))
}
