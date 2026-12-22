// SPDX-License-Identifier: Apache-2.0
use super::{CI_SUCCESS_TAG_NAME, READY_JOBS};
use crate::draft_skip::{
  DraftCheck, RequiredCheck, RequiredGuard,
  SkipPolicy::{
    self, CiSuccessTag, CodeJob, DocsJob, DraftOnly, DraftOrDocs, DraftOrDocsOrPassingCode, Optional, Veil,
  },
};

pub const MAIN_PR_CI: &str = "Main PR CI";
pub const LEAN_VERIFY: &str = "Lean Verify";
pub const PR_READINESS_TESTS: &str = "PR readiness tests";
pub const MAIN_CHECK_NAME: &str = "Run CI / check";
pub const DOCS_CHECK_NAME: &str = "Run CI / docs-check";

/// These review services may report `SKIPPED` on any pull request.
pub const KNOWN_AUTOMATED_REVIEWERS: &[&str] = &["CodeRabbit", "Cursor Bugbot", "Codex", "Sourcery review"];

const fn exact(name: &'static str, workflow: &'static str, policy: SkipPolicy) -> DraftCheck<'static> {
  DraftCheck { name, workflow: Some(workflow), policy }
}

const fn any_workflow(name: &'static str, policy: SkipPolicy) -> DraftCheck<'static> {
  DraftCheck { name, workflow: None, policy }
}

const fn required(
  name: &'static str,
  workflow: &'static str,
  guard: Option<RequiredGuard<&'static str>>,
) -> RequiredCheck<&'static str> {
  RequiredCheck { name, workflow, guard }
}

const fn guard(condition: &'static str, allows_needs: bool) -> Option<RequiredGuard<&'static str>> {
  Some(RequiredGuard { condition, allows_needs })
}

/// These checks must succeed. A potentially skipped job may only use its reviewed guard.
pub const REQUIRED_CHECKS: &[RequiredCheck<&str>] = &[
  required("Fraktor CI Gate", MAIN_PR_CI, guard("${{ !cancelled() }}", true)),
  required(
    "Lean Verify Gate",
    LEAN_VERIFY,
    guard("${{ always() && (github.event_name == 'pull_request' || github.event_name == 'merge_group') }}", true),
  ),
  required("Docs CI Gate", "Docs CI", guard("${{ always() && !cancelled() }}", true)),
  required("Bug PR MBT evidence", "Bug PR MBT", None),
  required(
    "Run CI / pr-ci-jobs",
    MAIN_PR_CI,
    guard("${{ github.event_name == 'pull_request' || github.event_name == 'merge_group' }}", false),
  ),
  required("Detect Lean Changes", LEAN_VERIFY, None),
  required("Detect doc changes", "Docs CI", None),
];

const CHECKS: &[DraftCheck<'static>] = &[
  any_workflow("Run CI / fast-gates", CodeJob),
  any_workflow("Run CI / windows", CodeJob),
  any_workflow("Run CI / id-allocator", CodeJob),
  any_workflow(DOCS_CHECK_NAME, DocsJob),
  exact(MAIN_CHECK_NAME, MAIN_PR_CI, DraftOrDocs),
  exact("Run CI / check-tests", MAIN_PR_CI, DraftOrDocs),
  exact("Run CI / check-lints", MAIN_PR_CI, DraftOrDocs),
  exact("Run CI / quint-parts", MAIN_PR_CI, DraftOrDocs),
  // Draft matrix skips have the unexpanded name. Ready runs report individual shards.
  exact("Run CI / check-tests-workspace", MAIN_PR_CI, DraftOrDocsOrPassingCode),
  exact("Run CI / quint (${{ matrix.label }})", MAIN_PR_CI, DraftOrDocsOrPassingCode),
  exact("Run CI / check-tools", MAIN_PR_CI, Optional),
  exact("Run CI / merge-group-preflight", MAIN_PR_CI, Optional),
  exact("Run CI / merge-group-tests", MAIN_PR_CI, Optional),
  exact("Run CI / no-std-reentry", MAIN_PR_CI, Optional),
  exact("Run CI / wasm-browser-runtime", MAIN_PR_CI, Optional),
  exact("Run CI / execution-host-link-check", MAIN_PR_CI, Optional),
  exact("Run CI / kernel-no-std", MAIN_PR_CI, Optional),
  exact("Run CI / ignored-tests", MAIN_PR_CI, Optional),
  exact("Run CI / bug-pr-mbt", MAIN_PR_CI, Optional),
  exact("Run CI / cargo-mutants (CounterMatrix)", MAIN_PR_CI, Optional),
  exact("Run CI / schedule-gate", MAIN_PR_CI, Optional),
  exact(
    "Quint Verify (Changed PR Specs ${{ matrix.shard }}/${{ needs.select.outputs.total_shards }})",
    "Quint Verify (Changed PR Specs)",
    Optional,
  ),
  exact("Veil spec checks", LEAN_VERIFY, Veil),
  exact(CI_SUCCESS_TAG_NAME, LEAN_VERIFY, CiSuccessTag),
  exact(CI_SUCCESS_TAG_NAME, PR_READINESS_TESTS, CiSuccessTag),
  any_workflow("Trivy", Optional),
  any_workflow("cargo-audit", Optional),
  any_workflow("CodSpeed benchmarks", Optional),
  any_workflow("select", Optional),
  any_workflow("CodeQL", Optional),
  any_workflow("Analyze", Optional),
  any_workflow("Analyze (rust)", Optional),
  any_workflow("Analyze (python)", Optional),
  any_workflow("Analyze (actions)", Optional),
  any_workflow("Analyze (javascript-typescript)", Optional),
  any_workflow("Analyze (${{ matrix.language }})", Optional),
  any_workflow("Lean proofs", Optional),
  any_workflow("Docs public hygiene", Optional),
  any_workflow("Website check", Optional),
  any_workflow("Doc semantic verify", Optional),
  any_workflow("Quint Verify (Full, changed specs)", Optional),
  any_workflow("Quint Full specs", Optional),
  any_workflow("Quint Verify (Full)", Optional),
  any_workflow("Quint Verify time margin", Optional),
  any_workflow("Quint Verify (PR, shard ${{ matrix.shard }}/7)", Optional),
  any_workflow("Claude review gate", Optional),
  any_workflow("Claude review", Optional),
  any_workflow("Claude review post", Optional),
];

/// The checks that can be skipped under the matching runtime policy.
pub fn draft_checks() -> impl Iterator<Item = DraftCheck<'static>> {
  CHECKS
    .iter()
    .copied()
    .chain(READY_JOBS.iter().map(|job| exact(job.check, job.workflow, DraftOnly)))
    .chain(KNOWN_AUTOMATED_REVIEWERS.iter().map(|name| any_workflow(name, Optional)))
}
