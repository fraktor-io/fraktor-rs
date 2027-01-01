// SPDX-License-Identifier: Apache-2.0
//! The classifiers read text, which the extraction to Lean leaves out, so their tables are checked
//! here. The decisions are proved in `tools/lean/tooling/WorkflowsPolicy/CheckTestsSetup.lean`.
use workflows_domain::{
  check_tests_setup::{classify_action, classify_word, setup_fault, CommandWord, SetupAction, SetupFault},
  registry_cache::{registry_cache_fault, CacheStep, CacheUse, RegistryCacheFault, WorkspaceUse},
};

const STEP: CacheStep = CacheStep { at: 2, conditional: false, own_key: true, keeps_targets: false };
const LISTED_AND_BUILT: WorkspaceUse = WorkspaceUse { listed: 1, built: true };
const CACHE: CacheUse<'static> = CacheUse { steps: &[STEP], workspaces: &[LISTED_AND_BUILT], jobs_at: Some(3) };

#[test]
fn the_action_table_names_what_check_needs() {
  let needed = [
    ("actions/checkout", SetupAction::Checkout),
    ("./.github/actions/workspace-rust", SetupAction::WorkspaceRust),
    ("Swatinem/rust-cache", SetupAction::RustCache),
    ("./.github/actions/cargo-build-jobs", SetupAction::CargoBuildJobs),
    ("./.github/actions/cargo-make", SetupAction::CargoMake),
    ("actions/download-artifact", SetupAction::DownloadArtifact),
  ];
  for (name, action) in needed {
    assert_eq!(classify_action(name), action, "{name}");
    assert_eq!(setup_fault(&[action], &[], CACHE), None, "{name}");
  }
  for name in ["astral-sh/setup-uv", "./.github/actions/cargo-make/", "actions/checkout@v5", "Actions/Checkout", ""] {
    assert_eq!(classify_action(name), SetupAction::Other, "{name}");
  }
  assert_eq!(setup_fault(&[SetupAction::Checkout, SetupAction::Other], &[], CACHE), Some(SetupFault::UnusedAction(1)));
}

#[test]
fn the_word_table_names_the_tools_of_the_shards() {
  let tools = [
    ("--download", CommandWord::Download),
    ("install-nextest", CommandWord::InstallNextest),
    ("uv", CommandWord::Uv),
    ("uvx", CommandWord::Uvx),
  ];
  for (text, word) in tools {
    assert_eq!(classify_word(text), word, "{text}");
    let fault = setup_fault(&[], &[CommandWord::Other, word], CACHE);
    assert_eq!(fault, Some(SetupFault::ShardTool(1)), "{text}");
  }
  for text in ["cargo", "--locked", "uvicorn", "download", "makers", ""] {
    assert_eq!(classify_word(text), CommandWord::Other, "{text}");
  }
  assert_eq!(setup_fault(&[], &[CommandWord::Other], CACHE), None);
}

#[test]
fn each_broken_cache_rule_has_its_own_fault() {
  use RegistryCacheFault::{AfterBuildJobs, Conditional, SharedKey, StepCount, Targets, Workspaces};
  let with_step = |step: CacheStep| registry_cache_fault(CacheUse { steps: &[step], ..CACHE });
  assert_eq!(registry_cache_fault(CACHE), None);
  assert_eq!(registry_cache_fault(CacheUse { jobs_at: None, ..CACHE }), None);
  assert_eq!(registry_cache_fault(CacheUse { steps: &[], ..CACHE }), Some(StepCount));
  assert_eq!(registry_cache_fault(CacheUse { steps: &[STEP, STEP], ..CACHE }), Some(StepCount));
  for (listed, built) in [(0, true), (2, true), (1, false)] {
    let workspaces = [LISTED_AND_BUILT, WorkspaceUse { listed, built }];
    assert_eq!(registry_cache_fault(CacheUse { workspaces: &workspaces, ..CACHE }), Some(Workspaces));
  }
  assert_eq!(with_step(CacheStep { at: 3, ..STEP }), Some(AfterBuildJobs));
  assert_eq!(with_step(CacheStep { conditional: true, ..STEP }), Some(Conditional));
  assert_eq!(with_step(CacheStep { own_key: false, ..STEP }), Some(SharedKey));
  assert_eq!(with_step(CacheStep { keeps_targets: true, ..STEP }), Some(Targets));
  assert_eq!(setup_fault(&[], &[], CacheUse { steps: &[], ..CACHE }), Some(SetupFault::Cache(StepCount)));
}
