// SPDX-License-Identifier: Apache-2.0
//! The setup that `check` may have to join the test shards. Every pull request waits for this job
//! after the last shard, and it only joins what the shards uploaded, so it installs nothing that none
//! of its steps uses. Proved in `tools/lean/tooling/WorkflowsPolicy/CheckTestsSetup.lean`.

use crate::registry_cache::{registry_cache_fault, CacheUse, RegistryCacheFault};

/// The action of one step: those that a step of `check` needs, and every other one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SetupAction {
  Checkout,
  WorkspaceRust,
  RustCache,
  CargoBuildJobs,
  CargoMake,
  DownloadArtifact,
  /// Costs time on the critical path and serves no step.
  Other,
}

/// One word of a command: those that fetch or start a tool of the test shards, and every other one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandWord {
  /// `--download`, with which the nextest archive is fetched.
  Download,
  InstallNextest,
  Uv,
  Uvx,
  Other,
}

/// The first rule that the setup breaks. An index names the action or the word that breaks it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SetupFault {
  UnusedAction(usize),
  ShardTool(usize),
  Cache(RegistryCacheFault),
}

/// Classifies the `uses` of a step without its version.
pub fn classify_action(name: &str) -> SetupAction {
  match name {
    | "actions/checkout" => SetupAction::Checkout,
    | "./.github/actions/workspace-rust" => SetupAction::WorkspaceRust,
    | "Swatinem/rust-cache" => SetupAction::RustCache,
    | "./.github/actions/cargo-build-jobs" => SetupAction::CargoBuildJobs,
    | "./.github/actions/cargo-make" => SetupAction::CargoMake,
    | "actions/download-artifact" => SetupAction::DownloadArtifact,
    | _ => SetupAction::Other,
  }
}

/// Classifies one word of a `run` script.
pub fn classify_word(word: &str) -> CommandWord {
  match word {
    | "--download" => CommandWord::Download,
    | "install-nextest" => CommandWord::InstallNextest,
    | "uv" => CommandWord::Uv,
    | "uvx" => CommandWord::Uvx,
    | _ => CommandWord::Other,
  }
}

fn is_needed(action: SetupAction) -> bool {
  matches!(
    action,
    SetupAction::Checkout
      | SetupAction::WorkspaceRust
      | SetupAction::RustCache
      | SetupAction::CargoBuildJobs
      | SetupAction::CargoMake
      | SetupAction::DownloadArtifact
  )
}

fn is_shard_tool(word: CommandWord) -> bool {
  matches!(word, CommandWord::Download | CommandWord::InstallNextest | CommandWord::Uv | CommandWord::Uvx)
}

fn first_unused_action(actions: &[SetupAction]) -> Option<usize> {
  let mut index = 0;
  while index < actions.len() {
    if !is_needed(actions[index]) {
      return Some(index);
    }
    index += 1;
  }
  None
}

fn first_shard_tool(words: &[CommandWord]) -> Option<usize> {
  let mut index = 0;
  while index < words.len() {
    if is_shard_tool(words[index]) {
      return Some(index);
    }
    index += 1;
  }
  None
}

/// The first rule that the setup breaks: the actions, then the words of the commands, then the
/// cache.
pub fn setup_fault(actions: &[SetupAction], words: &[CommandWord], cache: CacheUse<'_>) -> Option<SetupFault> {
  if let Some(index) = first_unused_action(actions) {
    return Some(SetupFault::UnusedAction(index));
  }
  if let Some(index) = first_shard_tool(words) {
    return Some(SetupFault::ShardTool(index));
  }
  match registry_cache_fault(cache) {
    | Some(fault) => Some(SetupFault::Cache(fault)),
    | None => None,
  }
}
