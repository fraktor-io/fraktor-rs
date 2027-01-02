// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask lean-targets`: whether the files in `tools/lean/targets/`, `lakefile.lean`,
//! the Lean sources and `lean-verify.yml` agree with one another (#2142, #2426, #2164).

use alloc::{collections::BTreeSet, format, string::String, vec::Vec};

/// The value that a target file gives one of its lists.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListState {
  Absent,
  /// No list, or a list with something else than non-empty strings.
  Malformed,
  Empty,
  Filled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListKey {
  RustPaths,
  LeanPaths,
  DependsOn,
  Roots,
}

/// What a target file holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Registration {
  pub unknown_keys:     bool,
  pub rust_paths:       ListState,
  pub lean_paths:       ListState,
  pub depends_on:       ListState,
  pub roots:            ListState,
  /// `src_dir` is absent or a string, and `default_target` is absent or a boolean.
  pub scalars_readable: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistrationVerdict {
  Complete,
  UnknownKeys,
  MalformedList(ListKey),
  MalformedScalar,
  /// The target can be read, but no proof file selects it.
  NoLeanPaths,
}

fn is_readable(key: ListKey, state: ListState) -> bool {
  match (key, state) {
    | (_, ListState::Filled) => true,
    | (_, ListState::Malformed) => false,
    | (ListKey::RustPaths | ListKey::LeanPaths, ListState::Empty) => true,
    | (ListKey::RustPaths | ListKey::LeanPaths, ListState::Absent) => false,
    | (ListKey::DependsOn, _) => true,
    | (ListKey::Roots, ListState::Absent) => true,
    | (ListKey::Roots, ListState::Empty) => false,
  }
}

/// Names the first reason why a target file cannot be used.
pub fn registration_verdict(file: Registration) -> RegistrationVerdict {
  if file.unknown_keys {
    RegistrationVerdict::UnknownKeys
  } else if !is_readable(ListKey::RustPaths, file.rust_paths) {
    RegistrationVerdict::MalformedList(ListKey::RustPaths)
  } else if !is_readable(ListKey::LeanPaths, file.lean_paths) {
    RegistrationVerdict::MalformedList(ListKey::LeanPaths)
  } else if !is_readable(ListKey::DependsOn, file.depends_on) {
    RegistrationVerdict::MalformedList(ListKey::DependsOn)
  } else if !is_readable(ListKey::Roots, file.roots) {
    RegistrationVerdict::MalformedList(ListKey::Roots)
  } else if !file.scalars_readable {
    RegistrationVerdict::MalformedScalar
  } else {
    match file.lean_paths {
      | ListState::Empty => RegistrationVerdict::NoLeanPaths,
      | _ => RegistrationVerdict::Complete,
    }
  }
}

/// Whether a target may depend on the target that an entry of `depends_on` names. `named` is `None`
/// when no target has that name.
pub fn may_depend_on(target: usize, named: Option<usize>) -> bool {
  match named {
    | Some(named) => named != target,
    | None => false,
  }
}

/// Why the check looks at a path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathRole {
  /// A file that every target needs.
  SharedFile,
  Workflow,
  Lakefile,
  RootModule,
  RustPath,
  LeanPath,
  AxiomsFile,
  CrateDir,
  CommittedFile,
  /// `tools/lean/targets.json`, which the files in `tools/lean/targets/` replace.
  RetiredManifest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathState {
  /// No value, or `null`.
  Unset,
  NotText,
  /// A glob, which may match nothing.
  Pattern,
  Missing,
  Present,
}

pub fn is_path_fault(role: PathRole, state: PathState) -> bool {
  match (role, state) {
    | (PathRole::RetiredManifest, PathState::Present) => true,
    | (PathRole::RetiredManifest, _) => false,
    | (_, PathState::Present) => false,
    | (PathRole::RustPath | PathRole::LeanPath, PathState::Pattern) => false,
    | (PathRole::AxiomsFile, PathState::Unset) => false,
    // `is_extract_fault` reports an absent `crate_dir`.
    | (PathRole::CrateDir, PathState::Unset | PathState::NotText) => false,
    | _ => true,
  }
}

/// The `extract` entry of a target file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Extract {
  /// Absent or `null`: the target has no Rust to extract.
  Unset,
  NotAnObject,
  Object,
}

/// A part of `extract` that the check looks at.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExtractPart {
  Entry,
  RequiredKey {
    present: bool,
  },
  /// 0 files also stand for a value that is no list.
  GeneratedFiles {
    files: usize,
  },
}

pub fn is_extract_fault(extract: Extract, part: ExtractPart) -> bool {
  match (extract, part) {
    | (Extract::NotAnObject, ExtractPart::Entry) => true,
    | (Extract::Object, ExtractPart::RequiredKey { present }) => !present,
    | (Extract::Object, ExtractPart::GeneratedFiles { files }) => files == 0,
    | _ => false,
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportVerdict {
  /// No target has the module: it is from Mathlib, Aeneas or a shared library.
  Foreign,
  Own,
  Declared,
  /// The module is of this target, which `depends_on` does not name.
  Undeclared(usize),
}

fn longest_owner(owners: &[Option<usize>]) -> Option<usize> {
  let mut longest = None;
  let mut index = 0;
  while index < owners.len() {
    if owners[index].is_some() {
      longest = owners[index];
    }
    index += 1;
  }
  longest
}

fn names(targets: &[usize], target: usize) -> bool {
  let mut index = 0;
  while index < targets.len() {
    if targets[index] == target {
      return true;
    }
    index += 1;
  }
  false
}

/// Judges an import in a file of `target`. `owners` has an entry for each prefix of the module
/// name, the shortest first: the target that has a root of that name.
pub fn import_verdict(target: usize, owners: &[Option<usize>], depends_on: &[usize]) -> ImportVerdict {
  match longest_owner(owners) {
    | None => ImportVerdict::Foreign,
    | Some(owner) => {
      if owner == target {
        ImportVerdict::Own
      } else if names(depends_on, owner) {
        ImportVerdict::Declared
      } else {
        ImportVerdict::Undeclared(owner)
      }
    },
  }
}

/// The `pull_request` trigger of `lean-verify.yml`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PullRequest {
  Absent,
  EveryPath,
  /// With `paths` or `paths-ignore`, a pull request can wait for a required check that never
  /// starts.
  SomePaths,
}

/// Variables that named the functions to extract before the target files did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StartVariables {
  pub child_selection: bool,
  pub bits:            bool,
  pub ledger:          bool,
}

/// What the steps of the job `changes` run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChangesJob {
  pub selects_targets:  bool,
  pub checks_isolation: bool,
}

/// The subcommands of `scripts/lean_verify_ci.py` that the job `verify` runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifyJob {
  pub extract:        bool,
  pub diff:           bool,
  pub sync_generated: bool,
  pub verify_proofs:  bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GateJob {
  /// The name that branch protection requires.
  pub has_required_name: bool,
  pub needs_changes:     bool,
  pub needs_verify:      bool,
  pub runs_always:       bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Workflow {
  pub pull_request:    PullRequest,
  pub merge_group:     bool,
  pub start_variables: StartVariables,
  pub changes:         Option<ChangesJob>,
  pub verify:          Option<VerifyJob>,
  pub gate:            Option<GateJob>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartVariable {
  ChildSelection,
  Bits,
  Ledger,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Job {
  Changes,
  Verify,
  Gate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VerifyCommand {
  Extract,
  Diff,
  SyncGenerated,
  VerifyProofs,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkflowRule {
  RunsOnPullRequest,
  RunsOnEveryPath,
  RunsOnMergeGroup,
  HasNoStartVariable(StartVariable),
  HasJob(Job),
  GateHasRequiredName,
  GateNeedsTheOtherJobs,
  GateRunsAlways,
  ChangesSelectsTargets,
  ChangesChecksIsolation,
  VerifyRuns(VerifyCommand),
}

impl WorkflowRule {
  /// Every rule, in the order of the report.
  pub const ALL: [Self; 18] = [
    Self::RunsOnPullRequest,
    Self::RunsOnEveryPath,
    Self::RunsOnMergeGroup,
    Self::HasNoStartVariable(StartVariable::ChildSelection),
    Self::HasNoStartVariable(StartVariable::Bits),
    Self::HasNoStartVariable(StartVariable::Ledger),
    Self::HasJob(Job::Changes),
    Self::HasJob(Job::Verify),
    Self::HasJob(Job::Gate),
    Self::GateHasRequiredName,
    Self::GateNeedsTheOtherJobs,
    Self::GateRunsAlways,
    Self::ChangesSelectsTargets,
    Self::ChangesChecksIsolation,
    Self::VerifyRuns(VerifyCommand::Extract),
    Self::VerifyRuns(VerifyCommand::Diff),
    Self::VerifyRuns(VerifyCommand::SyncGenerated),
    Self::VerifyRuns(VerifyCommand::VerifyProofs),
  ];
}

fn has_start_variable(variables: StartVariables, variable: StartVariable) -> bool {
  match variable {
    | StartVariable::ChildSelection => variables.child_selection,
    | StartVariable::Bits => variables.bits,
    | StartVariable::Ledger => variables.ledger,
  }
}

fn verify_runs(job: VerifyJob, command: VerifyCommand) -> bool {
  match command {
    | VerifyCommand::Extract => job.extract,
    | VerifyCommand::Diff => job.diff,
    | VerifyCommand::SyncGenerated => job.sync_generated,
    | VerifyCommand::VerifyProofs => job.verify_proofs,
  }
}

/// Whether the workflow breaks a rule. A missing job breaks `HasJob` and none of the rules about
/// what that job does.
pub fn is_workflow_fault(workflow: Workflow, rule: WorkflowRule) -> bool {
  match rule {
    | WorkflowRule::RunsOnPullRequest => matches!(workflow.pull_request, PullRequest::Absent),
    | WorkflowRule::RunsOnEveryPath => matches!(workflow.pull_request, PullRequest::SomePaths),
    | WorkflowRule::RunsOnMergeGroup => !workflow.merge_group,
    | WorkflowRule::HasNoStartVariable(variable) => has_start_variable(workflow.start_variables, variable),
    | WorkflowRule::HasJob(Job::Changes) => workflow.changes.is_none(),
    | WorkflowRule::HasJob(Job::Verify) => workflow.verify.is_none(),
    | WorkflowRule::HasJob(Job::Gate) => workflow.gate.is_none(),
    | WorkflowRule::GateHasRequiredName => match workflow.gate {
      | Some(gate) => !gate.has_required_name,
      | None => false,
    },
    | WorkflowRule::GateNeedsTheOtherJobs => match workflow.gate {
      | Some(gate) => !(gate.needs_changes && gate.needs_verify),
      | None => false,
    },
    | WorkflowRule::GateRunsAlways => match workflow.gate {
      | Some(gate) => !gate.runs_always,
      | None => false,
    },
    | WorkflowRule::ChangesSelectsTargets => match workflow.changes {
      | Some(changes) => !changes.selects_targets,
      | None => false,
    },
    | WorkflowRule::ChangesChecksIsolation => match workflow.changes {
      | Some(changes) => !changes.checks_isolation,
      | None => false,
    },
    | WorkflowRule::VerifyRuns(command) => match workflow.verify {
      | Some(verify) => !verify_runs(verify, command),
      | None => false,
    },
  }
}

/// The libraries that `lakefile.lean` may declare itself.
const SHARED_LIBRARIES: [&str; 1] = ["CoreTime"];

/// The libraries that `lakefile.lean` declares although a target file has to (#2426).
pub fn misplaced_libraries(lakefile: &str) -> BTreeSet<&str> {
  names_at_line_starts(lakefile, library_name).into_iter().filter(|name| !SHARED_LIBRARIES.contains(name)).collect()
}

/// The modules that a Lean source imports. A `public import` is not read.
pub fn imported_modules(source: &str) -> Vec<&str> {
  names_at_line_starts(source, imported_module)
}

/// Collects what `read` finds at the start of a line. `read` returns a name and the text after it,
/// where the search goes on.
fn names_at_line_starts<'a>(text: &'a str, read: impl Fn(&'a str) -> Option<(&'a str, &'a str)>) -> Vec<&'a str> {
  let mut found = Vec::new();
  let mut rest = Some(text);
  while let Some(start) = rest {
    let after = match read(start) {
      | Some((name, after)) => {
        found.push(name);
        after
      },
      | None => start,
    };
    rest = after.split_once('\n').map(|(_, next)| next);
  }
  found
}

fn after_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
  let rest = text.strip_prefix(word)?;
  let next = rest.trim_start();
  (next.len() < rest.len()).then_some(next)
}

fn identifier(text: &str, also: impl Fn(char) -> bool) -> Option<(&str, &str)> {
  text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_').then(|| {
    let end = text.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || also(c)));
    text.split_at(end.unwrap_or(text.len()))
  })
}

fn library_name(text: &str) -> Option<(&str, &str)> {
  let declaration = after_word(text, "@[default_target]").unwrap_or(text);
  let name = after_word(declaration, "lean_lib")?;
  match name.strip_prefix('«') {
    | Some(quoted) => quoted.split_once('»').filter(|(name, _)| !name.is_empty()),
    | None => identifier(name, |_| false),
  }
}

fn imported_module(text: &str) -> Option<(&str, &str)> {
  identifier(after_word(text.trim_start(), "import")?, |c| c == '.')
}

/// The parts of a path without `.`, `..` and empty ones. An absolute path starts with an empty part,
/// and a relative one that leads out of its start keeps the `..` there.
pub(crate) fn path_parts(path: &str) -> Vec<&str> {
  let mut parts = Vec::new();
  if path.starts_with('/') {
    parts.push("");
  }
  for part in path.split('/') {
    match (part, parts.last()) {
      | ("" | ".", _) | ("..", Some(&"")) => {},
      | ("..", Some(last)) if *last != ".." => {
        parts.pop();
      },
      | _ => parts.push(part),
    }
  }
  parts
}

/// The directory that holds the modules of a target, from the root of the repository. `.`, `..` and
/// empty parts of `src_dir` are resolved.
pub fn source_dir(src_dir: &str) -> String {
  let path = format!("tools/lean/{src_dir}");
  let parts = path_parts(&path);
  if parts.is_empty() {
    String::from(".")
  } else {
    parts.join("/")
  }
}

/// The names of a module and of the modules above it, the shortest first.
pub fn module_prefixes(module: &str) -> impl Iterator<Item = &str> + '_ {
  module.match_indices('.').map(|(end, _)| &module[..end]).chain([module])
}
