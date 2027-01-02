// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-targets`: the files in `tools/lean/targets/` agree with the tree, `lakefile.lean`,
//! the imports of the Lean sources and `lean-verify.yml` (#2142, #2426, #2164).
//! The decisions are `check_domain::lean_targets`.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
  process::ExitCode,
};

use check_domain::{
  lean_layout::passes,
  lean_targets::{
    import_verdict, imported_modules, is_extract_fault, is_path_fault, is_workflow_fault, may_depend_on,
    misplaced_libraries, module_prefixes, registration_verdict, source_dir, ChangesJob, Extract, ExtractPart, GateJob,
    ImportVerdict, Job, ListKey, ListState, PathRole, PathState, PullRequest, Registration, RegistrationVerdict,
    StartVariable, StartVariables, VerifyCommand, VerifyJob, Workflow, WorkflowRule,
  },
};
use serde_json::{Map, Value};

use crate::{
  domain_primitives::lean_targets::{glob_matches, own_lean_patterns},
  lean_omega::{discover_lean_files, read_text, relative_name},
};

#[cfg(test)]
#[path = "lean_targets_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask lean-targets [--root DIR]";
pub(crate) const TARGETS_DIR: &str = "tools/lean/targets";
const LEAN_DIR: &str = "tools/lean";
const LAKEFILE: &str = "tools/lean/lakefile.lean";
const RETIRED_MANIFEST: &str = "tools/lean/targets.json";
const WORKFLOW: &str = ".github/workflows/lean-verify.yml";
/// `SHARED_LEAN_PATHS` of `scripts/lean_verify_ci.py`.
const SHARED_FILES: [&str; 3] = [LAKEFILE, "tools/lean/lean-toolchain", "tools/lean/lake-manifest.json"];
/// `TARGET_KEYS` of `scripts/lean_verify_ci.py`.
const TARGET_KEYS: [&str; 9] =
  ["rust_paths", "lean_paths", "axioms_file", "depends_on", "extract", "src_dir", "roots", "default_target", "group"];
const EXTRACT_KEYS: [&str; 7] =
  ["crate_dir", "start_from", "rustc_cap_lints", "cargo_args", "llbc_name", "aeneas_flags", "generated_files"];

#[derive(Debug)]
pub(crate) struct Target {
  pub(crate) name:       String,
  pub(crate) rust_paths: Vec<String>,
  lean_paths:            Vec<String>,
  no_lean_paths:         bool,
  depends_on:            Vec<String>,
  roots:                 Vec<String>,
  source_dir:            String,
  axioms_file:           Option<Value>,
  pub(crate) extract:    Option<Value>,
}

/// The file that declares a target.
pub(crate) fn target_file(name: &str) -> String {
  format!("{TARGETS_DIR}/{name}.json")
}

fn read_list(file: &Map<String, Value>, key: &str) -> (ListState, Vec<String>) {
  let Some(value) = file.get(key) else { return (ListState::Absent, Vec::new()) };
  let name = |item: &Value| item.as_str().filter(|name| !name.is_empty()).map(str::to_owned);
  match value.as_array().and_then(|items| items.iter().map(name).collect::<Option<Vec<_>>>()) {
    | None => (ListState::Malformed, Vec::new()),
    | Some(names) if names.is_empty() => (ListState::Empty, names),
    | Some(names) => (ListState::Filled, names),
  }
}

fn list_name(key: ListKey) -> &'static str {
  match key {
    | ListKey::RustPaths => "rust_paths",
    | ListKey::LeanPaths => "lean_paths",
    | ListKey::DependsOn => "depends_on",
    | ListKey::Roots => "roots",
  }
}

/// Reads one target file. `path` is its place for the messages.
fn parse_target(path: &str, name: &str, text: &str) -> Result<Target, String> {
  let document: Value = serde_json::from_str(text).map_err(|err| format!("failed to read {path}: {err}"))?;
  let Value::Object(file) = document else { return Err(format!("{path}: root must be a JSON object")) };
  let unknown: BTreeSet<&str> = file.keys().map(String::as_str).filter(|key| !TARGET_KEYS.contains(key)).collect();
  let (rust_state, rust_paths) = read_list(&file, "rust_paths");
  let (lean_state, lean_paths) = read_list(&file, "lean_paths");
  let (depends_state, depends_on) = read_list(&file, "depends_on");
  let (roots_state, mut roots) = read_list(&file, "roots");
  let verdict = registration_verdict(Registration {
    unknown_keys:     !unknown.is_empty(),
    rust_paths:       rust_state,
    lean_paths:       lean_state,
    depends_on:       depends_state,
    roots:            roots_state,
    scalars_readable: file.get("src_dir").is_none_or(Value::is_string)
      && file.get("default_target").is_none_or(Value::is_boolean),
  });
  match verdict {
    | RegistrationVerdict::Complete | RegistrationVerdict::NoLeanPaths => {},
    | RegistrationVerdict::UnknownKeys => {
      let unknown: Vec<String> = unknown.into_iter().map(quoted).collect();
      return Err(format!("{path}: unknown keys [{}]; the target name is the file name", unknown.join(", ")));
    },
    | RegistrationVerdict::MalformedList(key) => {
      return Err(format!("{path}: {} must be a list of non-empty strings", list_name(key)));
    },
    | RegistrationVerdict::MalformedScalar => {
      return Err(format!("{path}: src_dir must be a string and default_target a boolean"));
    },
  }
  if roots.is_empty() {
    roots.push(name.to_owned());
  }
  Ok(Target {
    name: name.to_owned(),
    rust_paths,
    lean_paths,
    no_lean_paths: verdict == RegistrationVerdict::NoLeanPaths,
    depends_on,
    roots,
    source_dir: source_dir(file.get("src_dir").and_then(Value::as_str).unwrap_or_default()),
    axioms_file: file.get("axioms_file").cloned(),
    extract: file.get("extract").cloned(),
  })
}

pub(crate) fn load_targets(root: &Path) -> Result<Vec<Target>, String> {
  let directory = root.join(TARGETS_DIR);
  if !directory.is_dir() {
    return Err(format!("missing {}", directory.display()));
  }
  let failed = |err: io::Error| format!("failed to read {}: {err}", directory.display());
  let mut files: Vec<PathBuf> = Vec::new();
  for entry in fs::read_dir(&directory).map_err(failed)? {
    files.push(entry.map_err(failed)?.path());
  }
  files.retain(|file| file.extension().is_some_and(|extension| extension == "json"));
  files.sort();
  let mut targets = Vec::new();
  for file in &files {
    let name = file.file_stem().unwrap_or_default().to_string_lossy();
    targets.push(parse_target(&file.display().to_string(), &name, &read_text(file)?)?);
  }
  if targets.is_empty() {
    return Err(format!("{}: no target files", directory.display()));
  }
  check_dependencies(&targets)?;
  Ok(targets)
}

fn check_dependencies(targets: &[Target]) -> Result<(), String> {
  for (index, target) in targets.iter().enumerate() {
    for name in &target.depends_on {
      if !may_depend_on(index, targets.iter().position(|other| other.name == *name)) {
        return Err(format!("{}: invalid depends_on {}", target_file(&target.name), quoted(name)));
      }
    }
  }
  Ok(())
}

pub(crate) fn quoted(text: &str) -> String {
  format!("'{text}'")
}

fn quoted_value(value: Option<&Value>) -> String {
  match value {
    | None | Some(Value::Null) => "None".to_owned(),
    | Some(Value::String(text)) => quoted(text),
    | Some(other) => other.to_string(),
  }
}

fn found(exists: bool) -> PathState {
  if exists {
    PathState::Present
  } else {
    PathState::Missing
  }
}

fn value_state(value: Option<&Value>, exists: impl FnOnce(&str) -> bool) -> PathState {
  match value {
    | None | Some(Value::Null) => PathState::Unset,
    | Some(Value::String(path)) => found(exists(path)),
    | Some(_) => PathState::NotText,
  }
}

fn target_faults(root: &Path, target: &Target) -> Vec<String> {
  let mut faults = Vec::new();
  for module in &target.roots {
    let file = format!("{}/{}.lean", target.source_dir, module.replace('.', "/"));
    if is_path_fault(PathRole::RootModule, found(root.join(&file).is_file())) {
      faults.push(format!("missing root module {}", quoted(&file)));
    }
  }
  if target.no_lean_paths {
    faults.push("has empty lean_paths".to_owned());
  }
  for (role, key, patterns) in [
    (PathRole::RustPath, ListKey::RustPaths, &target.rust_paths),
    (PathRole::LeanPath, ListKey::LeanPaths, &target.lean_paths),
  ] {
    for pattern in patterns {
      let state = if pattern.contains('*') { PathState::Pattern } else { found(root.join(pattern).exists()) };
      if is_path_fault(role, state) {
        faults.push(format!("missing {} path {}", list_name(key), quoted(pattern)));
      }
    }
  }
  let axioms_file = target.axioms_file.as_ref();
  if is_path_fault(PathRole::AxiomsFile, value_state(axioms_file, |file| root.join(LEAN_DIR).join(file).is_file())) {
    faults.push(format!("missing axioms_file {}", quoted_value(axioms_file)));
  }
  faults.extend(extract_faults(root, target.extract.as_ref().unwrap_or(&Value::Null)));
  faults.into_iter().map(|fault| format!("{}: {fault}", target_file(&target.name))).collect()
}

fn extract_faults(root: &Path, value: &Value) -> Vec<String> {
  let extract = match value {
    | Value::Null => Extract::Unset,
    | Value::Object(_) => Extract::Object,
    | _ => Extract::NotAnObject,
  };
  let mut faults = Vec::new();
  if is_extract_fault(extract, ExtractPart::Entry) {
    faults.push("extract must be an object or null".to_owned());
  }
  for key in EXTRACT_KEYS {
    if is_extract_fault(extract, ExtractPart::RequiredKey { present: value.get(key).is_some() }) {
      faults.push(format!("extract missing key {}", quoted(key)));
    }
  }
  let crate_dir = value.get("crate_dir");
  if is_path_fault(PathRole::CrateDir, value_state(crate_dir, |dir| root.join(dir).is_dir())) {
    faults.push(format!("missing crate_dir {}", quoted_value(crate_dir)));
  }
  let files = value.get("generated_files").and_then(Value::as_array).map_or(&[][..], Vec::as_slice);
  if is_extract_fault(extract, ExtractPart::GeneratedFiles { files: files.len() }) {
    faults.push("extract.generated_files must be a non-empty list".to_owned());
  }
  for file in files {
    let committed = file.get("committed");
    if is_path_fault(PathRole::CommittedFile, value_state(committed, |path| root.join(path).is_file())) {
      faults.push(format!("missing committed file {}", quoted_value(committed)));
    }
  }
  faults
}

fn shared_file_faults(root: &Path) -> impl Iterator<Item = String> + '_ {
  SHARED_FILES
    .into_iter()
    .filter(|file| is_path_fault(PathRole::SharedFile, found(root.join(file).exists())))
    .map(|file| format!("lean_verify_ci.SHARED_LEAN_PATHS: missing {}", quoted(file)))
}

/// `lakefile.lean` declares the library of each target from `tools/lean/targets/`, so it names
/// none.
fn lakefile_faults(root: &Path) -> Vec<String> {
  let mut faults = Vec::new();
  if is_path_fault(PathRole::RetiredManifest, found(root.join(RETIRED_MANIFEST).exists())) {
    faults.push(format!("{RETIRED_MANIFEST} is retired: move each target to {TARGETS_DIR}/<Name>.json (#2426)"));
  }
  let lakefile = root.join(LAKEFILE);
  if is_path_fault(PathRole::Lakefile, found(lakefile.is_file())) {
    faults.push(format!("missing {LAKEFILE}"));
    return faults;
  }
  match read_text(&lakefile) {
    | Ok(text) => faults.extend(misplaced_libraries(&text).into_iter().map(|name| {
      format!(
        "lakefile.lean declares lean_lib {}; declare a target in {} instead (#2426)",
        quoted(name),
        target_file(name)
      )
    })),
    | Err(err) => faults.push(err),
  }
  faults
}

/// The targets that the own files of `target` import without an entry in `depends_on`.
fn undeclared_imports<'a>(
  targets: &'a [Target],
  index: usize,
  roots: &BTreeMap<&str, usize>,
  sources: &[(String, String)],
) -> BTreeSet<&'a str> {
  let target = &targets[index];
  let declared: Vec<usize> =
    (0..targets.len()).filter(|other| target.depends_on.contains(&targets[*other].name)).collect();
  let modules = [&target.name].into_iter().chain(&target.roots).map(String::as_str);
  let patterns: Vec<&str> = own_lean_patterns(&target.source_dir, modules, &target.lean_paths).collect();
  sources
    .iter()
    .filter(|(file, _)| patterns.iter().any(|pattern| glob_matches(pattern, file)))
    .flat_map(|(_, text)| imported_modules(text))
    .filter_map(|module| {
      let owners: Vec<Option<usize>> = module_prefixes(module).map(|prefix| roots.get(prefix).copied()).collect();
      match import_verdict(index, &owners, &declared) {
        | ImportVerdict::Undeclared(owner) => Some(targets[owner].name.as_str()),
        | ImportVerdict::Foreign | ImportVerdict::Own | ImportVerdict::Declared => None,
      }
    })
    .collect()
}

fn import_faults(root: &Path, targets: &[Target]) -> Result<Vec<String>, String> {
  let sources = discover_lean_files(root, &[])?
    .iter()
    .map(|file| Ok((relative_name(root, file)?, read_text(file)?)))
    .collect::<Result<Vec<_>, String>>()?;
  let roots: BTreeMap<&str, usize> = targets
    .iter()
    .enumerate()
    .flat_map(|(index, target)| target.roots.iter().map(move |module| (module.as_str(), index)))
    .collect();
  let faults = targets.iter().enumerate().flat_map(|(index, target)| {
    undeclared_imports(targets, index, &roots, &sources)
      .into_iter()
      .map(|name| format!("{}: imports {} without declaring depends_on", target_file(&target.name), quoted(name)))
  });
  Ok(faults.collect())
}

fn start_variable_name(variable: StartVariable) -> &'static str {
  match variable {
    | StartVariable::ChildSelection => "CHILD_SELECTION_START",
    | StartVariable::Bits => "BITS_START",
    | StartVariable::Ledger => "LEDGER_START",
  }
}

fn job_name(job: Job) -> &'static str {
  match job {
    | Job::Changes => "changes",
    | Job::Verify => "verify",
    | Job::Gate => "gate",
  }
}

fn command_name(command: VerifyCommand) -> &'static str {
  match command {
    | VerifyCommand::Extract => "extract",
    | VerifyCommand::Diff => "diff",
    | VerifyCommand::SyncGenerated => "sync-generated",
    | VerifyCommand::VerifyProofs => "verify-proofs",
  }
}

/// Whether a step of the job has the command in its script.
fn runs(job: &Value, command: &str) -> bool {
  let steps = job["steps"].as_array().map_or(&[][..], Vec::as_slice);
  steps.iter().any(|step| step["run"].as_str().is_some_and(|script| script.contains(command)))
}

fn needs(job: &Value, name: &str) -> bool {
  match &job["needs"] {
    | Value::String(needed) => needed == name,
    | Value::Array(needed) => needed.iter().any(|needed| needed == name),
    | _ => false,
  }
}

fn read_workflow(workflow: &Value) -> Workflow {
  let job = |job: Job| workflow["jobs"].get(job_name(job));
  let has_variable = |variable: StartVariable| workflow["env"].get(start_variable_name(variable)).is_some();
  Workflow {
    pull_request:    match workflow["on"].get("pull_request") {
      | None => PullRequest::Absent,
      | Some(filter) if filter.get("paths").or_else(|| filter.get("paths-ignore")).is_some() => PullRequest::SomePaths,
      | Some(_) => PullRequest::EveryPath,
    },
    merge_group:     workflow["on"].get("merge_group").is_some(),
    start_variables: StartVariables {
      child_selection: has_variable(StartVariable::ChildSelection),
      bits:            has_variable(StartVariable::Bits),
      ledger:          has_variable(StartVariable::Ledger),
    },
    changes:         job(Job::Changes).map(|changes| ChangesJob {
      selects_targets:  runs(changes, "scripts/lean_verify_ci.py changes"),
      checks_isolation: runs(changes, "scripts/check_lean_axioms_isolation.py"),
    }),
    verify:          job(Job::Verify).map(|verify| {
      let runs = |command| runs(verify, &format!("scripts/lean_verify_ci.py {}", command_name(command)));
      VerifyJob {
        extract:        runs(VerifyCommand::Extract),
        diff:           runs(VerifyCommand::Diff),
        sync_generated: runs(VerifyCommand::SyncGenerated),
        verify_proofs:  runs(VerifyCommand::VerifyProofs),
      }
    }),
    gate:            job(Job::Gate).map(|gate| GateJob {
      has_required_name: gate["name"] == "Lean Verify Gate",
      needs_changes:     needs(gate, job_name(Job::Changes)),
      needs_verify:      needs(gate, job_name(Job::Verify)),
      runs_always:       gate["if"].as_str().is_some_and(|condition| condition.contains("always()")),
    }),
  }
}

fn describe(rule: WorkflowRule, workflow: &Value) -> String {
  match rule {
    | WorkflowRule::RunsOnPullRequest => "missing pull_request trigger".to_owned(),
    | WorkflowRule::RunsOnEveryPath => {
      "on.pull_request must not use paths/paths-ignore (causes required check hang)".to_owned()
    },
    | WorkflowRule::RunsOnMergeGroup => "missing merge_group trigger".to_owned(),
    | WorkflowRule::HasNoStartVariable(variable) => {
      format!("hardcoded env {} must live in {TARGETS_DIR}/ only", quoted(start_variable_name(variable)))
    },
    | WorkflowRule::HasJob(job) => format!("missing job {}", quoted(job_name(job))),
    | WorkflowRule::GateHasRequiredName => {
      let name = quoted_value(workflow["jobs"]["gate"].get("name"));
      format!("jobs.gate.name must be 'Lean Verify Gate', got {name}")
    },
    | WorkflowRule::GateNeedsTheOtherJobs => "jobs.gate.needs must include 'changes' and 'verify'".to_owned(),
    | WorkflowRule::GateRunsAlways => "jobs.gate.if must include always()".to_owned(),
    | WorkflowRule::ChangesSelectsTargets => "jobs.changes must invoke scripts/lean_verify_ci.py changes".to_owned(),
    | WorkflowRule::ChangesChecksIsolation => {
      "jobs.changes must invoke scripts/check_lean_axioms_isolation.py".to_owned()
    },
    | WorkflowRule::VerifyRuns(command) => {
      format!("jobs.verify must invoke scripts/lean_verify_ci.py {}", command_name(command))
    },
  }
}

fn workflow_faults(root: &Path) -> Vec<String> {
  let path = root.join(WORKFLOW);
  if is_path_fault(PathRole::Workflow, found(path.is_file())) {
    return vec![format!("missing {WORKFLOW}")];
  }
  let parsed = read_text(&path)
    .and_then(|text| pr_signal_yaml::parse::<Value>(text.as_bytes()).map_err(|err| format!("{WORKFLOW}: {err}")));
  let workflow = match parsed {
    | Ok(workflow) => workflow,
    | Err(err) => return vec![err],
  };
  let facts = read_workflow(&workflow);
  let broken = WorkflowRule::ALL.into_iter().filter(|rule| is_workflow_fault(facts, *rule));
  broken.map(|rule| format!("lean-verify.yml: {}", describe(rule, &workflow))).collect()
}

#[derive(Debug)]
struct Report {
  targets: usize,
  faults:  Vec<String>,
}

fn inspect(root: &Path) -> Report {
  let mut lakefile = lakefile_faults(root);
  let targets = match load_targets(root) {
    | Ok(targets) => targets,
    | Err(err) => {
      lakefile.push(err);
      return Report { targets: 0, faults: lakefile };
    },
  };
  let mut faults: Vec<String> = shared_file_faults(root).collect();
  faults.extend(targets.iter().flat_map(|target| target_faults(root, target)));
  faults.append(&mut lakefile);
  faults.extend(import_faults(root, &targets).unwrap_or_else(|err| vec![err]));
  faults.extend(workflow_faults(root));
  Report { targets: targets.len(), faults }
}

/// Checks the targets below `root` and prints the report. Returns whether there is no fault.
pub(crate) fn check(root: &Path) -> bool {
  let root = fs::canonicalize(root).unwrap_or_else(|_| root.to_owned());
  let Report { targets, faults } = inspect(&root);
  for fault in &faults {
    eprintln!("{fault}");
  }
  println!("lean targets check: {} violations", faults.len());
  passes(targets as u32, faults.len() as u32)
}

/// Exits 0 without a fault, 1 with one, and 2 when the arguments are wrong.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  let root = match args {
    | [] => ".",
    | [flag, root] if flag == "--root" => root,
    | _ => {
      eprintln!("{USAGE}");
      return ExitCode::from(2);
    },
  };
  if check(Path::new(root)) {
    ExitCode::SUCCESS
  } else {
    ExitCode::FAILURE
  }
}
