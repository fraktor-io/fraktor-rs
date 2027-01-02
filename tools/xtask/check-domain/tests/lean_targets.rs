// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeSet;

use check_domain::lean_targets::{
  import_verdict, imported_modules, is_extract_fault, is_path_fault, is_workflow_fault, may_depend_on,
  misplaced_libraries, module_prefixes, registration_verdict, source_dir, ChangesJob, Extract, ExtractPart, GateJob,
  ImportVerdict, Job, ListKey, ListState, PathRole, PathState, PullRequest, Registration, RegistrationVerdict,
  StartVariable, StartVariables, VerifyCommand, VerifyJob, Workflow, WorkflowRule,
};

const SOUND_FILE: Registration = Registration {
  unknown_keys:     false,
  rust_paths:       ListState::Filled,
  lean_paths:       ListState::Filled,
  depends_on:       ListState::Absent,
  roots:            ListState::Absent,
  scalars_readable: true,
};

const SOUND_WORKFLOW: Workflow = Workflow {
  pull_request:    PullRequest::EveryPath,
  merge_group:     true,
  start_variables: StartVariables { child_selection: false, bits: false, ledger: false },
  changes:         Some(ChangesJob { selects_targets: true, checks_isolation: true }),
  verify:          Some(VerifyJob {
    extract:        true,
    diff:           true,
    sync_generated: true,
    verify_proofs:  true,
  }),
  gate:            Some(GateJob {
    has_required_name: true,
    needs_changes:     true,
    needs_verify:      true,
    runs_always:       true,
  }),
};

fn broken_rules(workflow: Workflow) -> Vec<WorkflowRule> {
  WorkflowRule::ALL.into_iter().filter(|rule| is_workflow_fault(workflow, *rule)).collect()
}

#[test]
fn only_dependencies_and_roots_have_a_default() {
  use ListState::{Absent, Empty, Filled, Malformed};
  let judge = |key, state| {
    let mut file = SOUND_FILE;
    *match key {
      | ListKey::RustPaths => &mut file.rust_paths,
      | ListKey::LeanPaths => &mut file.lean_paths,
      | ListKey::DependsOn => &mut file.depends_on,
      | ListKey::Roots => &mut file.roots,
    } = state;
    registration_verdict(file)
  };
  for key in [ListKey::RustPaths, ListKey::LeanPaths, ListKey::DependsOn, ListKey::Roots] {
    assert_eq!(judge(key, Filled), RegistrationVerdict::Complete, "{key:?}");
    assert_eq!(judge(key, Malformed), RegistrationVerdict::MalformedList(key));
  }
  assert_eq!(judge(ListKey::RustPaths, Absent), RegistrationVerdict::MalformedList(ListKey::RustPaths));
  assert_eq!(judge(ListKey::LeanPaths, Absent), RegistrationVerdict::MalformedList(ListKey::LeanPaths));
  assert_eq!(judge(ListKey::DependsOn, Absent), RegistrationVerdict::Complete);
  assert_eq!(judge(ListKey::Roots, Absent), RegistrationVerdict::Complete);
  assert_eq!(judge(ListKey::RustPaths, Empty), RegistrationVerdict::Complete);
  assert_eq!(judge(ListKey::LeanPaths, Empty), RegistrationVerdict::NoLeanPaths);
  assert_eq!(judge(ListKey::DependsOn, Empty), RegistrationVerdict::Complete);
  assert_eq!(judge(ListKey::Roots, Empty), RegistrationVerdict::MalformedList(ListKey::Roots));
}

#[test]
fn a_target_file_is_judged_by_its_first_fault() {
  let everything_wrong = Registration {
    unknown_keys:     true,
    rust_paths:       ListState::Malformed,
    lean_paths:       ListState::Malformed,
    depends_on:       ListState::Malformed,
    roots:            ListState::Malformed,
    scalars_readable: false,
  };
  assert_eq!(registration_verdict(everything_wrong), RegistrationVerdict::UnknownKeys);
  let lists = Registration { unknown_keys: false, ..everything_wrong };
  assert_eq!(registration_verdict(lists), RegistrationVerdict::MalformedList(ListKey::RustPaths));
  let scalar = Registration { scalars_readable: false, lean_paths: ListState::Empty, ..SOUND_FILE };
  assert_eq!(registration_verdict(scalar), RegistrationVerdict::MalformedScalar);
}

#[test]
fn a_target_depends_on_another_registered_target() {
  assert!(may_depend_on(0, Some(1)));
  assert!(!may_depend_on(1, Some(1)), "itself");
  assert!(!may_depend_on(0, None), "unknown");
}

#[test]
fn a_path_has_to_exist_unless_its_role_excuses_it() {
  use PathState::{Missing, NotText, Pattern, Present, Unset};
  for (role, accepted) in [
    (PathRole::SharedFile, &[Present][..]),
    (PathRole::Workflow, &[Present]),
    (PathRole::Lakefile, &[Present]),
    (PathRole::RootModule, &[Present]),
    (PathRole::RustPath, &[Pattern, Present]),
    (PathRole::LeanPath, &[Pattern, Present]),
    (PathRole::AxiomsFile, &[Unset, Present]),
    (PathRole::CrateDir, &[Unset, NotText, Present]),
    (PathRole::CommittedFile, &[Present]),
    (PathRole::RetiredManifest, &[Unset, NotText, Pattern, Missing]),
  ] {
    for state in [Unset, NotText, Pattern, Missing, Present] {
      assert_eq!(is_path_fault(role, state), !accepted.contains(&state), "{role:?} {state:?}");
    }
  }
}

#[test]
fn an_extract_entry_is_judged_by_its_parts_only_when_it_is_an_object() {
  let parts = [
    ExtractPart::Entry,
    ExtractPart::RequiredKey { present: false },
    ExtractPart::RequiredKey { present: true },
    ExtractPart::GeneratedFiles { files: 0 },
    ExtractPart::GeneratedFiles { files: 1 },
  ];
  let faults = |extract| parts.map(|part| is_extract_fault(extract, part));
  assert_eq!(faults(Extract::Unset), [false; 5]);
  assert_eq!(faults(Extract::NotAnObject), [true, false, false, false, false]);
  assert_eq!(faults(Extract::Object), [false, true, false, true, false]);
}

#[test]
fn an_import_belongs_to_the_target_with_the_longest_root() {
  // `Foo` is a root of target 0 and `Foo.Bar` one of target 1.
  let foo_bar_baz = [Some(0), Some(1), None];
  let foo_qux = [Some(0), None];
  assert_eq!(import_verdict(2, &foo_bar_baz, &[]), ImportVerdict::Undeclared(1));
  assert_eq!(import_verdict(2, &foo_bar_baz, &[0]), ImportVerdict::Undeclared(1));
  assert_eq!(import_verdict(2, &foo_bar_baz, &[0, 1]), ImportVerdict::Declared);
  assert_eq!(import_verdict(1, &foo_bar_baz, &[]), ImportVerdict::Own);
  assert_eq!(import_verdict(0, &foo_bar_baz, &[]), ImportVerdict::Undeclared(1));
  assert_eq!(import_verdict(2, &foo_qux, &[]), ImportVerdict::Undeclared(0));
  assert_eq!(import_verdict(2, &[None, None], &[]), ImportVerdict::Foreign);
  assert_eq!(import_verdict(2, &[], &[]), ImportVerdict::Foreign);
}

#[test]
fn a_sound_workflow_breaks_no_rule() {
  assert_eq!(broken_rules(SOUND_WORKFLOW), []);
}

#[test]
fn each_gap_in_the_workflow_breaks_its_own_rule() {
  let changes = SOUND_WORKFLOW.changes.unwrap();
  let verify = SOUND_WORKFLOW.verify.unwrap();
  let gate = SOUND_WORKFLOW.gate.unwrap();
  let variables = SOUND_WORKFLOW.start_variables;
  let with_changes = |changes| Workflow { changes: Some(changes), ..SOUND_WORKFLOW };
  let with_verify = |verify| Workflow { verify: Some(verify), ..SOUND_WORKFLOW };
  let with_gate = |gate| Workflow { gate: Some(gate), ..SOUND_WORKFLOW };
  let with_variables = |start_variables| Workflow { start_variables, ..SOUND_WORKFLOW };
  for (workflow, rule) in [
    (Workflow { pull_request: PullRequest::Absent, ..SOUND_WORKFLOW }, WorkflowRule::RunsOnPullRequest),
    (Workflow { pull_request: PullRequest::SomePaths, ..SOUND_WORKFLOW }, WorkflowRule::RunsOnEveryPath),
    (Workflow { merge_group: false, ..SOUND_WORKFLOW }, WorkflowRule::RunsOnMergeGroup),
    (
      with_variables(StartVariables { child_selection: true, ..variables }),
      WorkflowRule::HasNoStartVariable(StartVariable::ChildSelection),
    ),
    (with_variables(StartVariables { bits: true, ..variables }), WorkflowRule::HasNoStartVariable(StartVariable::Bits)),
    (
      with_variables(StartVariables { ledger: true, ..variables }),
      WorkflowRule::HasNoStartVariable(StartVariable::Ledger),
    ),
    (Workflow { changes: None, ..SOUND_WORKFLOW }, WorkflowRule::HasJob(Job::Changes)),
    (Workflow { verify: None, ..SOUND_WORKFLOW }, WorkflowRule::HasJob(Job::Verify)),
    (Workflow { gate: None, ..SOUND_WORKFLOW }, WorkflowRule::HasJob(Job::Gate)),
    (with_gate(GateJob { has_required_name: false, ..gate }), WorkflowRule::GateHasRequiredName),
    (with_gate(GateJob { needs_changes: false, ..gate }), WorkflowRule::GateNeedsTheOtherJobs),
    (with_gate(GateJob { needs_verify: false, ..gate }), WorkflowRule::GateNeedsTheOtherJobs),
    (with_gate(GateJob { runs_always: false, ..gate }), WorkflowRule::GateRunsAlways),
    (with_changes(ChangesJob { selects_targets: false, ..changes }), WorkflowRule::ChangesSelectsTargets),
    (with_changes(ChangesJob { checks_isolation: false, ..changes }), WorkflowRule::ChangesChecksIsolation),
    (with_verify(VerifyJob { extract: false, ..verify }), WorkflowRule::VerifyRuns(VerifyCommand::Extract)),
    (with_verify(VerifyJob { diff: false, ..verify }), WorkflowRule::VerifyRuns(VerifyCommand::Diff)),
    (
      with_verify(VerifyJob { sync_generated: false, ..verify }),
      WorkflowRule::VerifyRuns(VerifyCommand::SyncGenerated),
    ),
    (with_verify(VerifyJob { verify_proofs: false, ..verify }), WorkflowRule::VerifyRuns(VerifyCommand::VerifyProofs)),
  ] {
    assert_eq!(broken_rules(workflow), [rule]);
  }
}

#[test]
fn a_library_in_the_lakefile_is_misplaced_unless_it_is_shared() {
  let lakefile = "\
import Lake
lean_lib «CoreTime» where
  srcDir := \"product\"
@[default_target] lean_lib «StaticLib» {}
@[default_target]
lean_lib Plain_1 where
lean_lib «With Space» {}
  lean_lib Indented
-- lean_lib Comment
lean_lib «» {}
lean_lib 9Digit
lean_library Other
lean_exe «cases» where
lean_lib «StaticLib»";
  assert_eq!(misplaced_libraries(lakefile), BTreeSet::from(["Plain_1", "StaticLib", "With Space"]));
  assert_eq!(misplaced_libraries("lean_lib «CoreTime» {}\n"), BTreeSet::new());
}

#[test]
fn imports_are_read_at_the_start_of_a_line() {
  let source = "\
-- SPDX-License-Identifier: Apache-2.0
import Alpha.Funs

  import\tBeta
import Gamma import Delta
-- import Comment
public import Modified
imported Other
import «Quoted»
import Last";
  assert_eq!(imported_modules(source), ["Alpha.Funs", "Beta", "Gamma", "Last"]);
  assert_eq!(imported_modules(""), [""; 0]);
}

#[test]
fn the_source_directory_is_normalized() {
  for (src_dir, directory) in [
    ("", "tools/lean"),
    (".", "tools/lean"),
    ("./", "tools/lean"),
    ("product", "tools/lean/product"),
    ("./tooling//syn-check/", "tools/lean/tooling/syn-check"),
    ("product/../tooling", "tools/lean/tooling"),
    ("../..", "."),
    ("../../../up", "../up"),
  ] {
    assert_eq!(source_dir(src_dir), directory, "{src_dir}");
  }
}

#[test]
fn a_module_has_a_prefix_for_each_part_of_its_name() {
  assert_eq!(module_prefixes("Foo.Bar.Baz").collect::<Vec<_>>(), ["Foo", "Foo.Bar", "Foo.Bar.Baz"]);
  assert_eq!(module_prefixes("Foo").collect::<Vec<_>>(), ["Foo"]);
}
