// SPDX-License-Identifier: Apache-2.0
//! What `drop-isolated-field` finds in the fixtures, in the guarded types and outside its scope (#4009).
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const FORBIDDEN: &str = include_str!("ui/synthetic/drop-isolated-field/forbidden.rs");
const ALLOWED: &str = include_str!("ui/synthetic/drop-isolated-field/allowed.rs");
const COLD_STATE: &str = "crates/actor-typed/kernel/src/internal/adapter/actor/adapter_cold_state.rs";

/// The findings in a checkout that holds `files`, as `(line, message)`.
fn findings(files: &[(&str, &str)]) -> Vec<(usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("drop-isolated-field-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  for (path, source) in files {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, source).unwrap();
  }
  let options = Options { layout: Layout::Ng, rules: Some(vec!["drop-isolated-field".to_string()]) };
  let report = syn_check::run(&[root.join("crates")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty() && report.warnings.is_empty(), "{report:?}");
  report.violations.into_iter().map(|found| (found.position.line, found.message)).collect()
}

fn exposed(line: usize, field: &str, owner: &str) -> (usize, String) {
  (line, format!("field `{field}` of `{owner}` holds a collection of user values outside `DropOneByOne`"))
}

fn undecided(line: usize, field: &str, owner: &str) -> (usize, String) {
  (line, format!("field `{field}` of `{owner}` is neither isolated nor known to drop no code of the user"))
}

#[test]
fn each_marked_line_is_a_finding_and_no_other() {
  // `//~ a b` marks one finding each for `a` and `b`.
  let marked: Vec<(usize, &str)> = (1..)
    .zip(FORBIDDEN.lines())
    .filter_map(|(line, text)| Some((line, text.split_once("//~ ")?.1)))
    .flat_map(|(line, names)| names.split(' ').map(move |name| (line, name)))
    .collect();
  let found = findings(&[("crates/demo/kernel/src/fixture.rs", FORBIDDEN)]);
  let named: Vec<(usize, &str)> =
    found.iter().map(|(line, message)| (*line, message.split('`').nth(1).unwrap())).collect();
  assert_eq!(named, marked);
  assert_eq!(found[0], exposed(4, "shared", "Queue"));
  assert!(found.contains(&exposed(19, "pending", "Held::Futures")), "{found:?}");
  assert!(found.iter().any(|(_, message)| message.starts_with("type alias `Handlers` names a collection")));
}

#[test]
fn isolated_and_harmless_fields_are_no_finding() {
  assert_eq!(findings(&[("crates/demo/kernel/src/fixture.rs", ALLOWED)]), []);
}

#[test]
fn only_production_code_that_can_use_the_guards_is_in_scope() {
  for role in ["kernel", "bundle", "adaptor-std"] {
    assert!(!findings(&[(&format!("crates/remote/{role}/src/a/b.rs"), FORBIDDEN)]).is_empty(), "{role}");
  }
  for path in [
    "crates/demo/domain/src/a.rs",
    "crates/demo/port/src/a.rs",
    "crates/demo/kernel/src/a_test.rs",
    "crates/demo/kernel/src/tests/a.rs",
    "crates/demo/kernel/tests/a.rs",
    "crates/demo/kernel/benches/a.rs",
  ] {
    assert_eq!(findings(&[(path, FORBIDDEN)]), [], "{path}");
  }
}

#[test]
fn a_new_field_of_a_guarded_type_needs_a_decision() {
  let converted = "pub(crate) struct ActorAdapterColdState<T: 'static> {\n  message_adapters: DropOneByOne<Vec<RegisteredMessageAdapter>>,\n  message_adapter_extractors: Vec<MessageAdapterExtractor>,\n  on_failure: DropOneByOne<Option<Behavior<T>>>,\n  name: &'static str,\n  depth: usize,\n}\n";
  assert_eq!(findings(&[(COLD_STATE, converted)]), []);
  // `Option<Behavior<T>>` is no collection, and `Entry` is a name that the rule does not know.
  let grown = converted.replace("}\n", "  next: Option<Behavior<T>>,\n  entries: Vec<Entry>,\n}\n");
  let owner = "ActorAdapterColdState";
  assert_eq!(findings(&[(COLD_STATE, &grown)]), [undecided(7, "next", owner), undecided(8, "entries", owner)]);
  // A guard around the collection does not isolate a collection inside it.
  let nested = converted.replace("}\n", "  nested: UserValue<Vec<T>>,\n}\n");
  assert_eq!(findings(&[(COLD_STATE, &nested)]), [exposed(7, "nested", owner)]);
  let elsewhere = "crates/actor-typed/kernel/src/internal/adapter/actor/other.rs";
  assert_eq!(findings(&[(elsewhere, &grown)]), []);
}

/// Two values side by side, which one drop ended: the shapes before #3934 and #4028, and their fixes.
#[test]
fn the_side_by_side_values_of_past_bugs_are_rejected() {
  let behavior = "crates/actor-typed/kernel/src/internal/behavior/receive_behavior.rs";
  let before = "struct ReceiveBehavior<T: 'static, F, G> {\n  on_message: F,\n  on_signal: Option<G>,\n  _message: PhantomData<fn(T)>,\n}\n";
  let owner = "ReceiveBehavior";
  assert_eq!(findings(&[(behavior, before)]), [undecided(2, "on_message", owner), undecided(3, "on_signal", owner)]);
  let fixed = before.replace(": F,", ": UserValue<F>,").replace("Option<G>", "UserValue<Option<G>>");
  assert_eq!(findings(&[(behavior, &fixed)]), []);

  let setup = "crates/actor/kernel/src/kernel/actor/setup/bootstrap_setup.rs";
  let before = "pub struct BootstrapSetup {\n  default_execution_context: Option<Arc<dyn TaskExecutor>>,\n  protocol: Option<ActorProtocol>,\n  actor_ref_provider_factory: Option<Arc<dyn ActorRefProviderFactory>>,\n}\n";
  let owner = "BootstrapSetup";
  assert_eq!(
    findings(&[(setup, before)]),
    [undecided(2, "default_execution_context", owner), undecided(4, "actor_ref_provider_factory", owner)]
  );
  let fixed = before.replace("Option<Arc<dyn", "DropOneByOne<Option<Arc<dyn").replace(">>,", ">>>,");
  assert_eq!(findings(&[(setup, &fixed)]), []);
}

#[test]
fn a_guarded_type_that_is_gone_is_a_finding() {
  let renamed = "struct ColdState {}\n";
  assert_eq!(
    findings(&[(COLD_STATE, renamed)]),
    [(1, "`ActorAdapterColdState` is gone, so nothing guards it".to_string())]
  );
  let setup = "crates/actor/kernel/src/kernel/actor/setup/bootstrap_setup.rs";
  let moved = (1, format!("`{setup}` is gone, so nothing guards `BootstrapSetup`"));
  assert_eq!(findings(&[("crates/actor/kernel/src/lib.rs", "")]), [moved]);
  assert_eq!(findings(&[("crates/actor/kernel/src/lib.rs", ""), (setup, "struct BootstrapSetup;\n")]), []);
}
