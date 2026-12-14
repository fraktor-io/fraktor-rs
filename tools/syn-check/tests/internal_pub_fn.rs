// SPDX-License-Identifier: Apache-2.0

//! Fail-first negative and positive controls for `internal-pub-fn` (#214).

use std::{
  fs,
  path::{Path, PathBuf},
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options, violation::Violation};

static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

struct TempTree {
  root: PathBuf,
}

impl TempTree {
  fn new(label: &str) -> Self {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("syn-check-internal-pub-fn-{label}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("create temp dir");
    Self { root }
  }

  fn write(&self, rel: &str, content: &str) -> PathBuf {
    let path = self.root.join(rel);
    if let Some(parent) = path.parent() {
      fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::write(&path, content).expect("write fixture file");
    path
  }

  fn path(&self) -> &Path {
    &self.root
  }
}

impl Drop for TempTree {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.root);
  }
}

fn run_rule(root: &Path) -> Vec<Violation> {
  let options = Options { layout: Layout::Ng, rules: Some(vec!["internal-pub-fn".to_string()]) };
  let report = syn_check::run(&[root.to_path_buf()], &options).expect("run syn-check");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report.violations
}

#[test]
fn rule_is_enabled_by_default() {
  assert!(syn_check::rule_ids().contains(&("internal-pub-fn", true)));
}

#[test]
fn flags_test_only_pub_fn_and_pub_async_fn_in_src_internal() {
  // Reproduces the PR #184 pattern: `pub fn` helper exposed in `src/internal/**`
  // with callers only in integration tests or testkit crates.
  let tree = TempTree::new("pr184");
  tree.write("Cargo.toml", "[workspace]\nmembers = [\"crates/demo-typed\", \"crates/demo-testkit-typed\"]\n");
  tree.write("crates/demo-typed/Cargo.toml", "[package]\nname = \"demo-typed\"\nversion = \"0.1.0\"\n");
  tree.write("crates/demo-typed/src/lib.rs", "pub mod internal;\n");
  tree.write("crates/demo-typed/src/internal.rs", "pub mod routing;\n");
  tree.write("crates/demo-typed/src/internal/routing.rs", "pub mod group_router_impl;\n");
  tree.write(
    "crates/demo-typed/src/internal/routing/group_router_impl.rs",
    r#"
pub struct GroupRouterImpl;

impl GroupRouterImpl {
  pub fn debug_routees(&self) -> usize {
    0
  }

  pub async fn wait_for_listing(&self) {}

  pub fn test_only_ctor() -> Self {
    Self
  }
}
"#,
  );
  // Callers in integration tests, unit test files, and testkit src must NOT count as production callers.
  tree.write(
    "crates/demo-typed/src/internal/routing/group_router_impl_test.rs",
    r#"
use super::GroupRouterImpl;

#[test]
fn unit_uses_helpers() {
  let r = GroupRouterImpl::test_only_ctor();
  let _ = r.debug_routees();
}
"#,
  );
  tree.write(
    "crates/demo-testkit-typed/Cargo.toml",
    "[package]\nname = \"demo-testkit-typed\"\nversion = \"0.1.0\"\n",
  );
  tree.write(
    "crates/demo-testkit-typed/src/lib.rs",
    r#"
pub fn inspect(r: &demo_typed::internal::routing::group_router_impl::GroupRouterImpl) -> usize {
  let _ = demo_typed::internal::routing::group_router_impl::GroupRouterImpl::test_only_ctor();
  r.debug_routees()
}
"#,
  );
  tree.write(
    "crates/demo-testkit-typed/tests/group_router_test.rs",
    r#"
#[test]
fn integration_uses_helpers() {
  let r = demo_typed::internal::routing::group_router_impl::GroupRouterImpl::test_only_ctor();
  let _ = r.debug_routees();
}
"#,
  );

  let violations = run_rule(&tree.path().join("crates/demo-typed"));
  let lines: Vec<usize> = violations.iter().map(|v| v.position.line).collect();
  assert_eq!(lines, vec![5, 9, 11], "violations: {violations:?}");
  assert!(violations[0].message.contains("GroupRouterImpl::debug_routees"), "{}", violations[0].message);
  assert!(violations[0].message.contains("pub(crate)"), "{}", violations[0].message);
  assert!(violations[0].message.contains("production boundary"), "{}", violations[0].message);
  assert!(violations[1].message.contains("GroupRouterImpl::wait_for_listing"), "{}", violations[1].message);
  assert!(violations[2].message.contains("GroupRouterImpl::test_only_ctor"), "{}", violations[2].message);
}

#[test]
fn flags_non_exported_internal_module_pub_fn_snapshot_pattern() {
  // Reproduces the stream TCP `pub fn snapshot` pattern in a non-re-exported module.
  let tree = TempTree::new("snapshot");
  tree.write("src/lib.rs", "mod tcp_state;\n");
  tree.write(
    "src/tcp_state.rs",
    r#"
pub struct TcpState;

impl TcpState {
  pub fn snapshot(&self) -> usize {
    0
  }
}

#[cfg(test)]
fn called_only_in_cfg_test(state: &TcpState) -> usize {
  state.snapshot()
}
"#,
  );

  let violations = run_rule(tree.path());
  assert_eq!(violations.len(), 1, "violations: {violations:?}");
  assert_eq!(violations[0].position.line, 5);
  assert!(violations[0].message.contains("TcpState::snapshot"), "{}", violations[0].message);
}

#[test]
fn flags_self_recursive_test_only_pub_fn() {
  let tree = TempTree::new("self-recursion");
  tree.write("src/lib.rs", "pub mod internal;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub fn helper(n: usize) -> usize {
  if n == 0 { 0 } else { helper(n - 1) }
}
"#,
  );

  let violations = run_rule(tree.path());
  assert_eq!(violations.len(), 1, "violations: {violations:?}");
  assert!(violations[0].message.contains("helper"), "{}", violations[0].message);
}

#[test]
fn passes_when_called_by_same_crate_production_code() {
  let tree = TempTree::new("same-crate-caller");
  tree.write("src/lib.rs", "pub mod internal;\npub mod facade;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct RouterLogic;

impl RouterLogic {
  pub fn new() -> Self {
    Self
  }

  pub fn select(&self) -> usize {
    1
  }
}

pub fn build_default() -> RouterLogic {
  RouterLogic::new()
}
"#,
  );
  tree.write(
    "src/facade.rs",
    r#"
use crate::internal::{RouterLogic, build_default};

pub fn run() -> usize {
  let logic = build_default();
  let _other = RouterLogic::new();
  logic.select()
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_called_by_cross_crate_production_code() {
  let tree = TempTree::new("cross-crate-caller");
  tree.write("Cargo.toml", "[workspace]\nmembers = [\"crates/core-crate\", \"crates/facade-crate\"]\n");
  tree.write("crates/core-crate/Cargo.toml", "[package]\nname = \"core-crate\"\nversion = \"0.1.0\"\n");
  tree.write("crates/core-crate/src/lib.rs", "pub mod internal;\n");
  tree.write(
    "crates/core-crate/src/internal.rs",
    r#"
pub struct Engine;

impl Engine {
  pub fn start() -> Self {
    Self
  }
}
"#,
  );
  tree.write("crates/facade-crate/Cargo.toml", "[package]\nname = \"facade-crate\"\nversion = \"0.1.0\"\n");
  tree.write(
    "crates/facade-crate/src/lib.rs",
    r#"
use core_crate::internal::Engine;

pub fn boot() {
  let _ = Engine::start();
}
"#,
  );

  let violations = run_rule(&tree.path().join("crates/core-crate"));
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_visibility_is_narrowed_or_publicly_reexported_or_trait_impl() {
  let tree = TempTree::new("allowed-shapes");
  tree.write("src/lib.rs", "pub mod internal;\nmod public_leaf;\npub use public_leaf::PublicApi;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct InternalOnly;

impl InternalOnly {
  pub(crate) fn crate_helper(&self) -> usize {
    0
  }

  fn private_helper(&self) -> usize {
    0
  }

  #[cfg(test)]
  pub fn cfg_test_only(&self) -> usize {
    0
  }
}

impl Default for InternalOnly {
  fn default() -> Self {
    Self
  }
}
"#,
  );
  tree.write(
    "src/public_leaf.rs",
    r#"
pub struct PublicApi;

impl PublicApi {
  pub fn public_method(&self) -> usize {
    42
  }
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_called_inside_production_macro() {
  let tree = TempTree::new("macro-caller");
  tree.write("src/lib.rs", "pub mod internal;\npub mod caller;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct Metrics;

impl Metrics {
  pub fn count(&self) -> usize {
    1
  }
}
"#,
  );
  tree.write(
    "src/caller.rs",
    r#"
use crate::internal::Metrics;

pub fn render(m: &Metrics) -> String {
  format!("count={}", m.count())
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_free_fn_called_via_renamed_use_import() {
  let tree = TempTree::new("renamed-free-fn");
  tree.write("src/lib.rs", "pub mod internal;\npub mod caller;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub fn helper(v: usize) -> usize {
  v + 1
}

pub fn callback(v: usize) -> usize {
  v * 2
}
"#,
  );
  tree.write(
    "src/caller.rs",
    r#"
use crate::internal::{callback as cb, helper as renamed};

pub fn run(items: &[usize]) -> Vec<usize> {
  let _ = renamed(1);
  items.iter().copied().map(cb).collect()
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_associated_fn_called_via_use_import() {
  let tree = TempTree::new("imported-assoc-fn");
  tree.write("src/lib.rs", "pub mod internal;\npub mod caller;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct Engine;

impl Engine {
  pub fn start() -> Self {
    Self
  }

  pub fn create() -> Self {
    Self
  }
}
"#,
  );
  tree.write(
    "src/caller.rs",
    r#"
use crate::internal::Engine::{create as make, start};

pub fn boot() {
  let _ = start();
  let _ = make();
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_associated_fn_called_via_cross_file_self() {
  let tree = TempTree::new("cross-file-self");
  tree.write("src/lib.rs", "pub mod internal;\npub mod engine_ext;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct Engine;

impl Engine {
  pub fn start() -> Self {
    Self
  }

  pub fn recursive_unused(n: usize) -> usize {
    if n == 0 { 0 } else { Self::recursive_unused(n - 1) }
  }
}
"#,
  );
  tree.write(
    "src/engine_ext.rs",
    r#"
use crate::internal::Engine;

impl Default for Engine {
  fn default() -> Self {
    Self::start()
  }
}
"#,
  );

  let violations = run_rule(tree.path());
  assert_eq!(violations.len(), 1, "violations: {violations:?}");
  assert!(violations[0].message.contains("Engine::recursive_unused"), "{}", violations[0].message);
}

#[test]
fn passes_when_called_via_inline_mod_use_alias() {
  let tree = TempTree::new("inline-mod-alias");
  tree.write("src/lib.rs", "pub mod internal;\npub mod consumer;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct Helper;

impl Helper {
  pub fn build() -> Self {
    Self
  }
}
"#,
  );
  tree.write(
    "src/consumer.rs",
    r#"
mod nested {
  use crate::internal::Helper as Alias;

  pub(crate) fn run() {
    let _ = Alias::build();
  }
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_when_called_via_type_alias() {
  let tree = TempTree::new("type-alias-caller");
  tree.write("src/lib.rs", "pub mod internal;\npub mod aliases;\npub mod caller;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub struct Engine;

impl Engine {
  pub fn start() -> Self {
    Self
  }

  pub fn boot() -> Self {
    Self
  }
}
"#,
  );
  tree.write(
    "src/aliases.rs",
    r#"
use crate::internal::Engine;

pub type SharedEngine = Engine;
"#,
  );
  tree.write(
    "src/caller.rs",
    r#"
use crate::{aliases::SharedEngine, internal::Engine};

type LocalAlias = Engine;

pub fn run() {
  let _ = LocalAlias::start();
  let _ = SharedEngine::boot();
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn passes_for_facade_method_implemented_through_private_type_alias() {
  let tree = TempTree::new("facade-type-alias-impl");
  tree.write("src/lib.rs", "mod leaf;\npub use leaf::Public;\n");
  tree.write(
    "src/leaf.rs",
    r#"
pub struct Public;

type Alias = Public;

impl Alias {
  pub fn entry() {}
}
"#,
  );

  let violations = run_rule(tree.path());
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn flags_when_called_only_inside_cfg_test_expr_or_stmt_block() {
  let tree = TempTree::new("cfg-test-expr-stmt");
  tree.write("src/lib.rs", "pub mod internal;\npub mod caller;\n");
  tree.write(
    "src/internal.rs",
    r#"
pub fn test_only_block_helper() {}
pub fn test_only_stmt_helper() {}
pub fn prod_helper() {}
"#,
  );
  tree.write(
    "src/caller.rs",
    r#"
pub fn run() {
  #[cfg(test)]
  {
    crate::internal::test_only_block_helper();
  }
  #[cfg(test)]
  let _ = crate::internal::test_only_stmt_helper();
  {
    crate::internal::prod_helper();
  }
}
"#,
  );

  let violations = run_rule(tree.path());
  let messages: Vec<&str> = violations.iter().map(|v| v.message.as_str()).collect();
  assert_eq!(violations.len(), 2, "violations: {violations:?}");
  assert!(messages.iter().any(|m| m.contains("test_only_block_helper")), "{messages:?}");
  assert!(messages.iter().any(|m| m.contains("test_only_stmt_helper")), "{messages:?}");
}

#[cfg(unix)]
#[test]
fn reports_error_instead_of_false_zero_callers_on_unreadable_dir() {
  use std::os::unix::fs::PermissionsExt;

  let tree = TempTree::new("unreadable-dir");
  tree.write("Cargo.toml", "[workspace]\nmembers = [\"crates/core-crate\", \"crates/consumer-crate\"]\n");
  tree.write("crates/core-crate/Cargo.toml", "[package]\nname = \"core-crate\"\nversion = \"0.1.0\"\n");
  tree.write("crates/core-crate/src/lib.rs", "pub mod internal;\n");
  tree.write("crates/core-crate/src/internal.rs", "pub fn helper() {}\n");
  tree.write("crates/consumer-crate/Cargo.toml", "[package]\nname = \"consumer-crate\"\nversion = \"0.1.0\"\n");
  tree.write("crates/consumer-crate/src/lib.rs", "pub fn use_it() { core_crate::internal::helper(); }\n");
  let blocked_dir = tree.path().join("crates/consumer-crate/src/blocked");
  fs::create_dir_all(&blocked_dir).expect("create blocked dir");
  fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o000)).expect("chmod 000");

  let violations = run_rule(&tree.path().join("crates/core-crate"));

  // Restore permissions before assertions so TempTree cleanup always succeeds.
  fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o755)).expect("restore permissions");

  assert_eq!(violations.len(), 1, "violations: {violations:?}");
  assert!(
    violations[0].message.contains("cannot verify `internal-pub-fn` callers"),
    "expected scan error diagnostic, got: {}",
    violations[0].message
  );
  assert!(
    !violations[0].message.contains("has zero production callers"),
    "must not report false zero callers: {}",
    violations[0].message
  );
}
