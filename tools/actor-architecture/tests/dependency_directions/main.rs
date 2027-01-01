// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fs, path::Path};

use archunit::{
  enumerate_source_files, extract_dependencies, locate_project_from, CargoProject, DependencyReference,
  ExtractionDiagnosticKind, ImportKind, ProjectLocator, SourceOptions,
};

mod cfg_predicate;
mod controls;
mod test_modules;

const PORT: &str = "fraktor-actor-port";
const KERNEL: &str = "fraktor-actor-kernel";
const KERNEL_DOMAIN: &str = "fraktor-actor-domain";
const EMBASSY: &str = "fraktor-actor-adaptor-embassy";
const STD: &str = "fraktor-actor-adaptor-std";
const TOKIO: &str = "fraktor-actor-adaptor-tokio";
const WASM: &str = "fraktor-actor-adaptor-wasm";
const BUNDLE: &str = "fraktor-actor";
const TYPED: &str = "fraktor-actor-typed-kernel";
const TYPED_DOMAIN: &str = "fraktor-actor-typed-domain";
const TESTKIT_TYPED: &str = "fraktor-testkit-typed";
const REMOTE_KERNEL: &str = "fraktor-remote-kernel";
const ACTOR_CRATES: &[&str] =
  &[PORT, KERNEL, KERNEL_DOMAIN, EMBASSY, STD, TOKIO, WASM, BUNDLE, TYPED, TYPED_DOMAIN, TESTKIT_TYPED, REMOTE_KERNEL];

const FOUNDATIONS: &[&str] = &[
  "bytes",
  "collections",
  "drop_one_by_one",
  "execution_host",
  "id_allocator",
  "io/buffer_allocation_error",
  "io/buffer_lease",
  "io/buffer_pool",
  "io/dns",
  "sync",
  "text",
  "timing",
  "user_slot",
  "user_value",
];

#[test]
fn actor_sources_follow_dependency_directions() {
  let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let violations = violations_requiring(&repository, ACTOR_CRATES);
  assert!(violations.is_empty(), "{}", violations.join("\n"));
}

fn violations(root: &Path) -> Vec<String> {
  violations_requiring(root, &[])
}

fn violations_requiring(root: &Path, required_crates: &[&str]) -> Vec<String> {
  let project = locate_project_from(&ProjectLocator::from_path(root)).expect("read workspace metadata");
  let layout = ActorCrateLayout::from_project(&project);
  let options = SourceOptions::new().with_dev_targets(true);
  let extraction = extract_dependencies(&project, options).expect("extract Rust dependencies");
  let production = test_modules::production_modules(&project, extraction.references(), &layout);
  let mut violations = production.violations;
  for diagnostic in extraction.diagnostics().iter().filter(|diagnostic| production.files.contains(diagnostic.source()))
  {
    if !matches!(
      diagnostic.kind(),
      ExtractionDiagnosticKind::UnknownReference | ExtractionDiagnosticKind::AmbiguousReference
    ) {
      violations.push(format!("source extraction failed: {diagnostic:?}"));
    }
  }
  for reference in extraction.references() {
    if let Some(reason) = forbidden_direction(reference, production.files.contains(reference.source()), &layout) {
      violations.push(format!(
        "{}:{}: {} ({reason})",
        reference.source(),
        reference.line(),
        reference.referenced_path()
      ));
    }
  }
  let files = enumerate_source_files(&project, options).expect("enumerate workspace sources");
  let mut checked_counts: BTreeMap<&str, usize> = BTreeMap::new();
  for file in &files {
    let Some(krate) = layout.actor_crate(file.identifier()) else {
      continue;
    };
    *checked_counts.entry(krate).or_insert(0) += 1;
    let source = fs::read_to_string(file.path()).expect("read source for suppression check");
    for (line, text) in source.lines().enumerate() {
      if has_suppression(text) {
        violations.push(format!("{}:{}: ArchUnitRust suppression is forbidden", file.identifier(), line + 1));
      }
    }
  }
  for &required in required_crates {
    if !layout.contains(required) {
      violations.push(format!("missing actor crate in workspace metadata: {required}"));
    } else if checked_counts.get(required).copied().unwrap_or(0) == 0 {
      violations.push(format!("no source files checked for actor crate: {required}"));
    }
  }
  violations.sort();
  violations
}

fn forbidden_direction(
  reference: &DependencyReference,
  production: bool,
  layout: &ActorCrateLayout,
) -> Option<&'static str> {
  if production && reference.kind() == ImportKind::ExternCrate && reference.referenced_path() == "self" {
    return Some("ArchUnitRust cannot resolve a self crate alias; use crate:: paths");
  }
  if reference.kind() == ImportKind::Mod {
    return None;
  }
  let source = reference.source();
  let target = reference.internal_target()?;
  let classic_stream = ["crates/stream/", "crates/stream-testkit/"].iter().any(|group| source.starts_with(group));
  if classic_stream && target.starts_with("crates/stream-typed/") {
    return Some("the classic stream crates must not depend on crates/stream-typed");
  }
  let from = layout.actor_crate(source)?;
  let to = layout.actor_crate(target)?;
  if from != to {
    if !allowed_crates(from).contains(&to) {
      return Some("forbidden actor crate dependency");
    }
    if to == KERNEL_DOMAIN && matches!(from, TYPED | TESTKIT_TYPED) && crosses_kernel_value_object_boundary(reference) {
      return Some("typed crates may only use public kernel domain value objects");
    }
    if to == KERNEL_DOMAIN && from == REMOTE_KERNEL && crosses_kernel_value_object_boundary(reference) {
      return Some("remote kernel may only use public kernel domain value objects");
    }
    return None;
  }
  if !production {
    return None;
  }
  if from == KERNEL && layout.foundation(source) && !layout.foundation(target) {
    return Some("kernel foundation depends on the actor runtime or facade");
  }
  if from == BUNDLE && layout.bundle_wiring_depends_on_facade(source, target) {
    return Some("bundle wiring depends on its own facade");
  }
  None
}

/// Allowed references among the actor crates checked here. The Cargo
/// dependency table also covers crates outside this source check.
fn allowed_crates(from: &str) -> &'static [&'static str] {
  match from {
    | PORT => &[KERNEL_DOMAIN],
    | KERNEL | STD | TOKIO => &[PORT, KERNEL_DOMAIN],
    | KERNEL_DOMAIN | TYPED_DOMAIN => &[],
    | BUNDLE => &[PORT, KERNEL, EMBASSY, STD, TOKIO, WASM],
    | EMBASSY | WASM => &[PORT, KERNEL],
    | TYPED => &[PORT, KERNEL, KERNEL_DOMAIN, TYPED_DOMAIN],
    | TESTKIT_TYPED => &[PORT, KERNEL, KERNEL_DOMAIN, TYPED, BUNDLE],
    | REMOTE_KERNEL => &[PORT, KERNEL, KERNEL_DOMAIN],
    | _ => &[PORT],
  }
}

fn crosses_kernel_value_object_boundary(reference: &DependencyReference) -> bool {
  // Cargo-visible paths and their aliases resolve to the same crate root.
  // The import supplies the module for later uses of the imported name.
  let mut segments = reference.referenced_path().trim_start_matches("::").split("::");
  let root = segments.next();
  let direct = matches!(reference.kind(), ImportKind::Use | ImportKind::PubUse | ImportKind::ExternCrate)
    || root == Some("fraktor_actor_domain");
  direct && segments.next() != Some("actor")
}

struct ActorCrateLayout {
  dirs_by_crate: BTreeMap<String, String>,
}

impl ActorCrateLayout {
  fn from_project(project: &CargoProject) -> Self {
    let mut roots: Vec<&Path> = project.member_roots().collect();
    roots.sort_by(|a, b| b.components().count().cmp(&a.components().count()).then_with(|| b.cmp(a)));

    let mut dirs_by_crate = BTreeMap::new();
    for target in project.targets() {
      let pkg = target.package();
      if !ACTOR_CRATES.contains(&pkg) || dirs_by_crate.contains_key(pkg) {
        continue;
      }
      let Some(member_root) = roots.iter().find(|root| target.source().path().starts_with(root)) else {
        continue;
      };
      let Ok(rel) = member_root.strip_prefix(project.root()) else {
        continue;
      };
      let rel_posix = rel.to_string_lossy().replace('\\', "/").trim_end_matches('/').to_owned();
      if !rel_posix.is_empty() {
        dirs_by_crate.insert(pkg.to_owned(), rel_posix);
      }
    }

    Self { dirs_by_crate }
  }

  fn contains(&self, crate_name: &str) -> bool {
    self.dirs_by_crate.contains_key(crate_name)
  }

  fn actor_crate(&self, file: &str) -> Option<&str> {
    let normalized = file.replace('\\', "/");
    for (pkg, dir) in &self.dirs_by_crate {
      if normalized.strip_prefix(dir.as_str()).is_some_and(|rest| rest.starts_with('/')) {
        return Some(pkg.as_str());
      }
    }
    None
  }

  fn foundation(&self, file: &str) -> bool {
    let Some(kernel_dir) = self.dirs_by_crate.get(KERNEL) else {
      return false;
    };
    let prefix = format!("{kernel_dir}/src/kernel/");
    let Some(relative) = file.strip_prefix(&prefix) else {
      return false;
    };
    let module = Path::new(relative.trim_end_matches(".rs"));
    !module.starts_with("io/dns/resolver") && FOUNDATIONS.iter().any(|root| module.starts_with(root))
  }

  fn bundle_wiring_depends_on_facade(&self, source: &str, target: &str) -> bool {
    let Some(bundle_dir) = self.dirs_by_crate.get(BUNDLE) else {
      return false;
    };
    let root = format!("{bundle_dir}/src/");
    let (Some(source), Some(target)) = (source.strip_prefix(root.as_str()), target.strip_prefix(root.as_str())) else {
      return false;
    };
    (source != "lib.rs" && target == "lib.rs") || (source.starts_with("adaptor/") && target == "adaptor.rs")
  }
}

fn test_source(file: &str) -> bool {
  file.split('/').any(|component| component == "tests" || component == "tests.rs")
    || file.ends_with("_test.rs")
    || file.ends_with("_tests.rs")
}

fn has_suppression(line: &str) -> bool {
  line
    .split_once("//")
    .and_then(|(_, comment)| comment.trim_start().strip_prefix("archunit:"))
    .and_then(|directive| directive.trim_start().strip_prefix("ignore"))
    .is_some_and(|scope| scope.is_empty() || scope.starts_with(char::is_whitespace))
}
