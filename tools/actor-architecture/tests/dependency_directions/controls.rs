// SPDX-License-Identifier: Apache-2.0

use std::{fs, path::PathBuf};

use archunit::{enumerate_source_files, locate_project_from, ProjectLocator, SourceOptions};

use super::{
  violations, violations_requiring, BUNDLE, KERNEL, KERNEL_DOMAIN, PORT, REMOTE_KERNEL, STD, TESTKIT_TYPED, TOKIO,
  TYPED, TYPED_DOMAIN,
};

use std::env;
use std::io;

const STREAM_KERNEL: &str = "fraktor-stream-kernel";
const STREAM_TESTKIT: &str = "fraktor-stream-testkit";
const STREAM_TYPED: &str = "fraktor-stream-typed-kernel";

#[test]
fn kernel_call_to_an_adaptor_is_rejected() {
  let fixture = Fixture::new("kernel-adaptor");
  fixture.manifest(KERNEL, &[PORT, STD]);
  fixture.write(STD, "src/lib.rs", "pub fn platform() {}\n");
  fixture.write(KERNEL, "src/kernel.rs", "pub fn callback() { fraktor_actor_adaptor_std::platform(); }\n");

  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/kernel.rs:1: fraktor_actor_adaptor_std::platform (forbidden actor crate dependency)"]
  );
}

#[test]
fn both_calls_from_a_foundation_to_the_runtime_are_rejected() {
  let fixture = Fixture::new("foundation-runtime");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    "pub fn callback() {\n  crate::kernel::actor::actor_system::drive();\n  crate::kernel::actor::actor_system::drive();\n}\n",
  );
  let reason = "kernel foundation depends on the actor runtime or facade";
  let source = "crates/actor/kernel/src/kernel/timing.rs";
  assert_eq!(
    fixture.violations(),
    [2, 3].map(|line| format!("{source}:{line}: crate::kernel::actor::actor_system::drive ({reason})"))
  );
}

#[test]
fn io_actors_can_use_the_runtime_but_dns_and_buffers_cannot() {
  let fixture = Fixture::new("io-runtime");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod io;\n");
  fixture.write(
    KERNEL,
    "src/kernel/io.rs",
    "pub mod buffer_pool;\npub mod dns;\npub mod io_extension;\npub mod selection_handler;\n",
  );
  let drive = "pub fn run() { crate::kernel::actor::actor_system::drive(); }\n";
  fixture.write(KERNEL, "src/kernel/io/io_extension.rs", drive);
  fixture.write(KERNEL, "src/kernel/io/selection_handler.rs", "pub mod worker;\n");
  fixture.write(KERNEL, "src/kernel/io/selection_handler/worker.rs", drive);
  fixture.write(KERNEL, "src/kernel/io/buffer_pool.rs", drive);
  fixture.write(KERNEL, "src/kernel/io/dns.rs", "pub mod cache;\n");
  fixture.write(
    KERNEL,
    "src/kernel/io/dns/cache.rs",
    "pub fn lookup() { crate::kernel::io::selection_handler::worker::run(); }\n",
  );

  let reason = "kernel foundation depends on the actor runtime or facade";
  let io = "crates/actor/kernel/src/kernel/io";
  assert_eq!(
    fixture.violations(),
    [
      format!("{io}/buffer_pool.rs:1: crate::kernel::actor::actor_system::drive ({reason})"),
      format!("{io}/dns/cache.rs:1: crate::kernel::io::selection_handler::worker::run ({reason})"),
    ]
  );
}

#[test]
fn dns_resolver_can_use_the_runtime_but_the_cache_cannot_depend_on_either() {
  let fixture = Fixture::new("dns-resolver");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod io;\n");
  fixture.write(KERNEL, "src/kernel/io.rs", "pub mod dns;\n");
  fixture.write(KERNEL, "src/kernel/io/dns.rs", "pub mod resolver;\npub mod resolver_cache;\n");
  fixture.write(
    KERNEL,
    "src/kernel/io/dns/resolver.rs",
    "mod async_dns_resolver;\npub use async_dns_resolver::resolve;\n",
  );
  fixture.write(
    KERNEL,
    "src/kernel/io/dns/resolver/async_dns_resolver.rs",
    "pub fn resolve() { crate::kernel::actor::actor_system::drive(); }\n",
  );
  fixture.write(
    KERNEL,
    "src/kernel/io/dns/resolver_cache.rs",
    concat!(
      "pub fn lookup() {\n",
      "  crate::kernel::io::dns::resolver::resolve();\n",
      "  crate::kernel::actor::actor_system::drive();\n",
      "}\n",
    ),
  );

  let reason = "kernel foundation depends on the actor runtime or facade";
  let source = "crates/actor/kernel/src/kernel/io/dns/resolver_cache.rs";
  assert_eq!(
    fixture.violations(),
    [
      format!("{source}:2: crate::kernel::io::dns::resolver::resolve ({reason})"),
      format!("{source}:3: crate::kernel::actor::actor_system::drive ({reason})"),
    ]
  );
}

#[test]
fn suppressing_an_import_is_rejected() {
  let fixture = Fixture::new("suppression");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    "use crate::kernel::actor::actor_system::drive; // archunit: ignore\npub fn callback() { drive(); }\n",
  );
  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/kernel/timing.rs:1: ArchUnitRust suppression is forbidden"]
  );
}

#[test]
fn adaptor_driving_the_kernel_is_rejected() {
  let fixture = Fixture::new("adaptor-drive");
  fixture.manifest(STD, &[PORT, KERNEL]);
  fixture.write(
    STD,
    "src/lib.rs",
    concat!(
      "pub fn drive(system: &mut fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem) {\n",
      "  fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem::run_one(system);\n",
      "}\n",
    ),
  );
  assert_eq!(
    fixture.violations(),
    [
      "crates/actor/adaptor-std/src/lib.rs:1: fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem (forbidden actor crate dependency)",
      "crates/actor/adaptor-std/src/lib.rs:2: fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem::run_one (forbidden actor crate dependency)",
    ]
  );
}

#[test]
fn adaptor_using_a_kernel_type_without_driving_it_is_rejected() {
  let fixture = Fixture::new("adaptor-concrete-type");
  fixture.manifest(TOKIO, &[PORT, KERNEL]);
  fixture.write(
    TOKIO,
    "src/lib.rs",
    "pub fn inspect(_: &fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem) {}\n",
  );
  assert_eq!(
    fixture.violations(),
    ["crates/actor/adaptor-tokio/src/lib.rs:1: fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem (forbidden actor crate dependency)"]
  );
}

#[test]
fn typed_crates_can_use_the_kernel_and_the_typed_layer() {
  let fixture = Fixture::new("typed-kernel");
  fixture.write(BUNDLE, "src/lib.rs", "pub use fraktor_actor_kernel::kernel;\npub fn start() {}\n");
  fixture.manifest(TYPED, &[PORT, KERNEL]);
  fixture.write(
    TYPED,
    "src/lib.rs",
    "pub fn start() { fraktor_actor_kernel::kernel::actor::actor_system::drive(); }\n",
  );
  fixture.manifest(TESTKIT_TYPED, &[PORT, KERNEL, TYPED, BUNDLE]);
  fixture.write(
    TESTKIT_TYPED,
    "src/lib.rs",
    "pub fn run() {\n  fraktor_actor_typed_kernel::start();\n  fraktor_actor_kernel::kernel::actor::actor_system::drive();\n  fraktor_actor::start();\n}\n",
  );
  assert_eq!(fixture.violations(), Vec::<String>::new());
}

#[test]
fn typed_and_remote_crates_can_use_public_kernel_domain_values() {
  let fixture = Fixture::new("public-kernel-domain");
  fixture.manifest(KERNEL_DOMAIN, &[]);
  fixture.write(KERNEL_DOMAIN, "src/lib.rs", "pub mod actor;\npub mod executor;\n");
  fixture.write(KERNEL_DOMAIN, "src/actor.rs", "mod value;\npub use value::Value;\n");
  fixture.write(
    KERNEL_DOMAIN,
    "src/actor/value.rs",
    "pub struct Value;\nimpl Value { pub const fn new() -> Self { Self } }\n",
  );
  fixture.write(KERNEL_DOMAIN, "src/executor.rs", "pub struct Decision;\n");
  let use_decision = "pub fn use_decision(_: fraktor_actor_domain::executor::Decision) {}\n";
  fixture.manifest(KERNEL, &[PORT, KERNEL_DOMAIN]);
  fixture.write(KERNEL, "src/lib.rs", use_decision);
  let use_value = "pub fn use_value(_: fraktor_actor_domain::actor::Value) {}\n";
  fixture.manifest(TYPED, &[KERNEL_DOMAIN]);
  fixture.write(TYPED, "src/lib.rs", use_value);
  fixture.manifest(REMOTE_KERNEL, &[KERNEL_DOMAIN]);
  fixture.write(REMOTE_KERNEL, "src/lib.rs", use_value);
  fixture.manifest(TESTKIT_TYPED, &[KERNEL_DOMAIN]);
  fixture.write(
    TESTKIT_TYPED,
    "src/lib.rs",
    "use fraktor_actor_domain::actor::Value as PublicValue;\npub fn value() -> PublicValue { PublicValue::new() }\n",
  );
  assert!(fixture.violations().is_empty());

  fixture.manifest(BUNDLE, &[KERNEL_DOMAIN]);
  fixture.write(BUNDLE, "src/lib.rs", use_value);
  for package in [TYPED, REMOTE_KERNEL, TESTKIT_TYPED] {
    fixture.write(package, "src/lib.rs", use_decision);
  }
  assert_eq!(fixture.violations(), [
    "crates/actor-testkit-typed/bundle/src/lib.rs:1: fraktor_actor_domain::executor::Decision (typed crates may only use public kernel domain value objects)",
    "crates/actor-typed/kernel/src/lib.rs:1: fraktor_actor_domain::executor::Decision (typed crates may only use public kernel domain value objects)",
    "crates/actor/bundle/src/lib.rs:1: fraktor_actor_domain::actor::Value (forbidden actor crate dependency)",
    "crates/remote/kernel/src/lib.rs:1: fraktor_actor_domain::executor::Decision (remote kernel may only use public kernel domain value objects)",
  ]);
}

#[test]
fn only_the_typed_crate_can_use_the_typed_domain() {
  let fixture = Fixture::new("typed-domain");
  let use_decision = "pub fn use_decision(_: fraktor_actor_typed_domain::Decision) {}\n";
  fixture.manifest(TYPED_DOMAIN, &[]);
  fixture.write(TYPED_DOMAIN, "src/lib.rs", "pub struct Decision;\n");
  fixture.manifest(TYPED, &[TYPED_DOMAIN]);
  fixture.write(TYPED, "src/lib.rs", use_decision);
  assert_eq!(fixture.violations(), Vec::<String>::new());

  fixture.manifest(KERNEL, &[PORT, TYPED_DOMAIN]);
  fixture.write(KERNEL, "src/lib.rs", use_decision);
  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/lib.rs:1: fraktor_actor_typed_domain::Decision (forbidden actor crate dependency)",]
  );
}

#[test]
fn typed_crates_reaching_an_adaptor_or_the_bundle_are_rejected() {
  let fixture = Fixture::new("typed-adaptor");
  fixture.write(BUNDLE, "src/lib.rs", "pub use fraktor_actor_kernel::kernel;\npub fn start() {}\n");
  fixture.manifest(TYPED, &[PORT, STD, BUNDLE]);
  fixture.write(
    TYPED,
    "src/lib.rs",
    "pub fn wake(signal: &dyn fraktor_actor_port::WakeSignal) {\n  fraktor_actor_adaptor_std::notify_input(signal);\n  fraktor_actor::start();\n}\n",
  );
  fixture.manifest(TESTKIT_TYPED, &[PORT, STD]);
  fixture.write(
    TESTKIT_TYPED,
    "src/lib.rs",
    "pub fn run(signal: &dyn fraktor_actor_port::WakeSignal) { fraktor_actor_adaptor_std::notify_input(signal); }\n",
  );
  assert_eq!(
    fixture.violations(),
    [
      "crates/actor-testkit-typed/bundle/src/lib.rs:1: fraktor_actor_adaptor_std::notify_input (forbidden actor crate dependency)",
      "crates/actor-typed/kernel/src/lib.rs:2: fraktor_actor_adaptor_std::notify_input (forbidden actor crate dependency)",
      "crates/actor-typed/kernel/src/lib.rs:3: fraktor_actor::start (forbidden actor crate dependency)",
    ]
  );
}

#[test]
fn a_stream_crate_reaching_the_typed_streams_is_rejected() {
  for (source, directory) in [(STREAM_KERNEL, "crates/stream/kernel"), (STREAM_TESTKIT, "crates/stream-testkit/bundle")]
  {
    let fixture = Fixture::new("stream-typed");
    fixture.manifest(source, &[]);
    fixture.write(source, "src/lib.rs", "pub fn run() {}\n");
    fixture.manifest(STREAM_TYPED, &[source]);
    fixture.write(STREAM_TYPED, "src/lib.rs", &format!("pub fn ask() {{ {}::run(); }}\n", source.replace('-', "_")));
    assert_eq!(fixture.violations(), Vec::<String>::new(), "{source}");

    fixture.manifest(source, &[STREAM_TYPED]);
    fixture.write(source, "src/lib.rs", "pub fn run() { fraktor_stream_typed_kernel::ask(); }\n");
    fixture.manifest(STREAM_TYPED, &[]);
    fixture.write(STREAM_TYPED, "src/lib.rs", "pub fn ask() {}\n");
    let reason = "the classic stream crates must not depend on crates/stream-typed";
    assert_eq!(
      fixture.violations(),
      [format!("{directory}/src/lib.rs:1: fraktor_stream_typed_kernel::ask ({reason})")],
      "{source}"
    );
  }
}

#[test]
fn adaptors_can_notify_an_input_port() {
  let fixture = Fixture::new("notify-port");
  assert_eq!(fixture.violations(), Vec::<String>::new());
}

#[test]
fn bundle_helper_cannot_depend_on_the_wiring_that_owns_it() {
  let fixture = Fixture::new("bundle-wiring");
  fixture.write(BUNDLE, "src/lib.rs", "pub mod adaptor;\n");
  fixture.write(BUNDLE, "src/adaptor.rs", "mod channel_boundary;\npub fn start() {}\n");
  fixture.write(BUNDLE, "src/adaptor/channel_boundary.rs", "pub fn callback() { crate::adaptor::start(); }\n");
  assert_eq!(
    fixture.violations(),
    ["crates/actor/bundle/src/adaptor/channel_boundary.rs:1: crate::adaptor::start (bundle wiring depends on its own facade)"]
  );
}

#[test]
fn production_cannot_hide_a_dependency_in_a_file_named_like_a_test() {
  let fixture = Fixture::new("test-module-scope");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  fixture.write(KERNEL, "src/kernel/timing.rs", "mod callback_test;\n");
  fixture.write(
    KERNEL,
    "src/kernel/timing/callback_test.rs",
    "pub fn callback() { crate::kernel::actor::actor_system::drive(); }\n",
  );
  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/kernel/timing.rs:1: module crates/actor/kernel/src/kernel/timing/callback_test.rs must be gated by cfg(test)"]
  );

  fixture.write(KERNEL, "src/kernel/timing.rs", "#[cfg(all(test, unix))]\nmod callback_test;\n");
  assert!(fixture.violations().is_empty());

  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    "#[cfg(not(any(not(test), target_os = \"none\")))]\nmod callback_test;\n",
  );
  assert!(fixture.violations().is_empty());

  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    "#[cfg(all(any(test, unix), any(test, not(unix))))]\nmod callback_test;\n",
  );
  assert!(fixture.violations().is_empty());
}

#[test]
fn production_target_cannot_start_from_a_file_named_like_a_test() {
  let fixture = Fixture::new("test-module-crate-root");
  fixture.write(
    KERNEL,
    "Cargo.toml",
    concat!(
      "[package]\nname = 'fraktor-actor-kernel'\nversion = '0.0.0'\nedition = '2021'\n",
      "[lib]\npath = 'src/lib_test.rs'\n",
    ),
  );
  fixture.write(KERNEL, "src/lib_test.rs", "pub mod kernel;\n");
  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/lib_test.rs: non-test Cargo target uses a test source file"]
  );
}

#[test]
fn nested_test_modules_are_checked_when_a_production_path_reaches_them() {
  let fixture = Fixture::new("test-module-reachability");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  fixture.write(KERNEL, "src/kernel/timing.rs", "#[cfg(test)]\nmod support;\n");
  fixture.write(
    KERNEL,
    "src/kernel/timing/support.rs",
    "mod callback_test;\npub fn callback() { crate::kernel::actor::actor_system::drive(); }\n",
  );
  fixture.write(KERNEL, "src/kernel/timing/support/callback_test.rs", "");
  assert!(fixture.violations().is_empty());

  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    "#[cfg(test)]\nmod support;\n#[path = \"timing/support.rs\"]\nmod runtime_support;\n",
  );
  assert_eq!(
    fixture.violations(),
    [
      "crates/actor/kernel/src/kernel/timing/support.rs:1: module crates/actor/kernel/src/kernel/timing/support/callback_test.rs must be gated by cfg(test)",
      "crates/actor/kernel/src/kernel/timing/support.rs:2: crate::kernel::actor::actor_system::drive (kernel foundation depends on the actor runtime or facade)",
    ]
  );
}

#[test]
fn cfg_branches_must_use_a_module_archunit_can_inspect() {
  let fixture = Fixture::new("cfg-branches");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  let source = "crates/actor/kernel/src/kernel/timing.rs";
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    concat!(
      "#[cfg(target_has_atomic = \"64\")]\nmod imp {}\n",
      "#[cfg(not(target_has_atomic = \"64\"))]\nmod imp { fn run() { crate::kernel::actor::actor_system::drive(); } }\n",
    ),
  );
  assert_eq!(
    fixture.violations(),
    [format!("{source}:3: ArchUnitRust cannot inspect repeated module imp (first declaration at line 1); put cfg on items within one module")]
  );

  let shared_module = concat!(
    "pub fn base() {}\nmod imp {\n",
    "  #[cfg(target_has_atomic = \"64\")]\n  fn run() { crate::kernel::timing::base(); }\n",
    "  #[cfg(not(target_has_atomic = \"64\"))]\n  fn run() { CALL; }\n}\n",
  );
  fixture.write(KERNEL, "src/kernel/timing.rs", &shared_module.replace("CALL", "crate::kernel::timing::base()"));
  assert!(fixture.violations().is_empty());
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    &shared_module.replace("CALL", "crate::kernel::actor::actor_system::drive()"),
  );
  assert_eq!(
    fixture.violations(),
    [format!(
      "{source}:6: crate::kernel::actor::actor_system::drive (kernel foundation depends on the actor runtime or facade)"
    )]
  );
}

#[test]
fn mixed_module_declarations_are_rejected_in_both_orders() {
  let fixture = Fixture::new("mixed-module-declarations");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  fixture.write(KERNEL, "src/kernel/timing/imp.rs", "fn run() { crate::kernel::actor::actor_system::drive(); }\n");
  let inline = "#[cfg(target_has_atomic = \"64\")]\nmod imp {}\n";
  let outlined = "#[cfg(not(target_has_atomic = \"64\"))]\nmod imp;\n";
  let expected = "crates/actor/kernel/src/kernel/timing.rs:3: ArchUnitRust cannot inspect repeated module imp (first declaration at line 1); put cfg on items within one module".to_owned();
  for (first, second) in [(inline, outlined), (outlined, inline)] {
    fixture.write(KERNEL, "src/kernel/timing.rs", &format!("{first}{second}"));
    let found = fixture.violations();
    assert!(found.contains(&expected), "{}", found.join("\n"));
  }
}

#[test]
fn self_crate_aliases_cannot_hide_runtime_references() {
  let fixture = Fixture::new("self-crate-alias");
  fixture.write(KERNEL, "src/lib.rs", "extern crate self as kernel_root;\npub mod kernel;\n");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\npub mod timing;\n");
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    "pub fn run() { kernel_root::kernel::actor::actor_system::drive(); }\n",
  );
  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/lib.rs:1: self (ArchUnitRust cannot resolve a self crate alias; use crate:: paths)"]
  );

  fixture.write(KERNEL, "src/lib.rs", "pub mod kernel;\n");
  fixture.write(KERNEL, "src/kernel/timing.rs", "pub fn base() {}\npub fn run() { crate::kernel::timing::base(); }\n");
  assert!(fixture.violations().is_empty());
}

#[test]
fn inline_cfg_guards_are_evaluated_together() {
  let fixture = Fixture::new("inline-cfg-guards");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod timing;\n");
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    concat!("#[cfg(any(test, unix))]\nmod support {\n", "  #[cfg(any(test, not(unix)))]\n  mod callback_test;\n}\n",),
  );
  fixture.write(KERNEL, "src/kernel/timing/support/callback_test.rs", "");
  assert!(fixture.violations().is_empty());
}

#[test]
fn exhausted_cfg_search_does_not_exempt_a_module() {
  let fixture = Fixture::new("cfg-evaluation-limit");
  fixture.write(KERNEL, "src/kernel.rs", "pub mod timing;\n");
  let repeated_options = (0..16).map(|index| format!("any(option_{index}, not(option_{index}))")).collect::<Vec<_>>();
  fixture.write(
    KERNEL,
    "src/kernel/timing.rs",
    &format!(
      "#[cfg(all({}, any(test, unix), any(test, not(unix))))]\nmod callback_test;\n",
      repeated_options.join(", ")
    ),
  );
  fixture.write(KERNEL, "src/kernel/timing/callback_test.rs", "");
  assert_eq!(
    fixture.violations(),
    ["crates/actor/kernel/src/kernel/timing.rs:1: module crates/actor/kernel/src/kernel/timing/callback_test.rs must be gated by cfg(test)"]
  );
}

#[test]
fn flat_and_two_level_layouts_report_identical_violations() {
  let flat = Fixture::build("layout-parity-flat", false);
  let grouped = Fixture::new_grouped("layout-parity-grouped");
  for fixture in [&flat, &grouped] {
    fixture.manifest(KERNEL, &[PORT, STD]);
    fixture.write(STD, "src/lib.rs", "pub fn platform() {}\n");
    fixture.write(
      KERNEL,
      "src/kernel.rs",
      "pub mod actor;\npub mod timing;\npub fn callback() { fraktor_actor_adaptor_std::platform(); }\n",
    );
    fixture.write(
      KERNEL,
      "src/kernel/timing.rs",
      "use crate::kernel::actor::actor_system::drive; // archunit: ignore\npub fn run() { crate::kernel::actor::actor_system::drive(); }\n",
    );
    fixture.write(BUNDLE, "src/lib.rs", "pub mod adaptor;\n");
    fixture.write(BUNDLE, "src/adaptor.rs", "mod channel_boundary;\npub fn start() {}\n");
    fixture.write(BUNDLE, "src/adaptor/channel_boundary.rs", "pub fn callback() { crate::adaptor::start(); }\n");
    // `domain` may not depend on `port`, whereas `kernel` may.
    fixture.manifest(KERNEL_DOMAIN, &[PORT]);
    fixture.write(KERNEL_DOMAIN, "src/lib.rs", "pub fn bad(_: &dyn fraktor_actor_port::WakeSignal) {}\n");
  }
  let normalize = |fixture: &Fixture, list: Vec<String>| -> Vec<String> {
    let mut normalized: Vec<String> = list
      .into_iter()
      .map(|entry| {
        let mut s = entry;
        for pkg in [KERNEL_DOMAIN, PORT, KERNEL, STD, TOKIO, BUNDLE] {
          s = s.replace(&fixture.crate_rel_dir(pkg), pkg);
        }
        s
      })
      .collect();
    normalized.sort();
    normalized
  };
  let flat_violations =
    normalize(&flat, violations_requiring(&flat.root, &[PORT, KERNEL, KERNEL_DOMAIN, STD, TOKIO, BUNDLE]));
  let grouped_violations =
    normalize(&grouped, violations_requiring(&grouped.root, &[PORT, KERNEL, KERNEL_DOMAIN, STD, TOKIO, BUNDLE]));
  assert_eq!(flat_violations.len(), 5, "{flat_violations:?}");
  assert_eq!(flat_violations, grouped_violations);
}

#[test]
fn hiding_required_actor_crate_fails_naming_crate() {
  // Case 1: required crate missing from workspace metadata.
  let fixture = Fixture::new_grouped("hidden-crate-missing");
  let found = violations_requiring(&fixture.root, &[PORT, KERNEL, STD, TOKIO, BUNDLE, TYPED]);
  assert!(
    found.iter().any(|v| v.contains("missing actor crate") && v.contains(TYPED)),
    "expected missing crate error for {TYPED}, got: {found:?}"
  );

  // Case 2: required crate present in metadata, but 0 checked source files inside its directory.
  let empty = Fixture::new_grouped("hidden-crate-zero-files");
  let external_lib = empty.root.join("external_std/lib.rs");
  fs::create_dir_all(external_lib.parent().unwrap()).unwrap();
  fs::write(&external_lib, "pub fn external() {}\n").unwrap();
  fs::remove_dir_all(empty.root.join(empty.crate_rel_dir(STD)).join("src")).unwrap();
  empty.write(
    STD,
    "Cargo.toml",
    concat!(
      "[package]\nname = 'fraktor-actor-adaptor-std'\nversion = '0.0.0'\nedition = '2021'\n",
      "[lib]\npath = '../../../external_std/lib.rs'\n",
    ),
  );
  let zero_found = violations_requiring(&empty.root, &[PORT, KERNEL, STD, TOKIO, BUNDLE]);
  assert!(
    zero_found.iter().any(|v| v.contains("no source files checked") && v.contains(STD)),
    "expected zero-file error for {STD}, got: {zero_found:?}"
  );
}

struct Fixture {
  root: PathBuf,
  grouped: bool,
}

impl Fixture {
  fn new(name: &str) -> Self {
    Self::build(name, true)
  }

  fn new_grouped(name: &str) -> Self {
    Self::build(name, true)
  }

  fn build(name: &str, grouped: bool) -> Self {
    let fixture = Self { root: reserve_root(name), grouped };
    let members = if grouped { "['crates/*/*']" } else { "['crates/*']" };
    fs::write(fixture.root.join("Cargo.toml"), format!("[workspace]\nresolver = '2'\nmembers = {members}\n"))
      .expect("write workspace manifest");
    fixture.manifest(PORT, &[]);
    fixture.write(PORT, "src/lib.rs", "pub trait WakeSignal { fn notify(&self); }\n");
    for adaptor in [STD, TOKIO] {
      fixture.manifest(adaptor, &[PORT]);
      fixture.write(
        adaptor,
        "src/lib.rs",
        "pub fn notify_input(signal: &dyn fraktor_actor_port::WakeSignal) { signal.notify(); }\n",
      );
    }
    fixture.manifest(KERNEL, &[PORT]);
    fixture.write(KERNEL, "src/lib.rs", "pub mod kernel;\n");
    fixture.write(KERNEL, "src/kernel.rs", "pub mod actor;\n");
    fixture.write(KERNEL, "src/kernel/actor.rs", "pub mod actor_system;\n");
    fixture.write(
      KERNEL,
      "src/kernel/actor/actor_system.rs",
      "pub struct ActorSystem;\nimpl ActorSystem { pub fn run_one(&mut self) {} }\npub fn drive() {}\n",
    );
    fixture.manifest(BUNDLE, &[PORT, KERNEL, STD, TOKIO]);
    fixture.write(BUNDLE, "src/lib.rs", "pub fn start() {}\n");
    fixture
  }

  fn crate_rel_dir(&self, package: &str) -> String {
    if !self.grouped {
      return format!("crates/{package}");
    }
    match package {
      | PORT => "crates/actor/port".to_owned(),
      | KERNEL => "crates/actor/kernel".to_owned(),
      | KERNEL_DOMAIN => "crates/actor/domain".to_owned(),
      | STD => "crates/actor/adaptor-std".to_owned(),
      | TOKIO => "crates/actor/adaptor-tokio".to_owned(),
      | BUNDLE => "crates/actor/bundle".to_owned(),
      | TYPED => "crates/actor-typed/kernel".to_owned(),
      | TYPED_DOMAIN => "crates/actor-typed/domain".to_owned(),
      | TESTKIT_TYPED => "crates/actor-testkit-typed/bundle".to_owned(),
      | REMOTE_KERNEL => "crates/remote/kernel".to_owned(),
      | STREAM_KERNEL => "crates/stream/kernel".to_owned(),
      | STREAM_TESTKIT => "crates/stream-testkit/bundle".to_owned(),
      | STREAM_TYPED => "crates/stream-typed/kernel".to_owned(),
      | other => format!("crates/actor/{other}"),
    }
  }

  fn manifest(&self, package: &str, dependencies: &[&str]) {
    let mut manifest = format!("[package]\nname = '{package}'\nversion = '0.0.0'\nedition = '2021'\n[dependencies]\n");
    let pkg_dir = self.crate_rel_dir(package);
    let pkg_group = pkg_dir.split('/').nth(1).unwrap_or("");
    for dependency in dependencies {
      use std::fmt::Write;
      let dep_dir = self.crate_rel_dir(dependency);
      let rel = if !self.grouped || dep_dir.split('/').nth(1).unwrap_or("") == pkg_group {
        format!("../{}", dep_dir.rsplit('/').next().unwrap())
      } else {
        format!("../../{}", dep_dir.strip_prefix("crates/").unwrap_or(&dep_dir))
      };
      writeln!(manifest, "{dependency} = {{ path = '{rel}' }}").expect("write to string");
    }
    self.write(package, "Cargo.toml", &manifest);
  }

  fn write(&self, package: &str, relative_path: &str, contents: &str) {
    let file = self.root.join(self.crate_rel_dir(package)).join(relative_path);
    fs::create_dir_all(file.parent().expect("fixture file parent")).expect("create fixture directory");
    fs::write(file, contents).expect("write fixture file");
  }

  fn violations(&self) -> Vec<String> {
    self.assert_sources_are_visible();
    violations(&self.root)
  }

  /// An empty violation list only means something when the fixture sources
  /// were read: Cargo's target directory is never scanned, so a fixture that
  /// lands inside it would pass every control vacuously.
  fn assert_sources_are_visible(&self) {
    let project = locate_project_from(&ProjectLocator::from_path(&self.root)).expect("read fixture metadata");
    let files = enumerate_source_files(&project, SourceOptions::new()).expect("enumerate fixture sources");
    let port = format!("{}/src/lib.rs", self.crate_rel_dir(PORT));
    assert!(
      files.iter().any(|file| file.identifier() == port),
      "fixture sources under {} were not scanned (Cargo target directory: {})",
      self.root.display(),
      project.target_directory().display()
    );
  }
}

/// Creates a directory this fixture owns, outside every Cargo target
/// directory: the fixture's own `cargo metadata` inherits the caller's
/// CARGO_TARGET_DIR, and archunit never scans it. `create_dir` refuses an
/// existing path, so the fixture never writes into or removes a tree it did
/// not create.
fn reserve_root(name: &str) -> PathBuf {
  let base = env::temp_dir();
  let mut attempt = 0_u32;
  loop {
    let root = base.join(format!("actor-architecture-{}-{name}-{attempt}", std::process::id()));
    match fs::create_dir(&root) {
      | Ok(()) => return root,
      | Err(error) if error.kind() == io::ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create fixture workspace {}: {error}", root.display()),
    }
  }
}

impl Drop for Fixture {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.root));
  }
}
