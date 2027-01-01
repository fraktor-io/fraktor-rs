// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Values of the user inside one setup of the kernel that panic as the setup lets go of them (#4028).
//! A second panic while the first one unwinds would abort the process. So every case runs in a child
//! process of this binary, whose end is part of the check.
//!
//! Pekko keeps these values in the fields of an immutable setup and leaves them to the garbage
//! collector (`actor/ActorSystem.scala:154-176`, `serialization/SerializationSetup.scala:45-46`). So
//! neither the end of a setup nor a new value in the place of another can fail there.

use std::env;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::process::Command;
use std::sync::Arc;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{CustomRouterRegistry, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, ProviderSelection};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::CustomRouterConfig;
use fraktor_actor_kernel::kernel::serialization::setup::SerializationSetup;
use fraktor_actor_kernel::kernel::serialization::NullSerializer;

mod support {
  mod panicking_value;

  pub(super) use panicking_value::{Drops, PanickingValue};
}

use support::{Drops, PanickingValue};

const IN_CHILD: &str = "FRAKTOR_SETUP_FIELDS_DROP_CHILD";
const POOL: &str = "pool-dispatcher";
const CALLER: &str = "caller-dispatcher";

/// The panic of the user, which a drop must not hide.
#[derive(Debug, PartialEq)]
struct OwnPanic;

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Checks that each of `numbers` was dropped once, and nothing else, and that somebody caught its panic.
#[track_caller]
fn assert_dropped(drops: &Drops, numbers: &[usize]) {
  assert_eq!(drops.after(numbers.len()), numbers, "each of these values goes once, and no other one");
}

/// Drops what `make` makes of the values 1 and 2: unused, and behind a panic of its owner.
fn both_values_go<S>(name: &str, make: fn(&Drops) -> S) {
  in_a_child_process(name, || {
    let drops = Drops::default();
    let made = make(&drops);
    assert_dropped(&drops, &[]);
    drop(made);
    assert_dropped(&drops, &[1, 2]);

    let drops = Drops::default();
    let made = make(&drops);
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      let _made = made;
      panic_any(OwnPanic);
    }));
    assert_eq!(outcome.expect_err("the owner has panicked").downcast_ref::<OwnPanic>(), Some(&OwnPanic));
    assert_dropped(&drops, &[1, 2]);
  });
}

/// Starts a system with the setup that `make` makes of the values 1 and 2, and drops the system.
fn both_values_go_with_a_system<S: Setup>(name: &str, make: fn(&Drops) -> S) {
  in_a_child_process(name, || {
    let drops = Drops::default();
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(make(&drops));
    let system = ActorSystem::with_setup("SetupFieldsDrop", Arc::new(ChannelBoundary::new()), setup);
    assert_dropped(&drops, &[]);
    drop(system);
    assert_dropped(&drops, &[1, 2]);
  });
}

/// Lets `change` call a builder method of what `make` makes of the values 1 and 2. The caller gets the
/// new setup, `replaced` are the values that have gone by then, and the others up to `last` go with the
/// setup.
fn a_builder_replaces<S>(
  name: &str,
  make: fn(&Drops) -> S,
  change: fn(S, &Drops) -> S,
  replaced: &[usize],
  last: usize,
) {
  in_a_child_process(name, || {
    let drops = Drops::default();
    let made = make(&drops);
    let changed = catch_unwind(AssertUnwindSafe(|| change(made, &drops)));
    let changed = changed.unwrap_or_else(|_| panic!("the drop of an old value fails the caller"));
    assert_dropped(&drops, replaced);
    drop(changed);
    assert_dropped(&drops, &(1..=last).collect::<Vec<_>>());
  });
}

fn value(number: usize, drops: &Drops) -> Arc<PanickingValue> {
  Arc::new(PanickingValue::new(number, drops))
}

/// A `BootstrapSetup` with an execution context and the factory of a provider.
fn bootstrap(drops: &Drops) -> BootstrapSetup {
  BootstrapSetup::new()
    .with_default_execution_context(value(1, drops))
    .with_actor_ref_provider_factory(ProviderSelection::Local, value(2, drops))
}

#[test]
fn bootstrap_setup_drops_both_values() {
  both_values_go("bootstrap_setup_drops_both_values", bootstrap);
}

#[test]
fn bootstrap_setup_drops_both_values_with_a_system() {
  both_values_go_with_a_system("bootstrap_setup_drops_both_values_with_a_system", bootstrap);
}

#[test]
fn bootstrap_setup_replaces_its_execution_context() {
  a_builder_replaces(
    "bootstrap_setup_replaces_its_execution_context",
    bootstrap,
    |setup, drops| setup.with_default_execution_context(value(3, drops)),
    &[1],
    3,
  );
}

#[test]
fn bootstrap_setup_replaces_its_provider_factory() {
  a_builder_replaces(
    "bootstrap_setup_replaces_its_provider_factory",
    bootstrap,
    |setup, drops| setup.with_actor_ref_provider_factory(ProviderSelection::Remote, value(3, drops)),
    &[2],
    3,
  );
}

#[test]
fn bootstrap_setup_selects_another_provider() {
  a_builder_replaces(
    "bootstrap_setup_selects_another_provider",
    bootstrap,
    |setup, _| setup.with_actor_ref_provider(ProviderSelection::Remote),
    &[2],
    2,
  );
}

/// The prerequisites of the dispatchers with a factory of signals and one of locks.
fn prerequisites(drops: &Drops) -> DispatcherPrerequisites {
  DispatcherPrerequisites::new(value(1, drops)).with_lock_factory(value(2, drops))
}

#[test]
fn dispatcher_prerequisites_drop_both_values() {
  both_values_go("dispatcher_prerequisites_drop_both_values", prerequisites);
}

#[test]
fn dispatcher_prerequisites_drop_both_values_with_a_system() {
  both_values_go_with_a_system("dispatcher_prerequisites_drop_both_values_with_a_system", prerequisites);
}

#[test]
fn dispatcher_prerequisites_replace_their_lock_factory() {
  a_builder_replaces(
    "dispatcher_prerequisites_replace_their_lock_factory",
    prerequisites,
    |setup, drops| setup.with_lock_factory(value(3, drops)),
    &[2],
    3,
  );
}

/// A `SerializationSetup` whose function owns the value `number`.
fn creator(number: usize, drops: &Drops) -> SerializationSetup {
  let value = PanickingValue::new(number, drops);
  SerializationSetup::new(move |_| {
    PanickingValue::stay(&value);
    Vec::new()
  })
}

/// Adds the factory of a serializer, which owns the value `number`.
fn named(setup: SerializationSetup, number: usize, drops: &Drops) -> SerializationSetup {
  let value = PanickingValue::new(number, drops);
  setup.with_named_factory("serializer", move |_| {
    PanickingValue::stay(&value);
    Arc::new(NullSerializer)
  })
}

fn serialization(drops: &Drops) -> SerializationSetup {
  named(creator(1, drops), 2, drops)
}

#[test]
fn serialization_setup_drops_both_values() {
  both_values_go("serialization_setup_drops_both_values", serialization);
}

#[test]
fn serialization_setup_drops_both_values_with_a_system() {
  both_values_go_with_a_system("serialization_setup_drops_both_values_with_a_system", serialization);
}

#[test]
fn serialization_setup_drops_both_functions_that_it_combines() {
  both_values_go("serialization_setup_drops_both_functions_that_it_combines", |drops| {
    creator(1, drops).then(creator(2, drops))
  });
}

#[test]
fn serialization_setup_replaces_a_named_factory() {
  a_builder_replaces(
    "serialization_setup_replaces_a_named_factory",
    serialization,
    |setup, drops| named(setup, 3, drops),
    &[2],
    3,
  );
}

#[test]
fn serialization_setup_takes_the_named_factory_of_a_later_one() {
  a_builder_replaces(
    "serialization_setup_takes_the_named_factory_of_a_later_one",
    serialization,
    |setup, drops| setup.then(named(creator(3, drops), 4, drops)),
    &[2],
    4,
  );
}

/// A table with a pool dispatcher, whose registration holds an executor factory and an interceptor.
fn intercepted_pool(drops: &Drops) -> Dispatchers {
  let throughput = Throughput::new(1);
  Dispatchers::with_defaults().with_executor(POOL, value(1, drops), throughput).with_interceptor(POOL, value(2, drops))
}

/// A table with two pool dispatchers, each with an executor factory.
fn two_pools(drops: &Drops) -> Dispatchers {
  let (shared, pinned) = (value(1, drops), value(2, drops));
  Dispatchers::with_defaults().with_executor(POOL, shared, Throughput::new(1)).with_pinned("pinned-dispatcher", pinned)
}

/// A table with the calling-thread dispatchers `ids`.
fn calling_thread(ids: &[&str]) -> Dispatchers {
  let config = |id: &&str| DispatcherConfig { id: id.to_string(), kind: DispatcherKind::CallingThread };
  Dispatchers::new(ids.iter().map(config).collect())
}

/// A table with two calling-thread dispatchers, each with an interceptor.
fn two_callers(drops: &Drops) -> Dispatchers {
  calling_thread(&[CALLER, "other-dispatcher"])
    .with_interceptor(CALLER, value(1, drops))
    .with_interceptor("other-dispatcher", value(2, drops))
}

#[test]
fn dispatchers_drop_the_factory_and_the_interceptor_of_a_pool() {
  both_values_go("dispatchers_drop_the_factory_and_the_interceptor_of_a_pool", intercepted_pool);
}

#[test]
fn dispatchers_drop_the_factory_and_the_interceptor_of_a_pool_with_a_system() {
  let name = "dispatchers_drop_the_factory_and_the_interceptor_of_a_pool_with_a_system";
  both_values_go_with_a_system(name, intercepted_pool);
}

#[test]
fn dispatchers_drop_the_factories_of_two_pools() {
  both_values_go("dispatchers_drop_the_factories_of_two_pools", two_pools);
}

#[test]
fn dispatchers_drop_the_factories_of_two_pools_with_a_system() {
  both_values_go_with_a_system("dispatchers_drop_the_factories_of_two_pools_with_a_system", two_pools);
}

#[test]
fn dispatchers_drop_the_interceptors_of_two_callers() {
  both_values_go("dispatchers_drop_the_interceptors_of_two_callers", two_callers);
}

#[test]
fn dispatchers_drop_the_interceptors_of_two_callers_with_a_system() {
  both_values_go_with_a_system("dispatchers_drop_the_interceptors_of_two_callers_with_a_system", two_callers);
}

#[test]
fn dispatchers_register_the_executor_of_a_pool_again() {
  a_builder_replaces(
    "dispatchers_register_the_executor_of_a_pool_again",
    intercepted_pool,
    |setup, drops| setup.with_executor(POOL, value(3, drops), Throughput::new(1)),
    &[1, 2],
    3,
  );
}

#[test]
fn dispatchers_replace_the_interceptor_of_a_pool() {
  a_builder_replaces(
    "dispatchers_replace_the_interceptor_of_a_pool",
    intercepted_pool,
    |setup, drops| setup.with_interceptor(POOL, value(3, drops)),
    &[2],
    3,
  );
}

#[test]
fn dispatchers_replace_the_interceptor_of_a_caller() {
  a_builder_replaces(
    "dispatchers_replace_the_interceptor_of_a_caller",
    two_callers,
    |setup, drops| setup.with_interceptor(CALLER, value(3, drops)),
    &[1],
    3,
  );
}

#[test]
fn dispatchers_register_an_executor_for_a_caller() {
  a_builder_replaces(
    "dispatchers_register_an_executor_for_a_caller",
    two_callers,
    |setup, drops| setup.with_executor(CALLER, value(3, drops), Throughput::new(1)),
    &[1],
    3,
  );
}

#[test]
fn dispatchers_refuse_the_interceptor_of_an_unknown_dispatcher() {
  a_builder_replaces(
    "dispatchers_refuse_the_interceptor_of_an_unknown_dispatcher",
    intercepted_pool,
    |setup, drops| setup.with_interceptor("unknown-dispatcher", value(3, drops)),
    &[3],
    3,
  );
}

/// Adds the factory of the router `name`, which owns the value `number`.
fn router(registry: CustomRouterRegistry, name: &str, number: usize, drops: &Drops) -> CustomRouterRegistry {
  let value = PanickingValue::new(number, drops);
  registry.with_router(name, move |_: &DeploymentSection| -> Result<Arc<dyn CustomRouterConfig>, ActorError> {
    PanickingValue::stay(&value);
    Err(ActorError::message("no router"))
  })
}

fn routers(drops: &Drops) -> CustomRouterRegistry {
  router(router(CustomRouterRegistry::new(), "one", 1, drops), "two", 2, drops)
}

#[test]
fn custom_router_registry_drops_both_values() {
  both_values_go("custom_router_registry_drops_both_values", routers);
}

#[test]
fn custom_router_registry_replaces_a_factory() {
  a_builder_replaces(
    "custom_router_registry_replaces_a_factory",
    routers,
    |registry, drops| router(registry, "one", 3, drops),
    &[1],
    3,
  );
}

/// A logger that takes no event.
struct Silent;

impl Actor for Silent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A logger whose description owns the value `number`.
fn logger(number: usize, drops: &Drops) -> LoggerSpec {
  let value = PanickingValue::new(number, drops);
  let props = Props::new(move || {
    PanickingValue::stay(&value);
    Silent
  });
  LoggerSpec::new("Silent", props)
}

fn loggers(drops: &Drops) -> LoggersSetup {
  LoggersSetup::defaults().with_loggers(vec![logger(1, drops), logger(2, drops)])
}

#[test]
fn loggers_setup_drops_both_values() {
  both_values_go("loggers_setup_drops_both_values", loggers);
}

#[test]
fn loggers_setup_replaces_its_loggers() {
  a_builder_replaces(
    "loggers_setup_replaces_its_loggers",
    loggers,
    |setup, drops| setup.with_loggers(vec![logger(3, drops)]),
    &[1, 2],
    3,
  );
}
