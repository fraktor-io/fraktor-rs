// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the fallback of [`Dispatchers`](super::Dispatchers) to the dispatchers of a module.

use alloc::{boxed::Box, string::ToString, vec, vec::Vec};
use core::time::Duration;

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutor, DispatcherExecutorFactory,
};

use super::{Dispatchers, DEFAULT_DISPATCHER_ID, DEFAULT_SHUTDOWN_TIMEOUT};
use crate::kernel::actor::setup::{ActorSystemSetup, Setup};
use crate::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, MessageDispatcherInterceptor, Throughput, ThroughputDeadline,
};
use crate::kernel::sync::Arc;

const PINNED: &str = "module.pinned";
const POOL: &str = "module.pool";

#[derive(Debug)]
struct Module;

impl Setup for Module {
  fn default_dispatchers(&self) -> Option<Dispatchers> {
    let settings = ExecutorSettings::empty().with_parallelism_min(2).with_parallelism_max(8);
    Some(
      Dispatchers::new(vec![config(PINNED, DispatcherKind::Pinned), config(POOL, DispatcherKind::ForkJoin)])
        .with_executor_settings(POOL, settings)
        .with_shutdown_timeout(POOL, Duration::from_secs(7)),
    )
  }
}

#[derive(Debug)]
struct Plain;

impl Setup for Plain {}

struct UnusedFactory;

impl DispatcherExecutorFactory for UnusedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    panic!("[{name}]: a merge of tables makes no executor")
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct Unheard;

impl MessageDispatcherInterceptor for Unheard {}

fn factory() -> Arc<dyn DispatcherExecutorFactory> {
  Arc::from(Box::new(UnusedFactory) as Box<dyn DispatcherExecutorFactory>)
}

fn interceptor() -> Arc<dyn MessageDispatcherInterceptor> {
  Arc::from(Box::new(Unheard) as Box<dyn MessageDispatcherInterceptor>)
}

/// The settings that one table gives the dispatcher [`POOL`].
#[derive(Debug, PartialEq)]
struct Section {
  kind: Option<DispatcherKind>,
  min: Option<usize>,
  max: Option<usize>,
  timeout: Option<Duration>,
}

impl Section {
  fn table(&self) -> Dispatchers {
    let mut table = Dispatchers::new(self.kind.map(|kind| config(POOL, kind)).into_iter().collect());
    if self.min.is_some() || self.max.is_some() {
      let mut settings = ExecutorSettings::empty();
      settings.parallelism_min = self.min;
      settings.parallelism_max = self.max;
      table = table.with_executor_settings(POOL, settings);
    }
    if let Some(timeout) = self.timeout {
      table = table.with_shutdown_timeout(POOL, timeout);
    }
    table
  }

  /// Reads what `table` holds, with the kind of `self` when `table` has it only by implication.
  fn read_from(&self, table: &Dispatchers) -> Self {
    let settings = pool_settings(table, None).unwrap_or(ExecutorSettings::empty());
    let has_timeout = self.timeout.is_some() || table.shutdown_timeout_of(POOL) != DEFAULT_SHUTDOWN_TIMEOUT;
    Self {
      kind: self.kind.and_then(|_| table.kind_of(POOL)),
      min: settings.parallelism_min,
      max: settings.parallelism_max,
      timeout: has_timeout.then(|| table.shutdown_timeout_of(POOL)),
    }
  }
}

fn config(id: &str, kind: DispatcherKind) -> DispatcherConfig {
  DispatcherConfig { id: id.to_string(), kind }
}

/// The settings that `table` resolves for [`POOL`], where `DispatchSettings` gives it `configured`.
fn pool_settings(table: &Dispatchers, configured: Option<ExecutorSettings>) -> Option<ExecutorSettings> {
  table.own_and_default_settings(POOL, DEFAULT_DISPATCHER_ID, |id| configured.filter(|_| id == POOL)).0
}

fn started_with(setup: ActorSystemSetup) -> Dispatchers {
  setup.with_module_dispatchers().get::<Dispatchers>().cloned().expect("the dispatchers of the system")
}

#[test]
fn a_system_without_dispatchers_of_its_own_takes_those_of_its_modules() {
  let started = started_with(ActorSystemSetup::empty().and(Module));
  let module = Module.default_dispatchers().expect("the module has dispatchers");
  for id in [PINNED, POOL] {
    assert_eq!(started.kind_of(id), module.kind_of(id));
    assert_eq!(started.shutdown_timeout_of(id), module.shutdown_timeout_of(id));
  }
  assert_eq!(pool_settings(&started, None), pool_settings(&module, None));
}

#[test]
fn setups_that_bring_no_dispatchers_add_no_table() {
  assert!(ActorSystemSetup::empty().and(Plain).with_module_dispatchers().get::<Dispatchers>().is_none());
}

#[test]
fn the_kind_that_the_application_gives_goes_ahead() {
  let own = Dispatchers::new(vec![config(PINNED, DispatcherKind::CallingThread)]);
  let started = started_with(ActorSystemSetup::empty().and(own).and(Module));
  assert_eq!(started.kind_of(PINNED), Some(DispatcherKind::CallingThread));
  assert_eq!(started.kind_of(POOL), Some(DispatcherKind::ForkJoin));
}

#[test]
fn settings_of_the_application_go_ahead_one_by_one() {
  let own = Dispatchers::with_defaults()
    .with_executor_settings(PINNED, ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool))
    .with_executor_settings(POOL, ExecutorSettings::empty().with_parallelism_max(4));
  let started = started_with(ActorSystemSetup::empty().and(own).and(Module));
  assert_eq!(started.kind_of(PINNED), Some(DispatcherKind::Pinned), "the application names no kind");
  let pool = ExecutorSettings::empty().with_parallelism_min(2).with_parallelism_max(4);
  assert_eq!(pool_settings(&started, None), Some(pool));
  assert_eq!(started.shutdown_timeout_of(POOL), Duration::from_secs(7));
}

/// An application has two places for the settings of a dispatcher. Both go ahead of every module, and
/// its own table goes ahead of its `DispatchSettings`.
#[test]
fn dispatch_settings_of_the_application_go_ahead_of_every_module() {
  let empty = ExecutorSettings::empty();
  let first = Dispatchers::with_defaults().with_executor_settings(POOL, empty.with_parallelism_max(8));
  let second = Dispatchers::with_defaults()
    .with_executor_settings(POOL, empty.with_parallelism_min(2).with_parallelism_max(9).with_throughput(7));
  let modules = first.with_fallback(&second);
  let configured = Some(empty.with_parallelism_max(3));

  let started = Dispatchers::with_defaults().with_fallback(&modules);
  let merged = empty.with_parallelism_min(2).with_throughput(7);
  assert_eq!(pool_settings(&started, configured), Some(merged.with_parallelism_max(3)));
  assert_eq!(pool_settings(&started, None), Some(merged.with_parallelism_max(8)));

  let own = Dispatchers::with_defaults().with_executor_settings(POOL, empty.with_parallelism_max(4));
  assert_eq!(pool_settings(&own.with_fallback(&modules), configured), Some(merged.with_parallelism_max(4)));
}

#[test]
fn the_shutdown_timeout_of_the_application_goes_ahead() {
  let own = Dispatchers::with_defaults().with_shutdown_timeout(POOL, Duration::from_secs(3));
  let started = started_with(ActorSystemSetup::empty().and(own).and(Module));
  assert_eq!(started.shutdown_timeout_of(POOL), Duration::from_secs(3));
  assert_eq!(started.kind_of(POOL), Some(DispatcherKind::ForkJoin));
}

/// Every pair of a definition of the application and one of the module: each setting comes from the
/// first of the two that gives it, as `Config.withFallback` has it.
#[test]
fn each_setting_comes_from_the_first_table_that_gives_it() {
  let kinds = [None, Some(DispatcherKind::Pinned), Some(DispatcherKind::ForkJoin), Some(DispatcherKind::CallingThread)];
  let sizes = [None, Some(0), Some(3), Some(usize::MAX)];
  let timeouts = [None, Some(Duration::ZERO), Some(Duration::from_secs(5))];
  let mut sections = Vec::new();
  for kind in kinds {
    for min in sizes {
      for max in sizes {
        sections.extend(timeouts.map(|timeout| Section { kind, min, max, timeout }));
      }
    }
  }
  for own in &sections {
    for module in &sections {
      let merged = own.table().with_fallback(&module.table());
      let expected = Section {
        kind: own.kind.or(module.kind),
        min: own.min.or(module.min),
        max: own.max.or(module.max),
        timeout: own.timeout.or(module.timeout),
      };
      assert_eq!(expected.read_from(&merged), expected, "{own:?} over {module:?}");
      assert_eq!(merged.kind_of(POOL), expected.table().kind_of(POOL), "{own:?} over {module:?}");
    }
  }
}

/// Pekko looks a registered configurator up before it reads the configuration
/// (`Dispatchers.scala:159-196`), so what the application only configures leaves the executor of
/// the module in place.
#[test]
fn an_executor_of_the_module_stays_when_the_application_only_configures_the_dispatcher() {
  let made_by_module = factory();
  let module = Dispatchers::with_defaults()
    .with_executor(POOL, Arc::clone(&made_by_module), Throughput::new(9))
    .with_interceptor(POOL, interceptor());
  let settings = ExecutorSettings::empty().with_parallelism_max(4);
  for own in [
    Dispatchers::with_defaults(),
    Dispatchers::new(vec![config(POOL, DispatcherKind::ForkJoin)]),
    Dispatchers::new(vec![config(POOL, DispatcherKind::Pinned)]),
    Dispatchers::with_defaults().with_executor_settings(POOL, settings),
    Dispatchers::with_defaults().with_shutdown_timeout(POOL, Duration::from_secs(3)),
  ] {
    let merged = own.clone().with_fallback(&module);
    let [registration] = merged.executor_registrations() else { panic!("{own:?} loses the executor of the module") };
    assert!(Arc::ptr_eq(registration.factory(), &made_by_module), "{own:?}");
    assert!(registration.interceptor.is_some(), "{own:?} loses the interceptor of the module");
    assert_eq!(registration.throughput, Throughput::new(9), "{own:?}");
    assert_eq!(merged.kind_of(POOL), Some(DispatcherKind::ForkJoin), "{own:?}: the registration gives the kind");
  }
}

#[test]
fn a_pinned_executor_of_the_module_gives_the_dispatcher_its_kind() {
  let module = Dispatchers::with_defaults().with_pinned(POOL, factory());
  let own = Dispatchers::new(vec![config(POOL, DispatcherKind::ForkJoin)]);
  let merged = own.with_fallback(&module);
  assert!(matches!(merged.executor_registrations(), [registration] if registration.pinned));
  assert_eq!(merged.kind_of(POOL), Some(DispatcherKind::Pinned));
}

#[test]
fn an_executor_of_the_application_replaces_the_one_of_the_module() {
  let made_by_application = factory();
  let module = Dispatchers::with_defaults()
    .with_executor_settings(POOL, ExecutorSettings::empty().with_parallelism_max(8))
    .with_pinned(POOL, factory());
  let own = Dispatchers::with_defaults().with_executor(POOL, Arc::clone(&made_by_application), Throughput::new(3));
  let merged = own.with_fallback(&module);
  let [registration] = merged.executor_registrations() else { panic!("one executor for one dispatcher") };
  assert!(Arc::ptr_eq(registration.factory(), &made_by_application));
  assert_eq!(merged.kind_of(POOL), Some(DispatcherKind::ForkJoin));
  assert_eq!(pool_settings(&merged, None), None);
}

/// The definition of the module goes, and its interceptor without an executor goes with it.
#[test]
fn an_executor_of_the_application_lifts_the_refusal_of_an_interceptor_of_the_module() {
  let module = Dispatchers::with_defaults().with_interceptor(POOL, interceptor());
  assert!(Dispatchers::with_defaults().with_fallback(&module).validate_interceptors().is_err());
  let shared = Dispatchers::with_defaults().with_executor(POOL, factory(), Throughput::new(3));
  assert_eq!(shared.with_fallback(&module).validate_interceptors(), Ok(()));
  let pinned = Dispatchers::with_defaults().with_pinned(POOL, factory());
  assert_eq!(pinned.with_fallback(&module).validate_interceptors(), Ok(()));
}

/// The interceptor of the application was never attached, so an executor of the module cannot make
/// up for it.
#[test]
fn an_executor_of_the_module_does_not_lift_the_refusal_of_an_interceptor() {
  let module = Dispatchers::with_defaults().with_executor(POOL, factory(), Throughput::new(3));
  let own = Dispatchers::with_defaults().with_interceptor(POOL, interceptor());
  assert!(own.with_fallback(&module).validate_interceptors().is_err());
  let early = Dispatchers::with_defaults().with_interceptor(POOL, interceptor()).with_executor(
    POOL,
    factory(),
    Throughput::new(3),
  );
  assert!(Dispatchers::with_defaults().with_fallback(&early).validate_interceptors().is_err());
}

/// Returns the calling-thread dispatchers of `table`, and what each reports to.
fn callers(table: &Dispatchers) -> Vec<(&str, Option<Arc<dyn MessageDispatcherInterceptor>>)> {
  table.calling_thread_dispatchers().collect()
}

/// `CallingThreadDispatcherModelSpec.scala:52-64` mixes the interceptor into a dispatcher without an executor.
#[test]
fn a_calling_thread_dispatcher_takes_an_interceptor_without_an_executor() {
  let (first, last) = (interceptor(), interceptor());
  let plain = Dispatchers::new(vec![config(POOL, DispatcherKind::CallingThread)]);
  assert!(matches!(callers(&plain)[..], [(POOL, None)]));

  let table = plain.clone().with_interceptor(POOL, first).with_interceptor(POOL, Arc::clone(&last));
  assert_eq!(table.validate_interceptors(), Ok(()));
  assert!(matches!(&callers(&table)[..], [(POOL, Some(own))] if Arc::ptr_eq(own, &last)), "the last one counts");
  assert_eq!(table, table.clone());
  assert_ne!(table, plain.with_interceptor(POOL, interceptor()));

  let pooled = table.with_executor(POOL, factory(), Throughput::new(3));
  assert!(callers(&pooled).is_empty(), "its actors run on the executor now");
  assert!(pooled.interceptor_of(POOL).is_none(), "the registration drops the interceptor");

  let pooled = pooled.with_interceptor(POOL, Arc::clone(&last));
  assert_eq!(pooled.validate_interceptors(), Ok(()));
  let [registration] = pooled.executor_registrations() else { panic!("expected one shared executor") };
  assert!(registration.interceptor.as_ref().is_some_and(|own| Arc::ptr_eq(own, &last)));
  assert!(callers(&pooled).is_empty());

  let pinned = pooled.with_pinned(POOL, factory()).with_interceptor(POOL, last);
  assert!(pinned.validate_interceptors().is_err());
  assert!(pinned.interceptor_of(POOL).is_none());
}

#[test]
fn an_interceptor_of_a_module_falls_back_with_its_calling_thread_dispatcher() {
  let (of_module, of_application) = (interceptor(), interceptor());
  let calling = || Dispatchers::new(vec![config(POOL, DispatcherKind::CallingThread)]);
  let module = calling().with_interceptor(POOL, Arc::clone(&of_module));
  let reports_to = |own: Dispatchers| {
    let merged = own.with_fallback(&module);
    assert_eq!(merged.validate_interceptors(), Ok(()));
    merged.interceptor_of(POOL)
  };
  for own in [Dispatchers::with_defaults(), calling()] {
    assert!(reports_to(own).is_some_and(|taken| Arc::ptr_eq(&taken, &of_module)));
  }
  let own = calling().with_interceptor(POOL, Arc::clone(&of_application));
  assert!(reports_to(own).is_some_and(|taken| Arc::ptr_eq(&taken, &of_application)));
  let pooled = Dispatchers::with_defaults().with_executor(POOL, factory(), Throughput::new(3));
  assert!(reports_to(pooled).is_none());

  // The application makes another kind of it, which has no executor to report on.
  let forked = Dispatchers::new(vec![config(POOL, DispatcherKind::ForkJoin)]);
  assert!(forked.with_fallback(&module).validate_interceptors().is_err());
}

/// `Dispatchers.scala:218-232`: the section of a dispatcher falls back to the one of the default dispatcher.
#[test]
fn a_dispatcher_takes_the_throughput_deadline_of_the_default_one_unless_it_gives_its_own() {
  let time = |millis| ExecutorSettings::empty().with_throughput_deadline_time(Duration::from_millis(millis));
  let deadline = |millis| ThroughputDeadline::new(Duration::from_millis(millis));
  let throughput = ExecutorSettings::empty().with_throughput(3);

  for (own, default, expected) in [
    (None, None, None),
    (Some(throughput), None, None),
    (None, Some(time(20)), deadline(20)),
    (Some(throughput), Some(time(20)), deadline(20)),
    (Some(time(10)), Some(time(20)), deadline(10)),
    (Some(time(0)), Some(time(20)), None),
  ] {
    for has_executor in [false, true] {
      let mut table = Dispatchers::with_defaults();
      if has_executor {
        table = table.with_executor(POOL, factory(), Throughput::new(2));
      }
      for (id, settings) in [(POOL, own), (DEFAULT_DISPATCHER_ID, default)] {
        if let Some(settings) = settings {
          table = table.with_executor_settings(id, settings);
        }
      }
      let found = table.resolve_throughput_deadline(POOL, DEFAULT_DISPATCHER_ID, |_| None);
      assert_eq!(found, expected, "own {own:?}, default {default:?}, executor {has_executor}");
    }
  }
}
