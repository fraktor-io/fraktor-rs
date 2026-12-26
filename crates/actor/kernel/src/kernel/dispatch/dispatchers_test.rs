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

use alloc::{string::ToString, vec, vec::Vec};
use core::time::Duration;

use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};

use super::{Dispatchers, DEFAULT_SHUTDOWN_TIMEOUT};
use crate::kernel::actor::setup::{ActorSystemSetup, Setup};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind};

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
    let settings = table.executor_settings_of(POOL).unwrap_or(ExecutorSettings::empty());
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

fn started_with(setup: ActorSystemSetup) -> Dispatchers {
  setup.with_module_dispatchers().get::<Dispatchers>().cloned().expect("the dispatchers of the system")
}

#[test]
fn a_system_without_dispatchers_of_its_own_takes_those_of_its_modules() {
  let started = started_with(ActorSystemSetup::empty().and(Module));
  assert_eq!(started, Module.default_dispatchers().expect("the module has dispatchers"));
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
  assert_eq!(started.executor_settings_of(POOL), Some(pool));
  assert_eq!(started.shutdown_timeout_of(POOL), Duration::from_secs(7));
}

#[test]
fn the_shutdown_timeout_of_the_application_goes_ahead() {
  let own = Dispatchers::with_defaults().with_shutdown_timeout(POOL, Duration::from_secs(3));
  let started = started_with(ActorSystemSetup::empty().and(own).and(Module));
  assert_eq!(started.shutdown_timeout_of(POOL), Duration::from_secs(3));
  assert_eq!(started.kind_of(POOL), Some(DispatcherKind::ForkJoin));
}

/// Every pair of a definition of the application and one of the module: each setting comes from the first of the
/// two that gives it, as `Config.withFallback` has it.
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
