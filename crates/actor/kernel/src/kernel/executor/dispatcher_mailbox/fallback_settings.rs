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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The settings that a configured dispatcher takes from the default dispatcher.

use fraktor_actor_domain::dispatch::{DispatcherLookupVerdict, DispatcherRef};
use fraktor_actor_port::executor::ExecutorSettings;

use super::{
  super::executor_value::{ExecutorState, SharedTables, MANUAL_THROUGHPUT},
  DispatcherLookup,
};
use crate::kernel::{
  actor::{
    deploy::{classify_dispatcher_ref, Deployer},
    dispatch_settings::DispatchSettings,
  },
  dispatch::{DispatcherKind, Throughput, ThroughputDeadline},
};

impl SharedTables {
  /// Returns the built-in default throughput for Pekko's built-in
  /// `internal-dispatcher` (5) and `default-blocking-io-dispatcher` (1)
  /// (`reference.conf:643-676`).
  pub(super) fn builtin_default_throughput(terminal: &str) -> Option<Throughput> {
    match classify_dispatcher_ref(Some(terminal)) {
      | d @ (DispatcherRef::Internal | DispatcherRef::BlockingIo) => match DispatcherLookupVerdict::verify(d, false) {
        | DispatcherLookupVerdict::Configured(throughput) => Some(Throughput::new(throughput)),
        | DispatcherLookupVerdict::NotConfigured => None,
      },
      | _ => None,
    }
  }

  /// Returns whether a dispatcher of `kind` inherits the system's shared
  /// default executor fallback. `Manual`, `CallingThread`, and `Pinned`
  /// dispatchers never fall back to a shared pool.
  pub(super) fn inherits_default_executor(kind: Option<DispatcherKind>) -> bool {
    !matches!(kind, Some(DispatcherKind::Manual | DispatcherKind::CallingThread | DispatcherKind::Pinned))
  }
}

pub(super) fn fallback_settings(
  tables: &SharedTables,
  state: &ExecutorState,
  terminal: &str,
  kind: Option<DispatcherKind>,
) -> (Throughput, Option<ExecutorSettings>) {
  if !SharedTables::inherits_default_executor(kind) {
    return (Throughput::new(MANUAL_THROUGHPUT), None);
  }
  state.dispatchers.resolve_fallback_settings(
    terminal,
    resolved_default_id(tables, state),
    SharedTables::builtin_default_throughput(terminal),
    state.default_executor_factory.as_ref().map(|fallback| fallback.throughput.messages()),
    MANUAL_THROUGHPUT,
    |id| configured_settings(tables, state, id),
  )
}

/// Returns the section of the dispatcher `terminal`, whose executor it names even
/// when only `reference.conf` does (`Dispatchers.scala:218-232`).
pub(super) fn dispatcher_section(tables: &SharedTables, state: &ExecutorState, terminal: &str) -> ExecutorSettings {
  let default = resolved_default_id(tables, state);
  state.dispatchers.resolve_executor_settings(terminal, default, |id| configured_settings(tables, state, id))
}

pub(super) fn resolve_attempt_teamwork(tables: &SharedTables, state: &ExecutorState, terminal: &str) -> bool {
  state
    .dispatchers
    .resolve_attempt_teamwork(terminal, resolved_default_id(tables, state), |id| configured_settings(tables, state, id))
}

/// Returns the `throughput-deadline-time` of the shared dispatcher `terminal`.
/// A pinned dispatcher never has one, whatever its settings say
/// (`PinnedDispatcher.scala:38`).
pub(in super::super) fn resolve_throughput_deadline(
  tables: &SharedTables,
  state: &ExecutorState,
  terminal: &str,
) -> Option<ThroughputDeadline> {
  if !SharedTables::inherits_default_executor(state.dispatchers.kind_of(terminal)) {
    return None;
  }
  let default = resolved_default_id(tables, state);
  state.dispatchers.resolve_throughput_deadline(terminal, default, |id| configured_settings(tables, state, id))
}

fn resolved_default_id<'a>(tables: &SharedTables, state: &'a ExecutorState) -> &'a str {
  let configured = state.dispatchers.default_id();
  match tables.resolve_dispatcher_id_in(state, configured) {
    | DispatcherLookup::Configured(dispatcher) => dispatcher.id,
    | _ => configured,
  }
}

/// Returns the settings that `DispatchSettings` and the deployment give `id`.
pub(super) fn configured_settings(tables: &SharedTables, state: &ExecutorState, id: &str) -> Option<ExecutorSettings> {
  settings_outside_the_table(&state.dispatch_settings, &tables.deployer, id)
}

/// Returns the settings that `settings` and the deployments of `deployer` give `id`.
pub(super) fn settings_outside_the_table(
  settings: &DispatchSettings,
  deployer: &Deployer,
  id: &str,
) -> Option<ExecutorSettings> {
  [settings.dispatcher_executor_settings(id), deployer.pool_dispatcher_settings(id)]
    .into_iter()
    .flatten()
    .reduce(ExecutorSettings::with_fallback)
}
