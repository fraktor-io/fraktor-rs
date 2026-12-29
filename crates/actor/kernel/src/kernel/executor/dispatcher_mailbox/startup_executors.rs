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

//! Verification of the dispatchers that a system looks up as it starts.

use alloc::string::String;

use fraktor_actor_domain::dispatch::DispatcherRef;
use fraktor_actor_port::DispatcherExecutorFactory;

use super::{
  super::executor_value::SharedTables, default_executor_fallback::executor_factory,
  fallback_settings::settings_outside_the_table,
};
use crate::kernel::{
  actor::{
    deploy::{classify_dispatcher_ref, Deployer},
    dispatch_settings::DispatchSettings,
    setup::{ActorSystemSetup, BootstrapSetup},
  },
  dispatch::{DispatcherKind, Dispatchers, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  sync::Arc,
};

impl SharedTables {
  /// Verifies that something makes the executors of the internal and the default
  /// dispatcher, which a system with a given execution context looks up as it starts
  /// (`Dispatchers.scala:129, 136`).
  ///
  /// A system without a context whose dispatchers have no factory either is driven by
  /// its caller, whichever executors its sections name.
  ///
  /// # Errors
  ///
  /// Returns why one of them cannot be configured (`AbstractDispatcher.scala:426-438`).
  pub(crate) fn verify_startup_executors(setup: &ActorSystemSetup, boundary: &dyn ShardBoundary) -> Result<(), String> {
    if setup.get::<BootstrapSetup>().and_then(BootstrapSetup::default_execution_context).is_none() {
      return Ok(());
    }
    let dispatchers = setup.get::<Dispatchers>().cloned().unwrap_or_default();
    let settings = setup.get::<DispatchSettings>().cloned().unwrap_or_default();
    let deployer = setup.get::<Deployer>().cloned().unwrap_or_default();
    let resolved = |id| {
      let exists = |target: &str| dispatchers.has_dispatcher(target) || deployer.has_pool_dispatcher(target);
      settings.resolve_dispatcher_with_fallback(id, exists).ok().flatten().map_or(id, |(terminal, _)| terminal)
    };
    let default = resolved(DEFAULT_DISPATCHER_ID);
    let has_own = Self::default_registration(&dispatchers, default).is_some()
      || boundary.default_dispatcher_executor_factory().is_some();
    for id in [resolved(INTERNAL_DISPATCHER_ID), default] {
      let is_registered = dispatchers.executor_registrations().iter().any(|registration| registration.id == id);
      let is_configured =
        !matches!(dispatchers.kind_of(id), Some(DispatcherKind::Manual | DispatcherKind::CallingThread));
      if is_registered || !is_configured {
        continue;
      }
      let section =
        dispatchers.resolve_executor_settings(id, default, |id| settings_outside_the_table(&settings, &deployer, id));
      let own = (has_own || builtin_factory(boundary, id).is_some()).then_some(());
      executor_factory(id, &section, own, Some(()))?;
    }
    Ok(())
  }
}

/// Returns the executor factory that `boundary` has for the built-in dispatcher `id`
/// other than the default one, if any.
pub(super) fn builtin_factory(boundary: &dyn ShardBoundary, id: &str) -> Option<Arc<dyn DispatcherExecutorFactory>> {
  match classify_dispatcher_ref(Some(id)) {
    | DispatcherRef::Internal => boundary.internal_dispatcher_executor_factory(),
    | DispatcherRef::BlockingIo => boundary.blocking_io_dispatcher_executor_factory(),
    | _ => None,
  }
}
