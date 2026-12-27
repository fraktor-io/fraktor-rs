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

//! Register each spawned plugin before the holder publishes its reference.
//! Looking up adapters alone creates no registry entry.

use alloc::{string::ToString, vec::Vec};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::WeakActorSystem, extension::ExtensionError,
    system_guardian::RegisterTerminationHook, Props,
  },
  sync::{Arc, LendCell},
};

use super::{CallDrainTracker, DrainCoordinator, PluginStart, UNBOUNDED_MAILBOX};

pub(super) type Started = Arc<LendCell<RefCell<Option<Vec<Arc<PluginStart>>>>>>;

pub(in crate::extension) struct PluginRegistry {
  coordinator: ActorRef,
  started: Started,
}

impl PluginRegistry {
  pub(in crate::extension) fn install(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    let started = Arc::new(LendCell::new(RefCell::new(Some(Vec::new()))));
    let plugins = Arc::clone(&started);
    let props = Props::new(move || DrainCoordinator::new(Arc::clone(&plugins))).with_mailbox(UNBOUNDED_MAILBOX);
    let coordinator = system
      .system_actor_of(props, "persistence-termination-hook")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    let guardian = system.resolve_actor_ref(&coordinator.path().parent());
    guardian.tell(RegisterTerminationHook, coordinator.clone());
    Ok(Self { coordinator, started })
  }

  pub(in crate::extension) fn closed(&self) -> bool {
    self.started.lend().expect("permanent registry").borrow().is_none()
  }

  pub(in crate::extension) fn register(&self, actor: ActorRef) -> Result<Arc<PluginStart>, ExtensionError> {
    let started = self.started.lend().expect("permanent registry");
    let mut entries = started.borrow_mut();
    let plugins = entries.as_mut().ok_or_else(|| ExtensionError::new("PluginShutdown", "plugin admission closed"))?;
    let slot = Arc::new(PluginStart::new(actor));
    plugins.push(Arc::clone(&slot));
    Ok(slot)
  }

  pub(in crate::extension) fn participate(&self, slot: &PluginStart) -> CallDrainTracker {
    slot.participate(&self.coordinator)
  }
}
