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

//! A published plugin reference and the drain protocol of its storage actor.

use core::cell::OnceCell;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  sync::{Arc, LendCell},
};

use super::CallDrainTracker;
use crate::snapshot::PendingCleanupGuards;

/// The holder and the termination hook share this slot, including while the
/// constructor is waiting for its dispatcher. Custom actors leave it empty.
pub(crate) struct PluginStart {
  pub(in crate::extension) actor: ActorRef,
  tracker: LendCell<OnceCell<CallDrainTracker>>,
  failed_saves: Arc<PendingCleanupGuards>,
}

impl PluginStart {
  pub(super) fn new(actor: ActorRef) -> Self {
    Self { actor, tracker: LendCell::new(OnceCell::new()), failed_saves: Arc::new(PendingCleanupGuards::new()) }
  }

  /// The failed saves of a snapshot store. They belong to the plugin and not to one
  /// incarnation of its actor, so the next one cleans up what a restart interrupts.
  pub(crate) fn failed_saves(&self) -> &Arc<PendingCleanupGuards> {
    &self.failed_saves
  }

  pub(super) fn participate(&self, coordinator: &ActorRef) -> CallDrainTracker {
    let tracker = self.tracker.lend().expect("permanent plugin slot");
    tracker.get_or_init(|| CallDrainTracker::new(self.actor.clone(), coordinator.clone())).clone()
  }

  pub(super) fn tracker(&self) -> Option<CallDrainTracker> {
    self.tracker.lend().expect("permanent plugin slot").get().cloned()
  }
}
