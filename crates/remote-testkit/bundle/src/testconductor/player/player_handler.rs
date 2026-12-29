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

use std::sync::{
  atomic::{AtomicU32, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  actor_system::WeakActorSystem,
  scheduler::{FnSchedulerTask, SchedulerTask, TaskExecutor},
};

use super::ConnectionFailure;
use crate::testconductor::{
  conductor::CreateServerFsm,
  network::{NodeKey, SimulatedNetwork},
  TestConductorSettings,
};

/// Looks for the controller again and again (`Player.scala:325-379`).
pub(super) struct PlayerHandler {
  pub(super) system: WeakActorSystem,
  pub(super) dispatcher: Arc<dyn TaskExecutor>,
  pub(super) network: SimulatedNetwork,
  pub(super) controller: NodeKey,
  pub(super) client: ActorRef,
  pub(super) settings: TestConductorSettings,
  pub(super) reconnects: AtomicU32,
}

impl PlayerHandler {
  /// Asks the controller for a connection, and tries again after a while if there is none.
  pub(super) fn connect(self: Arc<Self>) {
    if let Some(controller) = self.network.controller(&self.controller) {
      controller.tell(CreateServerFsm { client: self.client.clone() }, controller.no_sender());
      return;
    }
    let is_over = self.reconnects.try_update(Ordering::AcqRel, Ordering::Acquire, |left| left.checked_sub(1)).is_err();
    if is_over {
      self.give_up();
      return;
    }
    let again = Arc::clone(&self);
    let task: Arc<dyn SchedulerTask> = Arc::new(FnSchedulerTask::new(move || Arc::clone(&again).connect()));
    let delay = self.settings.reconnect_backoff();
    if self.system.scheduler().schedule_once(delay, task, Arc::clone(&self.dispatcher)).is_err() {
      self.give_up();
    }
  }

  fn give_up(&self) {
    self.client.tell(ConnectionFailure, self.client.no_sender());
  }
}
