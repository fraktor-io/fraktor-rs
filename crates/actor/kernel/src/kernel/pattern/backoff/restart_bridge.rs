// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Shared state between [`BackoffOnRestartSupervisor`](super::BackoffOnRestartSupervisor)
//! and its supervision decider.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

struct BridgeState {
  restart_count: u32,
  waiting_child: Option<ActorRef>,
  self_ref: Option<ActorRef>,
  system: Option<WeakActorSystem>,
  dispatcher: Option<Arc<dyn TaskExecutor>>,
}

/// Lock-guarded bridge between `BackoffOnRestartSupervisor` and its
/// `SupervisorStrategy` decider.
pub(crate) struct BackoffRestartBridge {
  state: LockCell<BridgeState>,
}

impl BackoffRestartBridge {
  pub(crate) fn new() -> Self {
    Self {
      state: LockCell::new(
        SpinLockFactory.new_lock(),
        "BackoffRestartBridge::state",
        BridgeState { restart_count: 0, waiting_child: None, self_ref: None, system: None, dispatcher: None },
      ),
    }
  }

  pub(crate) fn bind_context(&self, self_ref: ActorRef, system: WeakActorSystem, dispatcher: Arc<dyn TaskExecutor>) {
    let (old_ref, old_sys, old_disp) = self.state.with(|state| {
      (state.self_ref.replace(self_ref), state.system.replace(system), state.dispatcher.replace(dispatcher))
    });
    drop(old_ref);
    drop(old_sys);
    drop(old_disp);
  }

  pub(crate) fn set_restart_count(&self, count: u32) {
    self.state.with(|state| {
      state.restart_count = count;
    });
  }

  pub(crate) fn is_waiting_for_child(&self) -> bool {
    self.state.with(|state| state.waiting_child.is_some())
  }

  pub(crate) fn take_waiting_if_matches(&self, target: &ActorRef) -> bool {
    let taken =
      self.state.with(
        |state| {
          if state.waiting_child.as_ref() == Some(target) {
            state.waiting_child.take()
          } else {
            None
          }
        },
      );
    let matched = taken.is_some();
    drop(taken);
    matched
  }

  pub(crate) fn on_restart_decision(
    &self,
    child_ref: &ActorRef,
    max_nr_of_retries: Option<u32>,
    has_within_time_range: bool,
  ) -> Option<(WeakActorSystem, ActorRef, Arc<dyn TaskExecutor>, u32)> {
    let child_clone = child_ref.clone();
    let (old_waiting, unused_child, schedule_reset) = self.state.with(|state| {
      let next_restart_count = state.restart_count.saturating_add(1);
      let schedule_reset = if has_within_time_range && state.restart_count == 0 {
        match (&state.system, &state.self_ref, &state.dispatcher) {
          | (Some(system), Some(self_ref), Some(dispatcher)) => {
            Some((system.clone(), self_ref.clone(), Arc::clone(dispatcher), next_restart_count))
          },
          | _ => None,
        }
      } else {
        None
      };
      let exceeded = max_nr_of_retries.is_some_and(|max| next_restart_count > max);
      let (old_waiting, unused_child) = if exceeded {
        (state.waiting_child.take(), Some(child_clone))
      } else {
        (state.waiting_child.replace(child_clone), None)
      };
      (old_waiting, unused_child, schedule_reset)
    });
    drop(old_waiting);
    drop(unused_child);
    schedule_reset
  }
}
