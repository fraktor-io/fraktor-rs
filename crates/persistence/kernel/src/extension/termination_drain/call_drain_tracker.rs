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

//! Admission belongs to the plugin identity across actor restarts.

use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  message::Message,
  sync::{Arc, LendCell},
};
use fraktor_persistence_domain::plugin_drain::{PluginDrainAction, PluginDrainState};

use super::{AcceptedCallGuard, DrainAcceptedCalls, DrainAcceptedCallsDone};

/// Detached callbacks may outlive the actor, so the final guard can answer the
/// coordinator directly even after death watch has reported the plugin stopped.
#[derive(Clone)]
pub(crate) struct CallDrainTracker {
  pub(super) plugin: ActorRef,
  coordinator: ActorRef,
  state: Arc<LendCell<RefCell<PluginDrainState>>>,
}

impl CallDrainTracker {
  pub(super) fn new(plugin: ActorRef, coordinator: ActorRef) -> Self {
    Self { plugin, coordinator, state: Arc::new(LendCell::new(RefCell::new(PluginDrainState::new()))) }
  }

  pub(crate) fn accept(&self) -> Option<Arc<AcceptedCallGuard>> {
    let accepted = self.state.lend().expect("permanent tracker").borrow_mut().accept();
    accepted.then(|| Arc::new(AcceptedCallGuard(self.clone())))
  }

  pub(crate) fn handle_marker(&self, message: &Message) -> bool {
    if !message.is::<DrainAcceptedCalls>() {
      return false;
    }
    self.drain();
    true
  }

  pub(super) fn drain(&self) {
    let action = self.state.lend().expect("permanent tracker").borrow_mut().request_drain();
    self.notify(action);
  }

  pub(super) fn finish(&self) {
    let action = self.state.lend().expect("permanent tracker").borrow_mut().finish();
    self.notify(action);
  }

  fn notify(&self, action: PluginDrainAction) {
    if action == PluginDrainAction::ReplyDone {
      self.coordinator.tell(DrainAcceptedCallsDone, self.plugin.clone());
    }
  }
}
