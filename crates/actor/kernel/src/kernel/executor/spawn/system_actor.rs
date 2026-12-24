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

//! Creation of system actors below `/system` for [`SharedTables`].

use super::{
  super::{
    executor_value::{SharedTables, TERMINATED_MESSAGE},
    guardian::Guardian,
  },
  SpawnOrigin,
};
use crate::kernel::{
  actor::{actor_ref::ActorRef, error::ActorCreationError, supervision::SupervisorStrategy, Props},
  dispatch::INTERNAL_DISPATCHER_ID,
  event::{event_stream_unsubscriber::EventStreamUnsubscriber, EventStreamBusWeak},
  execution_host::resume_panic,
  sync::Arc,
};

impl SharedTables {
  /// Starts a named actor below `/system`, as `systemActorOf` attaches a
  /// child to the system guardian (`ActorSystem.scala:941-942`). The system
  /// guardian supervises it with the default strategy, as Pekko's
  /// `systemGuardianStrategy` does (`ActorRefProvider.scala:539`).
  pub(crate) fn try_spawn_system_actor(&self, props: Props, name: &str) -> Result<ActorRef, ActorCreationError> {
    let system_guardian = self.system_guardian.clone();
    self.try_spawn_child_from_weak(&system_guardian, props, Some(name), SupervisorStrategy::default_strategy())
  }

  /// Starts an [`EventStreamUnsubscriber`] actor below `/system` on
  /// `pekko.actor.internal-dispatcher` (`EventStreamUnsubscriber.scala:85-90`).
  ///
  /// Installed immediately via [`install_system_actor`](Self::install_system_actor)
  /// like the dead letter listener so its mailbox is live before `/system`
  /// itself becomes an actor in step 3 (#2446).
  pub(crate) fn start_event_stream_unsubscriber(&self, name: &str, bus: EventStreamBusWeak, debug: bool) -> ActorRef {
    self.assert_running();
    assert!(!self.inner.with(|s| s.lifecycle.is_down(Guardian::System)), "{TERMINATED_MESSAGE}");
    let props =
      Props::new(move || EventStreamUnsubscriber::new(bus.clone(), debug)).with_dispatcher(INTERNAL_DISPATCHER_ID);
    let plan = self.plan_mailbox_of(&props);
    let mailbox = match self.build_mailbox(plan, false, false) {
      | Ok(built) => built,
      | Err(payload) => resume_panic(payload),
    };
    let path = self.root.with_child("system").with_child(name);
    let self_ref = ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), path, Arc::clone(&mailbox.1));
    let parent = self.system_guardian.clone();
    let strategy = SupervisorStrategy::default_strategy();
    self.install_system_actor(self_ref, mailbox, parent, strategy, SpawnOrigin::Inherited, props)
  }
}
