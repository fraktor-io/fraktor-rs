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

//! Runs the islands of a walk as actors on the thread pools of an `ActorSystem`.
//!
//! Nothing here runs an interpreter or an actor by hand, so a callback that is queued without
//! waking its actor stays unheard. Before a walk looks at anything, it waits until the pools have
//! no run left.

use std::{sync::Arc, thread, time::Duration};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::DispatcherAttribute,
  materializer::StreamMaterializer,
  stage::{callback::AsyncCallback, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};

use super::{
  activity::{Activity, CountingFactory, Pace},
  island::{connected, Host, Island, Peer},
  lost_wakes::WakeLosingMailboxes,
};
use crate::support::TestTime;

/// No walk takes nearly as long to come to rest.
const LIMIT: Duration = Duration::from_secs(20);

type Action = Box<dyn FnOnce(&mut StageContext<'_>) + Send>;

/// A system on thread pools, and what materializes streams on it.
#[derive(Clone)]
pub(crate) struct Pools {
  materializer: StreamMaterializer,
  pub(crate) activity: Arc<Activity>,
  system: Arc<ActorSystem>,
}

impl Pools {
  pub(crate) fn new() -> Self {
    Self::with_settings(DispatchSettings::new(), Pace::Free)
  }

  /// Whoever is woken overtakes whoever wakes it, which on free threads happens by chance.
  pub(crate) fn overtaken() -> Self {
    Self::with_settings(DispatchSettings::new(), Pace::Overtaken { limit: TestTime::dilated(LIMIT) })
  }

  /// The actors of the streams do not hear when others wake them.
  pub(crate) fn losing_wakes() -> Self {
    let mailboxes = Arc::new(WakeLosingMailboxes { walk: thread::current().id() });
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(
      DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME,
      MailboxKind::Custom(mailboxes, MailboxSemantics::Unbounded),
    );
    Self::with_settings(settings, Pace::Free)
  }

  fn with_settings(settings: DispatchSettings, pace: Pace) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let activity = Arc::new(Activity::default());
    let pools = [
      (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("a default pool")),
      (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("an internal pool")),
    ];
    let dispatchers = pools.into_iter().fold(Dispatchers::with_defaults(), |all, (id, pool)| {
      all.with_executor(id, Arc::new(CountingFactory { pool, activity: activity.clone(), pace }), Throughput::new(5))
    });
    let setup =
      ActorSystemSetup::empty().with_setup(settings).with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let system = ActorSystem::with_setup("HubContractOnPools", boundary, setup);
    let supervisor = StreamSupervisor::start(&system).expect("a supervisor of the streams");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    Self { materializer, activity, system: Arc::new(system) }
  }
}

impl Host for Pools {
  type Island = PooledIsland;

  fn start(&self, mut stages: Vec<StageLogic>, user: usize, peer: Peer) -> PooledIsland {
    let actions = stages[user].async_callback(|cx, action: Action| {
      action(cx);
      Ok(())
    });
    let actor = self.materializer.materialize_interpreter(connected(stages), None).expect("an actor for the island");
    PooledIsland { actor, actions, peer, activity: self.activity.clone(), system: self.system.clone() }
  }
}

pub(crate) struct PooledIsland {
  actor: ActorRef,
  /// Runs what the user of the island does.
  actions: AsyncCallback<Action>,
  peer: Peer,
  activity: Arc<Activity>,
  /// Lives until the last island of the walk is gone.
  system: Arc<ActorSystem>,
}

impl Island for PooledIsland {
  fn peer(&self) -> &Peer {
    &self.peer
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static) {
    self.actions.invoke(Box::new(action));
  }

  /// The pools handle all messages, and this waits until they have.
  fn handle_messages(&mut self) -> usize {
    self.activity.await_rest(TestTime::dilated(LIMIT));
    0
  }

  fn stop(&mut self) {
    self.system.downgrade().stop(&self.actor);
  }
}

impl Drop for PooledIsland {
  /// The system outlives the walk, so its actors have to end with it.
  fn drop(&mut self) {
    self.stop();
  }
}
