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

//! What the system has made of one configured dispatcher, and the balancing
//! team that its first actor makes.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};

use fraktor_actor_port::PanicPayload;

use super::{
  super::{
    actor_cell::ActorCell,
    executor_value::{ExecutorState, SharedTables},
  },
  fallback_settings::resolve_attempt_teamwork,
  ConfiguredDispatcher,
};
use crate::kernel::{
  actor::dispatch_settings::{CapacityLimit, MailboxKind, MailboxLimits, DEFAULT_BOUNDED_MAILBOX_CAPACITY},
  dispatch::{balancing_dispatcher::BalancingTeam, pool::LazyDispatcherExecutor, Throughput},
  execution_host::catch_unwind,
  sync::Arc,
};

/// A balancing team, and the kind and capacity of its queue.
pub(crate) type TeamPlace = (Arc<BalancingTeam<ActorCell>>, MailboxKind, CapacityLimit);

/// What the system has made of one configured dispatcher, as the
/// configurators of Pekko keep their `instance`
/// (`Dispatchers.scala:131, 333-359`).
#[derive(Default)]
pub(crate) struct DispatcherInstance {
  /// The slot of its executor among the pools, when it has one, and the
  /// throughput of its runs (#256).
  pub(crate) place: Option<(usize, Throughput)>,
  /// What the actors of a balancing dispatcher share, once it has had one.
  pub(crate) team: Option<TeamPlace>,
  /// The dispatcher itself, when it runs its actors on the calling thread.
  pub(crate) calling_thread: Option<Arc<LazyDispatcherExecutor>>,
  /// Whether an actor or a task has looked the pinned dispatcher up.
  pub(crate) is_pinned_looked_up: bool,
}

impl DispatcherInstance {
  pub(super) fn placed(slot: usize, throughput: Throughput) -> Self {
    Self { place: Some((slot, throughput)), ..Self::default() }
  }
}

/// Where an actor of a balancing dispatcher gets its team from.
pub(super) enum TeamSource {
  /// An earlier actor of the dispatcher made it.
  Made(TeamPlace),
  /// This actor is the first one and makes it.
  New(Box<TeamPlan>),
}

impl TeamSource {
  /// Returns the kind of the queue the team shares.
  pub(super) fn queue_kind(&self) -> &MailboxKind {
    match self {
      | Self::Made((_, kind, _)) => kind,
      | Self::New(plan) => &plan.kind,
    }
  }
}

/// The team that the first actor of a balancing dispatcher makes, with the
/// queue that the dispatcher's own settings select, whatever the actor asks
/// for (`BalancingDispatcher.scala:66-73, 92-93`).
pub(super) struct TeamPlan {
  dispatcher: String,
  kind: MailboxKind,
  limits: MailboxLimits,
  attempt_teamwork: bool,
}

impl SharedTables {
  /// Returns where an actor of the balancing `dispatcher` gets its team from,
  /// or why the settings of the dispatcher select no queue for one.
  pub(super) fn team_source_in(
    &self,
    state: &ExecutorState,
    dispatcher: &ConfiguredDispatcher<'_>,
  ) -> Result<TeamSource, String> {
    let made = state.dispatcher_instances.get(dispatcher.id).and_then(|instance| instance.team.clone());
    if let Some(made) = made {
      return Ok(TeamSource::Made(made));
    }
    let own = ConfiguredDispatcher { named: true, ..*dispatcher };
    // The `mailbox` of the dispatcher comes before its `mailbox-type` and its
    // `mailbox-requirement` (`Dispatchers.scala:341-354`).
    let mailbox = state.dispatchers.balancing_mailbox(own.id);
    if let Some(unknown) = mailbox.filter(|name| name.is_empty() || !Self::has_mailbox_in(state, Some(name))) {
      return Err(format!("Mailbox Type [{unknown}] not configured"));
    }
    let (kind, limits) = Self::select_mailbox_in(state, Some(&own), mailbox, None)?;
    Ok(TeamSource::New(Box::new(TeamPlan {
      dispatcher: own.id.to_string(),
      kind,
      limits,
      attempt_teamwork: resolve_attempt_teamwork(self, state, own.id),
    })))
  }

  /// Returns the team of `source`. A new one is kept in the instance of its
  /// dispatcher, as the configurator keeps its `instance`
  /// (`Dispatchers.scala:333-359`). A queue factory that throws refuses the
  /// actor, as the constructor of Pekko's dispatcher throws out of
  /// `Dispatchers.lookup`.
  pub(super) fn team_of(&self, source: TeamSource) -> Result<TeamPlace, PanicPayload> {
    let TeamPlan { dispatcher, kind, limits, attempt_teamwork } = match source {
      | TeamSource::Made(place) => return Ok(place),
      | TeamSource::New(plan) => *plan,
    };
    let bounded_capacity = limits.capacity.bound().unwrap_or(DEFAULT_BOUNDED_MAILBOX_CAPACITY);
    let build = || Self::new_queue(&kind, bounded_capacity, limits.push_timeout, &self.control_messages, &*self.locks);
    let queue = catch_unwind(build)?;
    let made = (Arc::new(BalancingTeam::new(queue, attempt_teamwork, &*self.locks)), kind, limits.capacity);
    let (place, unused) = self.inner.with(|s| {
      let instance = s.dispatcher_instances.entry(dispatcher).or_default();
      match &instance.team {
        | Some(first) => (first.clone(), Some(made)),
        | None => (instance.team.insert(made).clone(), None),
      }
    });
    drop(unused);
    Ok(place)
  }
}
