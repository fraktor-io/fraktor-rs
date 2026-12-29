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

//! The dispatcher and the mailbox of an actor, chosen once for a creation.

use alloc::{
  boxed::Box,
  string::{String, ToString},
};

use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutorFactory, PanicPayload};

use super::{
  super::executor_value::{ExecutorState, SharedTables, MANUAL_THROUGHPUT},
  dispatcher_instance::TeamSource,
  fallback_settings, resolve_throughput_deadline, BuiltMailbox, MailboxPlace, PinnedDispatcherConfigurator,
};
use crate::kernel::{
  actor::{
    dispatch_settings::{
      CapacityLimit, DispatchResolutionError, MailboxDefinition, MailboxKind, MailboxLimits, MailboxRequirement,
      PushTimeout,
    },
    Props,
  },
  dispatch::{pool::LazyDispatcherExecutor, DispatcherKind, Throughput, ThroughputDeadline, INTERNAL_DISPATCHER_ID},
  sync::Arc,
};

/// Outcome of resolving a dispatcher name across `DispatchSettings` and
/// `Dispatchers`.
pub(in super::super) enum DispatcherLookup<'a> {
  Configured(ConfiguredDispatcher<'a>),
  Undefined,
  Broken(DispatchResolutionError),
}

/// The dispatcher a name leads to.
#[derive(Clone, Copy)]
pub(in super::super) struct ConfiguredDispatcher<'a> {
  /// The id at the end of the aliases.
  pub(in super::super) id: &'a str,
  /// What `DispatchSettings` say about its mailboxes, when they define it.
  pub(super) definition: Option<MailboxDefinition>,
  /// Whether the recipe names it. The default dispatcher of a recipe that
  /// names none chooses neither the mailbox nor its capacity
  /// (`Mailboxes.scala:184-200`).
  pub(super) named: bool,
}

/// The mailbox chosen for an actor: its queue, its limits, and where it runs.
pub(in super::super) struct MailboxPlan {
  kind: MailboxKind,
  limits: MailboxLimits,
  site: MailboxSite,
  /// When a run takes no further message (`throughput-deadline-time`).
  deadline: Option<ThroughputDeadline>,
  calling_thread: bool,
  /// The team whose queue the mailbox takes in place of one of its `kind`.
  team: Option<TeamSource>,
  /// What the actor requires and gets instead, when the queue of the team
  /// does not fulfill its requirement.
  wrong_queue: Option<String>,
}

impl MailboxPlan {
  /// Clones this plan when it does not carry a balancing team source (used to
  /// cache the default actor mailbox plan so default spawns take no global lock).
  pub(in super::super) fn try_clone_without_team(&self) -> Option<Self> {
    if self.team.is_some() {
      return None;
    }
    Some(Self {
      kind: self.kind.clone(),
      limits: self.limits,
      site: self.site.clone(),
      deadline: self.deadline,
      calling_thread: self.calling_thread,
      team: None,
      wrong_queue: self.wrong_queue.clone(),
    })
  }
}

/// Where a mailbox runs.
#[derive(Clone)]
enum MailboxSite {
  /// On the shared executor in a slot of the pools (#256).
  Shared(usize, Throughput),
  /// On a dispatcher of its own (#256).
  Pinned(Box<PinnedDispatcherConfigurator>),
  /// On the shared executor its dispatcher gets with its first mailbox.
  Inherited(Box<InheritedExecutor>),
  /// On the thread that reserves its run, attached to this dispatcher.
  CallingThread(Arc<LazyDispatcherExecutor>),
  /// Where a caller drives it by hand.
  ByHand(Throughput),
}

/// The executor of a dispatcher that registers none of its own (#1753, #1754).
#[derive(Clone)]
struct InheritedExecutor {
  dispatcher: String,
  factory: Arc<dyn DispatcherExecutorFactory>,
  throughput: Throughput,
  settings: Option<ExecutorSettings>,
}

impl SharedTables {
  /// Chooses the mailbox of an actor whose dispatcher was `found`, by the rules
  /// of `Mailboxes.getMailboxType` (`Mailboxes.scala:166-200`).
  pub(super) fn plan_mailbox_in(
    &self,
    state: &ExecutorState,
    found: &DispatcherLookup<'_>,
    mailbox: Option<&str>,
    actor_requirement: Option<&MailboxRequirement>,
  ) -> Result<MailboxPlan, String> {
    let dispatcher = match found {
      | DispatcherLookup::Configured(dispatcher) => Some(dispatcher),
      | DispatcherLookup::Undefined => None,
      | DispatcherLookup::Broken(error) => return Err(error.to_string()),
    };
    let kind = dispatcher.and_then(|dispatcher| state.dispatchers.kind_of(dispatcher.id));
    let (queue, limits) = Self::select_mailbox_in(state, dispatcher, mailbox, actor_requirement)?;
    let team = match dispatcher.filter(|_| kind == Some(DispatcherKind::Balancing)) {
      | Some(dispatcher) => Some(self.team_source_in(state, dispatcher)?),
      | None => None,
    };
    // The queue selected above fulfills the requirement, but the team's takes
    // its place, so Pekko checks again (`dungeon/Dispatch.scala:85-102`).
    let wrong_queue = team
      .as_ref()
      .zip(actor_requirement)
      .and_then(|(team, requirement)| state.dispatch_settings.queue_mismatch(team.queue_kind(), requirement));
    let (site, deadline) = self.place_in(state, dispatcher, kind)?;
    Ok(MailboxPlan {
      kind: queue,
      limits,
      site,
      deadline,
      calling_thread: kind == Some(DispatcherKind::CallingThread),
      team,
      wrong_queue,
    })
  }

  /// Selects the queue and the limits of a mailbox on `dispatcher`.
  pub(super) fn select_mailbox_in(
    state: &ExecutorState,
    dispatcher: Option<&ConfiguredDispatcher<'_>>,
    mailbox: Option<&str>,
    actor_requirement: Option<&MailboxRequirement>,
  ) -> Result<(MailboxKind, MailboxLimits), String> {
    let settings = &state.dispatch_settings;
    let named = dispatcher.filter(|dispatcher| dispatcher.named);
    let limits = settings
      .limits_of(
        named.and_then(|dispatcher| dispatcher.definition),
        dispatcher.and_then(|dispatcher| dispatcher.definition),
        mailbox,
      )
      .map_err(|error| error.to_string())?;
    let kind = dispatcher.and_then(|dispatcher| state.dispatchers.kind_of(dispatcher.id));
    let dispatcher_requirement = match dispatcher {
      | Some(dispatcher) => {
        settings.dispatcher_mailbox_requirement(dispatcher.id, kind == Some(DispatcherKind::Balancing))?
      },
      | None => None,
    };
    let (queue, capacity, push_timeout) = settings.select_mailbox(
      mailbox,
      named.and_then(|dispatcher| settings.dispatcher_mailbox_kind(dispatcher.id, limits.capacity)),
      actor_requirement,
      dispatcher_requirement,
      limits.capacity,
      limits.push_timeout,
    )?;
    Ok((queue.into_owned(), MailboxLimits { capacity, push_timeout, ..limits }))
  }

  /// Returns where the mailboxes of `dispatcher` run, and the deadline of their
  /// runs, or why nothing can run them.
  fn place_in(
    &self,
    state: &ExecutorState,
    dispatcher: Option<&ConfiguredDispatcher<'_>>,
    kind: Option<DispatcherKind>,
  ) -> Result<(MailboxSite, Option<ThroughputDeadline>), String> {
    let Some(dispatcher) = dispatcher else {
      return Ok((MailboxSite::ByHand(Throughput::new(MANUAL_THROUGHPUT)), None));
    };
    let site = self.site_in(state, dispatcher.id, kind)?;
    // The default dispatcher keeps its kind when it is registered as a pinned one.
    let deadline = match site {
      | MailboxSite::Pinned(_) => None,
      | _ => resolve_throughput_deadline(self, state, dispatcher.id),
    };
    Ok((site, deadline))
  }

  /// Returns where the mailboxes of the dispatcher `id` run, or why it cannot be
  /// configured (`Dispatchers.scala:159-198`).
  fn site_in(&self, state: &ExecutorState, id: &str, kind: Option<DispatcherKind>) -> Result<MailboxSite, String> {
    let slot = state.place_of(id);
    if let Some(pinned) = self.pinned_configurator_in(state, id, slot.is_some(), kind)? {
      return Ok(MailboxSite::Pinned(Box::new(pinned)));
    }
    if let Some((slot, throughput)) = slot {
      return Ok(MailboxSite::Shared(slot, throughput));
    }
    if let Some(dispatcher) = state.calling_thread_dispatcher(id) {
      return Ok(MailboxSite::CallingThread(dispatcher));
    }
    let (throughput, settings) = fallback_settings(self, state, id, kind);
    Ok(match self.shared_factory_in(state, id, kind)? {
      | Some(factory) => MailboxSite::Inherited(Box::new(InheritedExecutor {
        dispatcher: id.to_string(),
        factory,
        throughput,
        settings,
      })),
      | None => MailboxSite::ByHand(throughput),
    })
  }

  /// Returns the throughput of the dispatcher `id`, or why it cannot be configured.
  pub(super) fn throughput_in(
    &self,
    state: &ExecutorState,
    id: &str,
    kind: Option<DispatcherKind>,
  ) -> Result<Throughput, String> {
    Ok(match self.site_in(state, id, kind)? {
      | MailboxSite::Shared(_, throughput) | MailboxSite::ByHand(throughput) => throughput,
      | MailboxSite::Inherited(executor) => executor.throughput,
      | MailboxSite::Pinned(_) => Throughput::new(u32::MAX),
      | MailboxSite::CallingThread(_) => Throughput::new(MANUAL_THROUGHPUT),
    })
  }

  /// Returns whether an executor runs the mailboxes of the dispatcher `id`, and not
  /// whoever drives the system or sends to the actor.
  pub(crate) fn dispatcher_has_executor(&self, id: &str) -> bool {
    if self.manual.pool().is_none() {
      return false;
    }
    let site = self.inner.with(|state| {
      let DispatcherLookup::Configured(dispatcher) = self.resolve_dispatcher_id_in(state, id) else {
        return None;
      };
      let kind = state.dispatchers.kind_of(dispatcher.id);
      (kind != Some(DispatcherKind::CallingThread)).then(|| self.site_in(state, dispatcher.id, kind))
    });
    match site {
      | Some(Ok(MailboxSite::Shared(_, _) | MailboxSite::Pinned(_) | MailboxSite::Inherited(_))) => true,
      | Some(Ok(MailboxSite::CallingThread(_) | MailboxSite::ByHand(_)) | Err(_)) | None => false,
    }
  }

  /// Plans the mailbox of a built-in guardian (`/`, `/user`, `/system`),
  /// mirroring `LocalActorRefProvider.rootGuardian` / `guardian` /
  /// `systemGuardian` (`ActorRefProvider.scala:322-324`, `:543-606`):
  /// - Runs on `pekko.actor.internal-dispatcher` (following aliases).
  /// - Uses an unbounded mailbox so user overrides on `pekko.actor.default-mailbox`
  ///   cannot break system guardian initialization.
  pub(in super::super) fn plan_builtin_guardian_mailbox(&self) -> MailboxPlan {
    let planned = self.inner.with(|s| {
      let found = self.resolve_dispatcher_id_in(s, INTERNAL_DISPATCHER_ID);
      let dispatcher = match &found {
        | DispatcherLookup::Configured(dispatcher) => Some(dispatcher),
        | DispatcherLookup::Undefined => None,
        | DispatcherLookup::Broken(error) => return Err(error.to_string()),
      };
      let kind = dispatcher.and_then(|dispatcher| s.dispatchers.kind_of(dispatcher.id));
      let (site, deadline) = self.place_in(s, dispatcher, kind)?;
      Ok(MailboxPlan {
        kind: MailboxKind::Unbounded,
        limits: MailboxLimits {
          capacity: CapacityLimit::Unlimited,
          stash_capacity: CapacityLimit::Unlimited,
          push_timeout: PushTimeout::Immediate,
        },
        site,
        deadline,
        calling_thread: kind == Some(DispatcherKind::CallingThread),
        team: None,
        wrong_queue: None,
      })
    });
    planned.unwrap_or_else(|error| panic!("{error}"))
  }

  /// Chooses the mailbox `props` name, for an actor that no verification chose
  /// one for.
  ///
  /// # Panics
  ///
  /// Panics when the settings refuse the choice.
  pub(in super::super) fn plan_mailbox_of(&self, props: &Props) -> MailboxPlan {
    let planned = self.inner.with(|s| {
      let found = self.lookup_dispatcher_in(s, props.dispatcher());
      self.plan_mailbox_in(s, &found, props.mailbox(), props.mailbox_requirement())
    });
    planned.unwrap_or_else(|error| panic!("{error}"))
  }

  /// Builds the mailbox `plan` chose, on the executor of its dispatcher when
  /// that has one (#256). The queue of an `attached` actor is built later, in
  /// its guardian's turn, as `newCell` does inside `point`
  /// (`RepointableActorRef.scala:112-121`). A queue of the user's is made once the actor
  /// has its reference ([`Mailbox::make_queue`](crate::kernel::dispatch::mailbox::Mailbox::make_queue)).
  ///
  /// # Errors
  ///
  /// Returns what a queue factory threw for a new balancing team.
  pub(in super::super) fn build_mailbox(
    &self,
    plan: MailboxPlan,
    deferred: bool,
    attached: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let MailboxPlan { mut kind, mut limits, site, deadline, calling_thread, team, wrong_queue } = plan;
    let team = match team {
      | Some(source) => {
        let (team, team_kind, team_capacity) = self.team_of(source)?;
        kind = team_kind;
        limits.capacity = team_capacity;
        Some(team)
      },
      | None => None,
    };
    let manual = Throughput::new(MANUAL_THROUGHPUT);
    let mut has_own_slot = false;
    let mut caller = None;
    let (place, by_hand) = match (site, self.manual.pool()) {
      | (MailboxSite::Shared(slot, throughput), _) => (Some((slot, throughput, false)), manual),
      | (MailboxSite::Pinned(pinned), Some(pool)) => {
        let slot = pool.add_dispatcher(self.make_pinned(*pinned));
        has_own_slot = true;
        (Some((slot, Throughput::new(u32::MAX), true)), manual)
      },
      | (MailboxSite::Inherited(executor), pool) => {
        let InheritedExecutor { dispatcher, factory, throughput, settings } = *executor;
        let place = pool.map(|pool| self.ensure_fallback_pool(pool, dispatcher, factory, throughput, settings));
        (place, throughput)
      },
      | (MailboxSite::CallingThread(dispatcher), _) => {
        caller = Some(dispatcher);
        (None, manual)
      },
      | (MailboxSite::ByHand(throughput), _) => (None, throughput),
      | (MailboxSite::Pinned(_), None) => (None, manual),
    };
    let (mut setup, mailbox) = self.build_mailbox_with_timeout(
      ((limits.capacity, limits.stash_capacity), limits.push_timeout),
      kind,
      deferred,
      attached,
      match caller {
        | Some(dispatcher) => MailboxPlace::CallingThread(dispatcher),
        | None => MailboxPlace::Pooled(place),
      },
      self.run_limits(place.map_or(by_hand, |(_, throughput, _)| throughput), deadline),
      calling_thread && !has_own_slot,
      team,
    );
    setup.wrong_queue = wrong_queue;
    mailbox.enter_table();
    Ok((setup, mailbox))
  }
}
