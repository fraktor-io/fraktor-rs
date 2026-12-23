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

//! Creation of top-level actors and children for [`SharedTables`].

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::mem;

use fraktor_actor_kernel_domain::supervision::RestartHistory;
use fraktor_actor_port::PanicPayload;

use super::{
  cell::{CellActivity, ChildRecord},
  child_names::ChildNames,
  dispatcher_mailbox::{BuiltMailbox, MailboxPlan},
  executor_value::{ActorEntry, ActorKey, CtdLockGuard, ExecutorState, ParentEntry, SharedTables, TERMINATED_MESSAGE},
  guardian::Guardian,
  routing::DeferredPool,
  ActorCell,
};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::{next_actor_id, ActorRef, ActorRefKind},
    deploy::Deploy,
    dispatch_settings::CapacityLimit,
    error::{
      ActorCreationError, ConfigurationException, IllegalStateException, InvalidActorNameException,
      UnsupportedOperationException,
    },
    supervision::SupervisorStrategy,
    Props,
  },
  dispatch::{calling_thread::ManualTask, mailbox::Mailbox, SystemMessage},
  message::Envelope,
  sync::{Arc, LockCell},
};

#[cfg(feature = "test-support")]
mod test_actor;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SpawnOrigin {
  Explicit,
  Inherited,
  External,
  /// A top-level actor of `ActorSystem::actor_of` (Pekko's `attachChild`):
  /// the handle returns at once and the user guardian starts the actor in
  /// its own turn.
  Attach,
}

/// An actor about to be created: its path, its recipe after the deployment for
/// that path, and the mailbox the verification of the recipe chose.
pub(super) struct Draft {
  pub(super) path: ActorPath,
  pub(super) props: Props,
  pub(super) mailbox: Option<MailboxPlan>,
}

/// What one look at the tables says about a recipe for a path.
enum Verdict {
  /// Nothing overrides the recipe, and its configuration was verified.
  Unchanged(Result<Option<MailboxPlan>, ConfigurationException>),
  /// The recipe takes this deployment, or the dispatcher of its parent, first.
  Overridden(Option<Box<Deploy>>, Option<String>),
}

impl SpawnOrigin {
  /// Returns whether the actor waits for its parent's `Supervise` before it starts.
  pub(super) fn is_deferred(self) -> bool {
    matches!(self, Self::External | Self::Attach)
  }
}

/// Validates one actor name the way every creation entry point must.
///
/// Mirrors `Children.checkName` together with
/// `ActorPath.validatePathElement`: the entry point itself refuses
/// only the empty name (Pekko also refuses null, which a Rust `&str`
/// cannot hold), and every other refusal is the one message of
/// `validate_path_element`.
pub(crate) fn validate_actor_name(name: &str) -> Result<(), InvalidActorNameException> {
  if name.is_empty() {
    return Err(InvalidActorNameException::empty_name());
  }
  ActorPath::validate_path_element(name).map_err(InvalidActorNameException::invalid_name)
}

impl SharedTables {
  /// Refuses a top-level actor created from outside a system whose `/user`
  /// is a guardian it was given, as `ActorSystemImpl.actorOf` does
  /// (`ActorSystem.scala:944-967`), before the name is checked.
  pub(crate) fn refuse_outside_top_level(&self, name: Option<&str>) -> Result<(), ActorCreationError> {
    if self.has_provided_user_guardian() {
      return Err(UnsupportedOperationException::outside_top_level(name).into());
    }
    Ok(())
  }

  /// Returns the identifier of an actor about to be created at `path`: the
  /// one drawn ahead for it, or a fresh one.
  #[cfg(feature = "test-support")]
  pub(super) fn spawn_actor_id(inner: &LockCell<ExecutorState>, path: &ActorPath) -> u64 {
    let drawn = inner.with(|s| {
      let index = s.ids_drawn_ahead.iter().position(|(at, _)| at == path)?;
      Some(s.ids_drawn_ahead.remove(index).1)
    });
    drawn.unwrap_or_else(next_actor_id)
  }

  /// Returns the identifier of an actor about to be created at a path.
  #[cfg(not(feature = "test-support"))]
  pub(super) fn spawn_actor_id(_inner: &LockCell<ExecutorState>, _path: &ActorPath) -> u64 {
    next_actor_id()
  }

  /// Starts a top-level actor after both the name checks and the
  /// configuration checks, as the user guardian's own `context.actorOf`
  /// does (`async = false`).
  pub(crate) fn try_spawn_user(&self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    self.try_start_user(props, name, SpawnOrigin::Explicit)
  }

  /// Attaches a top-level actor, as `ActorSystem.actorOf` does through the
  /// user guardian's `attachChild` (`async = true`,
  /// `dungeon/Children.scala:63-66`).
  ///
  /// The name, state and configuration checks refuse the actor here, as
  /// `makeChild` and `LocalActorRefProvider.actorOf` throw to the caller. A
  /// guardian that has begun to stop refuses it under the lock that
  /// registers it, so every attached actor is either among the actors the
  /// stopping guardian stops or refused (Pekko's `isTerminating`).
  /// The handle then returns at once, and the guardian starts the actor
  /// when it takes the `Supervise` in its turn (`ActorCell.scala:730-733`).
  /// A mailbox queue that throws fails the actor's initialization there
  /// instead of refusing it (`RepointableActorRef.scala:112-121`).
  pub(crate) fn try_attach_user(&self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    let child = self.try_start_user(props, name, SpawnOrigin::Attach)?;
    self.manual.enqueue_user_supervise(ManualTask::UserGuardianSupervise(child.clone()));
    Ok(child)
  }

  /// Handles a child's `Supervise` in `guardian`'s turn (Pekko's
  /// `ActorCell.supervise`): a guardian that is down leaves the child
  /// unstarted, and any other starts it. A guardian that has not begun to
  /// stop logs `now supervising` there.
  pub(super) fn supervise_attached(&self, guardian: &ActorRef, child: &ActorRef) {
    if self.is_terminated() || self.guardian_is_down(guardian) {
      self.abort_unstarted_child(child.key());
      return;
    }
    self.point_child(child.key());
    // A pool whose routee was refused failed the guardian inside the turn,
    // as Pekko's `handleSupervise` throws before the log.
    let stopping = guardian == self.user_guardian() && self.inner.with(|s| s.lifecycle.is_user_guardian_stopping());
    if !stopping && !self.guardian_is_down(guardian) {
      self.publish_now_supervising(guardian, child);
    }
  }

  fn try_start_user(
    &self,
    props: Props,
    name: Option<&str>,
    origin: SpawnOrigin,
  ) -> Result<ActorRef, ActorCreationError> {
    self.refuse_outside_top_level(name)?;
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(IllegalStateException::terminating().into());
    }
    let (user_guardian_down, guardian_strategy) =
      self.inner.with(|s| (s.lifecycle.is_down(Guardian::User), s.guardian_strategy.clone()));
    if user_guardian_down {
      return Err(IllegalStateException::terminating().into());
    }
    self.require_restart_clock(&guardian_strategy);
    let guardian = self.user_guardian();
    let path = match name {
      | Some(name) => guardian.path().with_child(name),
      | None => self.next_child_path(guardian),
    };
    if let Some(name) = name.filter(|name| self.tree.has_child_name(&guardian.path(), name)) {
      return Err(InvalidActorNameException::name_taken(name).into());
    }
    let draft = self.draft(path, props, Some(guardian))?;
    self.try_spawn_router(draft, None, SupervisorStrategy::default_strategy(), origin, name.is_some())
  }

  /// Drafts the actor at `path`: the deployment for it overrides `props`, `..`
  /// takes the dispatcher of `parent` (`ActorRefProvider.scala:686-709`), and the
  /// result is verified.
  pub(super) fn draft(
    &self,
    path: ActorPath,
    props: Props,
    parent: Option<&ActorRef>,
  ) -> Result<Draft, ConfigurationException> {
    let verdict = self.inner.with(|s| Self::judge_recipe(s, &props, &path, parent));
    self.drafted(path, props, verdict)
  }

  /// Looks up what overrides `props` at `path`, and verifies it when nothing does.
  fn judge_recipe(s: &ExecutorState, props: &Props, path: &ActorPath, parent: Option<&ActorRef>) -> Verdict {
    let deploy = s.deployer.deployment_for(path);
    if deploy.is_none() && !Self::takes_parent_dispatcher(props) {
      return Verdict::Unchanged(Self::verify_configuration_in(s, props, path));
    }
    let entry = parent.and_then(|parent| s.entry(parent));
    Verdict::Overridden(deploy.map(Box::new), entry.and_then(|entry| entry.dispatcher_id.clone()))
  }

  fn drafted(&self, path: ActorPath, props: Props, verdict: Verdict) -> Result<Draft, ConfigurationException> {
    let (props, mailbox) = match verdict {
      | Verdict::Unchanged(mailbox) => (props, mailbox?),
      | Verdict::Overridden(deploy, parent_dispatcher) => {
        let props = Self::overridden_props(props, deploy.map(|deploy| *deploy), parent_dispatcher.as_deref());
        let mailbox = self.verify_configuration(&props, &path)?;
        (props, mailbox)
      },
    };
    Ok(Draft { path, props, mailbox })
  }

  /// Drafts the next unnamed child of `parent`, and returns the strategy it is
  /// placed under: `strategy`, or the one of `parent` without it.
  ///
  /// One section refuses the child of a parent that stops, draws the name and
  /// chooses the mailbox.
  ///
  /// # Panics
  ///
  /// Panics when `parent` or the system stops.
  pub(super) fn draft_unnamed_child(
    &self,
    parent: &ActorRef,
    props: Props,
    strategy: Option<SupervisorStrategy>,
  ) -> Result<(Draft, SupervisorStrategy), ConfigurationException> {
    self.assert_running();
    let inherits = strategy.is_none();
    let drafted = self.inner.with(|s| {
      if parent == self.user_guardian() && s.lifecycle.is_down(Guardian::User) {
        return None;
      }
      let key = parent.key();
      let (inherited, name) = match s.actors.get_mut(&key) {
        | Some(entry) => (Self::strategy_below(entry.supervision.as_ref(), inherits)?, entry.child_names.next_child()),
        | None => {
          let inherited = Self::strategy_below(s.parent_entry(parent), inherits)?;
          (inherited, s.entryless_child_names.entry(key).or_default().next_child())
        },
      };
      let path = parent.path().child(name);
      let verdict = Self::judge_recipe(s, &props, &path, Some(parent));
      Some((inherited, path, verdict))
    });
    let Some((inherited, path, verdict)) = drafted else { panic!("{TERMINATED_MESSAGE}") };
    let strategy = strategy.or(inherited).unwrap_or_else(SupervisorStrategy::default_strategy);
    Ok((self.drafted(path, props, verdict)?, strategy))
  }

  /// Returns the strategy a new child takes from the parent `family` belongs
  /// to, when it `inherits` one, or `None` when that parent stops.
  fn strategy_below(family: Option<&ParentEntry>, inherits: bool) -> Option<Option<SupervisorStrategy>> {
    match family {
      | Some(family) if family.is_terminating() => None,
      | family => Some(family.filter(|_| inherits).map(|family| family.strategy.clone())),
    }
  }

  /// Starts an anonymous child of `parent` under the parent's strategy.
  pub(crate) fn spawn_anonymous_child(&self, parent: &ActorRef, props: Props) -> ActorRef {
    let drafted = self.draft_unnamed_child(parent, props, None);
    self.spawn_drafted_child(parent, drafted, SpawnOrigin::Inherited)
  }

  /// Starts an actor below `parent`, using `name` when one is given.
  pub(crate) fn spawn_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
  ) -> ActorRef {
    let drafted = match name {
      | None => self.draft_unnamed_child(parent, props, Some(strategy)),
      | Some(name) => {
        self.assert_can_spawn_under(parent);
        self.draft(parent.path().with_child(name), props, Some(parent)).map(|draft| (draft, strategy))
      },
    };
    self.spawn_drafted_child(parent, drafted, SpawnOrigin::Explicit)
  }

  /// Starts what was drafted for `parent`.
  ///
  /// # Panics
  ///
  /// Panics when the draft or the creation was refused.
  fn spawn_drafted_child(
    &self,
    parent: &ActorRef,
    drafted: Result<(Draft, SupervisorStrategy), ConfigurationException>,
    origin: SpawnOrigin,
  ) -> ActorRef {
    let created = match drafted {
      | Ok((draft, strategy)) => self.spawn_child_at(parent, draft, strategy, origin, false),
      | Err(error) => panic!("{error}"),
    };
    match created {
      | Ok(child) => child,
      | Err(ActorCreationError::Configuration(error)) => panic!("{error}"),
      | Err(error) => panic!("spawn cannot conflict on child name: {error:?}"),
    }
  }

  fn assert_can_spawn_under(&self, parent: &ActorRef) {
    assert!(!self.is_terminating(parent), "{TERMINATED_MESSAGE}");
    assert!(
      !(parent == self.user_guardian() && self.inner.with(|s| s.lifecycle.is_down(Guardian::User))),
      "{TERMINATED_MESSAGE}"
    );
    self.assert_running();
  }

  /// Creates the child `draft` describes under `parent`, using the start and
  /// strategy rules of `origin`.
  pub(super) fn spawn_child_at(
    &self,
    parent: &ActorRef,
    draft: Draft,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    require_unique_name: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    self.require_restart_clock(&strategy);
    self.try_spawn_router(draft, Some(parent.clone()), strategy, origin, require_unique_name)
  }

  /// Starts the actor `draft` describes, which is no router.
  pub(super) fn try_spawn_at(
    &self,
    draft: Draft,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    let Draft { path, props, mailbox: plan } = draft;
    let plan = plan.unwrap_or_else(|| self.plan_mailbox_of(&props));
    let (capacities, mailbox) = match self.build_spawn_mailbox(plan, origin) {
      | Ok(built) => built,
      | Err(payload) => return Err(Self::refuse_queue(Self::queue_problem(&path, &props), payload).into()),
    };
    let self_ref = ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), path.clone(), Arc::clone(&mailbox));
    self.install_actor(self_ref, mailbox, path, props, parent, strategy, origin, kind, require_unique_name, capacities)
  }

  /// Builds the mailbox `plan` chose for an actor created through `origin`.
  pub(super) fn build_spawn_mailbox(
    &self,
    plan: MailboxPlan,
    origin: SpawnOrigin,
  ) -> Result<BuiltMailbox, PanicPayload> {
    self.build_mailbox(plan, origin.is_deferred(), origin == SpawnOrigin::Attach)
  }

  /// Makes the recipe of an attached router head fail once its guardian
  /// found its queue throwing (`Props::failing_router_head_when`).
  pub(super) fn head_failing_with_queue(props: Props, mailbox: &Mailbox<ActorCell>) -> Props {
    match mailbox.unstarted_queue() {
      | Some(queue) => {
        let queue = Arc::clone(queue);
        props.failing_router_head_when(move || queue.has_failed())
      },
      | None => props,
    }
  }

  /// Keeps what the queue of an attached actor threw, for its `Create` to
  /// raise as the failure of its initialization.
  fn hold_creation_failure(mailbox: &Mailbox<ActorCell>, creation_failure: Option<PanicPayload>) {
    if let Some(payload) = creation_failure {
      let unheld = mailbox.fail_cell_creation(payload);
      debug_assert!(unheld.is_none(), "an attached actor waits unstarted with its cell in the mailbox");
      drop(unheld);
    }
  }

  #[allow(clippy::too_many_arguments)]
  pub(super) fn install_system_actor(
    &self,
    self_ref: ActorRef,
    mailbox: Arc<Mailbox<ActorCell>>,
    parent: ActorRef,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    props: Props,
    capacities: (CapacityLimit, CapacityLimit),
  ) -> ActorRef {
    let self_ref = self_ref.with_kind(ActorRefKind::Child).with_parent(&parent);
    let parent_path = parent.path();
    let deferred = origin.is_deferred();
    let log_class = props.actor_log_class();
    let tags = props.tags().clone();
    let dispatcher_id = props.dispatcher().map(str::to_string);
    let activity = Arc::new(CellActivity::new());
    let cell = ActorCell::pending(self_ref.clone(), Some(parent.clone()), props, capacities, Arc::clone(&activity));
    #[cfg(feature = "test-support")]
    let cell = cell.with_strategy(strategy.clone());
    mailbox.put_back_cell(Box::new(cell));
    mailbox.attach_observer(&self_ref);
    let entry = Box::new(ActorEntry {
      self_ref: self_ref.clone(),
      mailbox: Arc::clone(&mailbox),
      log_class,
      tags,
      supervision: None,
      function_ref_registration_closed: false,
      restart_history: RestartHistory::new(),
      deferred_pool: None,
      child_names: ChildNames::default(),
      dispatcher_id,
      activity,
    });
    self.tree.insert_cell(self_ref.clone());
    let parent_mailbox =
      self.inner.with(|s| Self::commit_actor_entry(s, Some(&parent), &self_ref, &strategy, origin, entry));
    if !deferred {
      self.finish_installed_actor(&mailbox, Some(parent), parent_mailbox, &parent_path, &self_ref, None);
    } else {
      mailbox.observer.notify_registered();
    }
    self_ref
  }

  fn commit_actor_entry(
    s: &mut ExecutorState,
    parent: Option<&ActorRef>,
    self_ref: &ActorRef,
    strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    mut entry: Box<ActorEntry>,
  ) -> Option<Arc<Mailbox<ActorCell>>> {
    if let Some(names) = s.entryless_child_names.remove(&self_ref.key()) {
      entry.child_names = names;
    }
    entry.mailbox.enter_table();
    s.actors.insert(self_ref.key(), entry);
    let parent = parent?;
    let spawn_strategy = (origin != SpawnOrigin::Inherited).then(|| strategy.clone());
    let record = ChildRecord { child: self_ref.clone(), history: RestartHistory::new(), spawn_strategy };
    let Some(parent_actor) = s.actors.get_mut(&parent.key()) else {
      if s.parent_entry(parent).is_none() {
        s.insert_parent_entry(ParentEntry::new(parent.clone(), strategy.clone()));
      }
      if let Some(family) = s.parent_entry_mut(parent) {
        family.children.push(record);
      }
      return None;
    };
    let family = parent_actor.supervision.get_or_insert_with(|| ParentEntry::new(parent.clone(), strategy.clone()));
    family.children.push(record);
    Some(Arc::clone(&parent_actor.mailbox))
  }

  fn finish_installed_actor(
    &self,
    mailbox: &Arc<Mailbox<ActorCell>>,
    parent: Option<ActorRef>,
    parent_mailbox: Option<Arc<Mailbox<ActorCell>>>,
    parent_path: &ActorPath,
    self_ref: &ActorRef,
    spawn_ctd_guard: Option<CtdLockGuard<'_>>,
  ) {
    // The inherited suspends are queued behind `Create` before the mailbox
    // is scheduled, as Pekko's `makeChild` suspends the child before
    // `actor.start()` (`dungeon/Children.scala:339-349`): a calling-thread
    // child runs on this thread at once, and must not take a message
    // before it is suspended (#259).
    mailbox.system_enqueue(SystemMessage::Create).ok();
    let parent = parent.filter(|_| parent_mailbox.is_some());
    if let Some(parent_mailbox) = parent_mailbox {
      let inherited = parent_mailbox.suspend_count();
      for _ in 0..inherited {
        mailbox.system_enqueue(SystemMessage::Suspend).ok();
      }
    }
    // Release the per-actor spawn ctdLock guard only after `ActorHandle`
    // attachment and `Create` + inherited `Suspend` enqueues have completed.
    drop(spawn_ctd_guard);
    // Pekko's `ActorCell.init` queues `Supervise` at the parent before the
    // child starts, so an open parent takes it ahead of the child's end. The
    // child is pointed and in the table already, so all the parent does is to
    // log it, and one that logs nothing is not told. A closed parent is, which
    // makes `Supervise` the dead letter it is upstream.
    if let Some(parent) = &parent {
      if self.is_debug_lifecycle() || parent.mailbox_is_closed() {
        self.send_system(parent, SystemMessage::Supervise { child: self_ref.clone() });
      }
    }
    mailbox.observer.notify_registered();
    Mailbox::schedule(mailbox);
    // A guardian has no turn and logs here.
    if parent.is_none() {
      if let Some(guardian) = self.guardian_at(parent_path) {
        self.publish_now_supervising(&guardian, self_ref);
      }
    }
  }

  #[allow(clippy::too_many_arguments)]
  pub(super) fn install_actor(
    &self,
    self_ref: ActorRef,
    mailbox: Arc<Mailbox<ActorCell>>,
    path: ActorPath,
    props: Props,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
    capacities: (CapacityLimit, CapacityLimit),
  ) -> Result<ActorRef, ActorCreationError> {
    self.install_actor_inner(
      self_ref,
      mailbox,
      path,
      props,
      parent,
      strategy,
      origin,
      kind,
      require_unique_name,
      capacities,
      #[cfg(feature = "test-support")]
      None,
    )
  }

  #[allow(clippy::too_many_arguments)]
  fn install_actor_inner(
    &self,
    self_ref: ActorRef,
    mailbox: Arc<Mailbox<ActorCell>>,
    path: ActorPath,
    props: Props,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
    capacities: (CapacityLimit, CapacityLimit),
    #[cfg(feature = "test-support")] test_handle: Option<ActorHandle>,
  ) -> Result<ActorRef, ActorCreationError> {
    // A top-level actor is created without a parent handle; the user
    // guardian is the parent that creates it.
    let creator = parent.as_ref().unwrap_or_else(|| self.user_guardian());
    let self_ref = self_ref.with_kind(kind).with_parent(creator);
    let parent_path = match parent.as_ref() {
      | Some(parent_ref) => parent_ref.path(),
      | None => path.parent(),
    };
    let deferred = origin.is_deferred();
    let parent_endpoint = parent.as_ref().and_then(ActorRef::mailbox_endpoint);
    if deferred {
      // Queue inherited suspends before a parent can see the child and send Resume.
      let inherited = parent_endpoint.map_or(0, |mailbox| mailbox.suspend_count());
      for _ in 0..inherited {
        mailbox.system_enqueue(SystemMessage::Suspend).ok();
      }
    }
    let log_class = props.actor_log_class();
    let tags = props.tags().clone();
    let dispatcher_id = props.dispatcher().map(str::to_string);
    let activity = Arc::new(CellActivity::new());
    let cell = ActorCell::pending(self_ref.clone(), parent.clone(), props, capacities, Arc::clone(&activity));
    #[cfg(feature = "test-support")]
    let cell = cell.with_strategy(strategy.clone());
    mailbox.put_back_cell(Box::new(cell));
    mailbox.attach_observer(&self_ref);
    let entry = Box::new(ActorEntry {
      self_ref: self_ref.clone(),
      mailbox: Arc::clone(&mailbox),
      log_class,
      tags,
      supervision: None,
      function_ref_registration_closed: false,
      restart_history: RestartHistory::new(),
      deferred_pool: None,
      child_names: ChildNames::default(),
      dispatcher_id,
      activity,
    });
    // Hold only THIS new CallingThread test actor's `ctdLock` across name
    // publication until `ActorHandle` attachment and `Create` enqueue finish,
    // so concurrent `ActorSelection` sends cannot run the actor before `Create`
    // while unrelated CallingThread actors stay unblocked (#2224).
    #[cfg(feature = "test-support")]
    let spawn_ctd_guard = if test_handle.is_some() && mailbox.runs_on_calling_thread() {
      let context = self.effective_context_key();
      mailbox.ctd_lock.try_acquire(context).then_some(CtdLockGuard { mailbox: &mailbox, context })
    } else {
      None
    };
    #[cfg(not(feature = "test-support"))]
    let spawn_ctd_guard: Option<CtdLockGuard<'_>> = None;
    if require_unique_name {
      if self.tree.try_insert_cell(self_ref.clone()).is_err() {
        drop(mailbox.close());
        return Err(InvalidActorNameException::name_taken(path.name()).into());
      }
    } else {
      self.tree.insert_cell(self_ref.clone());
    }
    let commit_result = self.inner.with(|s| {
      if self.is_terminated() {
        return Err(IllegalStateException::terminating());
      }
      if deferred && parent_endpoint.is_some_and(|mailbox| mailbox.is_closed()) {
        return Err(IllegalStateException::terminating());
      }
      if require_unique_name || deferred {
        if let Some(parent_ref) = parent.as_ref() {
          if let Some(parent_entry) = s.parent_entry(parent_ref) {
            if parent_entry.is_terminating() {
              s.hook_child_creation_refused.insert(parent_ref.key());
              return Err(IllegalStateException::terminating());
            }
          } else {
            #[cfg(feature = "test-support")]
            let allow_live_unregistered_parent = deferred || kind == ActorRefKind::TestActor;
            #[cfg(not(feature = "test-support"))]
            let allow_live_unregistered_parent = deferred;
            if !allow_live_unregistered_parent
              || (!s.actors.contains_key(&parent_ref.key())
                && !s.function_refs.contains(parent_ref)
                && !self.is_guardian(parent_ref))
            {
              return Err(IllegalStateException::terminating());
            }
          }
        } else if s.lifecycle.is_down(Guardian::User)
          || (origin == SpawnOrigin::Attach && s.lifecycle.is_user_guardian_stopping())
        {
          return Err(IllegalStateException::terminating());
        }
      }
      Ok(Self::commit_actor_entry(s, parent.as_ref(), &self_ref, &strategy, origin, entry))
    });
    let parent_mailbox = match commit_result {
      | Ok(parent_mailbox) => parent_mailbox,
      | Err(error) => {
        self.tree.remove_cell(&self_ref);
        drop(mailbox.close());
        return Err(error.into());
      },
    };
    #[cfg(feature = "test-support")]
    if let Some(handle) = test_handle {
      drop(mailbox.attach_handle(handle));
    }
    if !deferred {
      self.finish_installed_actor(&mailbox, parent, parent_mailbox, &parent_path, &self_ref, spawn_ctd_guard);
    } else {
      drop(spawn_ctd_guard);
      mailbox.observer.notify_registered();
    }
    Ok(self_ref)
  }

  /// Gives `actor` a parent table entry before its first start, so that its
  /// constructor can create children. Returns whether the entry is new, or
  /// `None` while the actor waits for its children and must not start.
  pub(super) fn open_parent_entry(&self, actor: ActorRef) -> Option<bool> {
    self.inner.with(|s| match s.parent_entry(&actor) {
      | Some(entry) => (!entry.is_waiting()).then_some(false),
      | None => {
        s.insert_parent_entry(ParentEntry::new(actor, SupervisorStrategy::default_strategy()));
        Some(true)
      },
    })
  }

  /// Ensures `parent` has a parent table entry before its constructor runs so
  /// `ActorContext::actor_of` can create children during construction.
  pub(crate) fn ensure_parent_entry(&self, parent: ActorRef) {
    self.inner.with(|s| {
      if s.parent_entry(&parent).is_none() {
        s.insert_parent_entry(ParentEntry::new(parent, SupervisorStrategy::default_strategy()));
      }
    });
  }

  /// Records the strategy `parent` applies to the children it starts.
  pub(crate) fn register_parent_strategy(&self, parent: ActorRef, strategy: SupervisorStrategy) {
    self.require_restart_clock(&strategy);
    let previous = self.inner.with(|s| match s.parent_entry_mut(&parent) {
      | Some(entry) => Some(mem::replace(&mut entry.strategy, strategy)),
      | None => {
        s.insert_parent_entry(ParentEntry::new(parent, strategy));
        None
      },
    });
    drop(previous);
  }

  /// Starts a named child of `parent` under the parent's strategy.
  pub(crate) fn spawn_named_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: &str,
  ) -> Result<ActorRef, ActorCreationError> {
    // The user guardian keeps no table of its own for the actor handle it
    // is, so a named child it starts is a top-level actor and goes through
    // the top-level entry point. A guardian that is stopping, or that is
    // already down, refuses the child as `attachChild` does; the refusal is
    // recorded so a child-terminated hook that tried it fails the guardian.
    // A provided guardian is a cell with a table of its own.
    if self.builtin_user_guardian() == Some(parent) {
      let user_down = self.inner.with(|s| s.lifecycle.is_down(Guardian::User));
      if self.is_terminated() || user_down {
        self.inner.with(|s| {
          s.hook_child_creation_refused.insert(parent.key());
        });
        return Err(IllegalStateException::terminating().into());
      }
      let guardian_strategy = self.inner.with(|s| s.guardian_strategy.clone());
      self.require_restart_clock(&guardian_strategy);
      return self.try_spawn_user(props, Some(name));
    }
    let Some(strategy) = self.inner.with(|s| s.parent_entry(parent).map(|entry| entry.strategy.clone())) else {
      return Err(IllegalStateException::terminating().into());
    };
    self.check_named_child(parent, name, false)?;
    let draft = self.draft(parent.path().with_child(name), props, Some(parent))?;
    self.spawn_child_at(parent, draft, strategy, SpawnOrigin::Inherited, true)
  }

  /// Makes the checks shared by every named entry.
  fn check_named_child(&self, parent: &ActorRef, name: &str, deferred: bool) -> Result<(), ActorCreationError> {
    let (has_entry, parent_terminating, name_taken_in_parent) = self.inner.with(|s| match s.parent_entry(parent) {
      | Some(entry) => (true, entry.is_terminating(), entry.children.has_name(name)),
      | None => (false, false, false),
    });
    if !has_entry && !deferred {
      return Err(IllegalStateException::terminating().into());
    }
    if self.is_terminated() || parent_terminating {
      self.inner.with(|s| {
        s.hook_child_creation_refused.insert(parent.key());
      });
      return Err(IllegalStateException::terminating().into());
    }
    validate_actor_name(name)?;
    if name_taken_in_parent || self.tree.has_child_name(&parent.path(), name) {
      return Err(InvalidActorNameException::name_taken(name).into());
    }
    Ok(())
  }

  /// Starts a child for a caller that only holds a non-owning handle and
  /// wants a refusal as a value.
  pub(crate) fn try_spawn_child_from_weak(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
  ) -> Result<ActorRef, ActorCreationError> {
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(IllegalStateException::terminating().into());
    }
    if self.is_guardian(parent) {
      if self.guardian_is_down(parent) {
        return Err(IllegalStateException::terminating().into());
      }
      if self.builtin_user_guardian() == Some(parent) {
        let guardian_strategy = self.inner.with(|s| s.guardian_strategy.clone());
        self.require_restart_clock(&guardian_strategy);
      }
    }
    let parent_check = self.inner.with(|s| match s.parent_entry(parent) {
      | Some(entry) => {
        if entry.is_terminating() {
          Some(Err(IllegalStateException::terminating().into()))
        } else if let Some(name) = name {
          if entry.children.has_name(name) {
            Some(Err(InvalidActorNameException::name_taken(name).into()))
          } else {
            Some(Ok(()))
          }
        } else {
          Some(Ok(()))
        }
      },
      | None => None,
    });
    match parent_check {
      | Some(Err(error)) => return Err(error),
      | Some(Ok(())) => {},
      | None => {
        if !self.is_live(parent) && !self.is_guardian(parent) {
          return Err(IllegalStateException::terminating().into());
        }
      },
    }
    if parent == self.user_guardian() || parent == &self.system_guardian {
      if let Some(name) = name {
        if self.tree.has_child_name(&parent.path(), name) {
          return Err(InvalidActorNameException::name_taken(name).into());
        }
      }
    }
    // A guardian without a cell attaches the child as `attachChild` does
    // (`async = true`, `dungeon/Children.scala:63-66`): the handle returns at
    // once and the guardian starts the child in its own turn.
    let attached_to = if self.builtin_user_guardian() == Some(parent) || parent == &self.system_guardian {
      Some(parent.clone())
    } else {
      None
    };
    let origin = if attached_to.is_some() { SpawnOrigin::Attach } else { SpawnOrigin::External };
    let path = match name {
      | Some(name) => parent.path().with_child(name),
      | None => self.next_child_path(parent),
    };
    let draft = self.draft(path, props, Some(parent))?;
    if let Some(name) = name {
      self.check_named_child(parent, name, true)?;
    }
    let child = self.spawn_child_at(parent, draft, strategy, origin, name.is_some())?;
    if let Some(guardian) = attached_to {
      if guardian == self.system_guardian {
        self.manual.enqueue_system_supervise(ManualTask::SystemGuardianSupervise(child.clone()), guardian.key());
      } else {
        self.manual.enqueue_user_supervise(ManualTask::UserGuardianSupervise(child.clone()));
      }
    } else if parent.mailbox_endpoint().is_some() {
      self.send_system(parent, SystemMessage::Supervise { child: child.clone() });
    } else {
      self.point_child(child.key());
      if self.is_guardian(parent) {
        self.publish_now_supervising(parent, &child);
      }
    }
    Ok(child)
  }

  /// Starts a named actor below `/system`, as `systemActorOf` attaches a
  /// child to the system guardian (`ActorSystem.scala:941-942`). The system
  /// guardian supervises it with the default strategy, as Pekko's
  /// `systemGuardianStrategy` does (`ActorRefProvider.scala:539`).
  pub(crate) fn try_spawn_system_actor(&self, props: Props, name: &str) -> Result<ActorRef, ActorCreationError> {
    let system_guardian = self.system_guardian.clone();
    self.try_spawn_child_from_weak(&system_guardian, props, Some(name), SupervisorStrategy::default_strategy())
  }

  pub(super) fn handle_supervise(&self, parent: &ActorRef, child: &ActorRef) {
    if self.is_terminating(parent) {
      self.abort_unstarted_child(child.key());
    } else {
      self.point_child(child.key());
      self.publish_now_supervising(parent, child);
    }
  }

  /// Publishes `now supervising` for `parent` when lifecycle debugging is on
  /// (`ActorCell.supervise`).
  fn publish_now_supervising(&self, parent: &ActorRef, child: &ActorRef) {
    if self.is_debug_lifecycle() {
      self.publish_debug(parent, &format!("now supervising {child}"));
    }
  }

  pub(super) fn point_child(&self, child: ActorKey) {
    let pending = self.inner.with(|s| {
      let entry = s.actors.get_mut(&child)?;
      Some((entry.self_ref.clone(), Arc::clone(&entry.mailbox), entry.deferred_pool.take()))
    });
    if let Some((child, mailbox, pool)) = pending {
      // The guardian builds the queue before it starts the head's routees,
      // as `newCell` runs before `cell.start()` (`RepointableActorRef.scala:112-131`).
      // A queue that throws leaves the actor a plain cell whose `Create`
      // fails (`initWithFailure`): a router head gets no routees and routes
      // nothing, so what is sent to it dies with it.
      let refused = |envelope: Envelope| {
        let (_, message, sender) = envelope.into_parts();
        self.route_undeliverable(message, sender, child.clone());
      };
      if let Some(failure) = mailbox.build_unstarted_queue(refused) {
        Self::hold_creation_failure(&mailbox, Some(failure));
        drop(pool);
        child.clear_routed_routees();
        Mailbox::point_and_enqueue_create(&mailbox);
        return;
      }
      match pool {
        | Some(DeferredPool::Prepared(pool, retry)) => {
          // A routee that the initial resize cannot create fails the head's
          // creation, as a queue that throws does. Keep the plan so a parent's
          // `Restart` retries pool initialization once the failed attempt's
          // children have stopped.
          if let Err(error) = self.start_pool_routees(&child, pool) {
            Self::hold_creation_failure(&mailbox, Some(Box::new(error)));
            child.clear_routed_routees();
            let displaced = self.inner.with(|s| match s.actors.get_mut(&child.key()) {
              | Some(entry) => entry.deferred_pool.replace(DeferredPool::Retry(retry)),
              | None => Some(DeferredPool::Retry(retry)),
            });
            drop(displaced);
            Mailbox::point_and_enqueue_create(&mailbox);
            return;
          }
        },
        | Some(DeferredPool::OnSupervise(plan)) => {
          let guardian = plan.guardian.clone();
          if let Err(error) = self.start_planned_pool(&child, *plan) {
            self.fail_guardian_for_routees(&guardian, &child, error);
            return;
          }
        },
        | Some(DeferredPool::Retry(plan)) => {
          let displaced = self.inner.with(|s| match s.actors.get_mut(&child.key()) {
            | Some(entry) => entry.deferred_pool.replace(DeferredPool::Retry(plan)),
            | None => Some(DeferredPool::Retry(plan)),
          });
          drop(displaced);
        },
        | None => {},
      }
      child.open_routing_if_empty();
      Mailbox::point_and_enqueue_create(&mailbox);
    }
  }

  /// Returns the path for the next unnamed child of `parent`, under the name
  /// Pekko's `randomName` gives it.
  pub(super) fn next_child_path(&self, parent: &ActorRef) -> ActorPath {
    parent.path().child(self.draw_child_name(parent, ChildNames::next_child))
  }

  /// Returns the name for the next function reference of `parent`, drawn
  /// from the numbers of its children.
  pub(super) fn next_function_ref_name(&self, parent: &ActorRef) -> String {
    self.draw_child_name(parent, ChildNames::next_function_ref)
  }

  /// Draws a name from the numbers of `parent`, which its entry keeps, or
  /// the table of parents without one.
  fn draw_child_name(&self, parent: &ActorRef, draw: fn(&mut ChildNames) -> String) -> String {
    self.inner.with(|s| match s.actors.get_mut(&parent.key()) {
      | Some(entry) => draw(&mut entry.child_names),
      | None => draw(s.entryless_child_names.entry(parent.key()).or_default()),
    })
  }
}
