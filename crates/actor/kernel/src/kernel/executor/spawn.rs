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

use alloc::{boxed::Box, string::ToString};

use fraktor_actor_kernel_domain::supervision::RestartHistory;
use fraktor_actor_port::PanicPayload;
#[cfg(feature = "test-support")]
use portable_atomic::Ordering;

use super::{
  cell::CellActivity,
  children::{ActorNode, ChildRecord, ChildrenHub, ChildrenState, ReserveError, ReservedName},
  dispatcher_mailbox::{BuiltMailbox, MailboxPlan},
  executor_value::{SharedTables, TERMINATED_MESSAGE},
  routing::PoolPlan,
  ActorCell,
};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::{next_actor_id, ActorRef, ActorRefKind},
    actor_system::RejectedExecutionError,
    error::{ActorCreationError, ActorSpawnError, InvalidActorNameError, UnsupportedOperationError},
    supervision::SupervisorStrategy,
    Props,
  },
  dispatch::{mailbox::Mailbox, SystemMessage},
  execution_host::{catch_unwind, resume_panic},
  sync::Arc,
};

mod start_failure;
mod supervise;
mod system_actor;
#[cfg(feature = "test-support")]
mod test_actor;

pub(super) use start_failure::StartFailure;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SpawnOrigin {
  Explicit,
  Inherited,
  /// A child that somebody else attaches to an actor (Pekko's `attachChild`),
  /// which starts it in its own turn, or to `/`.
  External,
  /// A top-level actor of `ActorSystem::actor_of` or `system_actor_of`
  /// (Pekko's `attachChild`): the handle returns at once, uses an unstarted
  /// queue, inherits its guardian's strategy, and the guardian starts it on
  /// `Supervise`.
  Attach,
  /// A child attached from a `WeakActorSystem` below a built-in guardian with
  /// an explicit per-child strategy (#350).
  AttachExplicit,
}

/// An actor about to be created: the name reserved for it, its recipe after the
/// deployment for its path, and the mailbox the verification of the recipe
/// chose for it.
pub(super) struct Draft {
  pub(super) name: ReservedName,
  pub(super) props: Props,
  pub(super) mailbox: MailboxPlan,
}

/// An actor that is ready to be installed: its mailbox is built, and only its
/// creator knows it.
pub(super) struct NewActor {
  name: ReservedName,
  self_ref: ActorRef,
  kind: ActorRefKind,
  props: Props,
  mailbox: BuiltMailbox,
  /// The first routees of a pool whose head its parent starts later.
  pool: Option<Box<PoolPlan>>,
  /// How many initial unnamed children (pool routees) were pre-named before
  /// the head was installed.
  child_names_after: usize,
  /// The handle of the test that wraps the actor.
  #[cfg(feature = "test-support")]
  handle: Option<ActorHandle>,
}

/// An actor that has its cell and its node, and that its parent does not hold yet.
pub(super) struct AttachedActor {
  name: ReservedName,
  pub(super) self_ref: ActorRef,
  kind: ActorRefKind,
  parent: Option<ActorRef>,
  pub(super) mailbox: Arc<Mailbox<ActorCell>>,
  node: Arc<ActorNode>,
}

impl AttachedActor {
  /// Returns the children of the parent, where the name of this actor is reserved.
  pub(super) fn parent_hub(&self) -> &Arc<ChildrenHub> {
    self.name.hub()
  }
}

impl NewActor {
  pub(super) fn new(
    name: ReservedName,
    self_ref: ActorRef,
    kind: ActorRefKind,
    props: Props,
    mailbox: BuiltMailbox,
  ) -> Self {
    Self {
      name,
      self_ref,
      kind,
      props,
      mailbox,
      pool: None,
      child_names_after: 0,
      #[cfg(feature = "test-support")]
      handle: None,
    }
  }

  /// Returns the reference of the actor.
  pub(super) fn self_ref(&self) -> &ActorRef {
    &self.self_ref
  }

  /// Gives the head of a pool what its parent creates the first routees from.
  pub(super) fn with_pool(mut self, pool: Option<Box<PoolPlan>>) -> Self {
    self.pool = pool;
    self
  }

  /// Starts this actor's child-name counter after `taken` pre-named routees.
  pub(super) fn with_child_names_after(mut self, taken: usize) -> Self {
    self.child_names_after = taken;
    self
  }

  /// Attaches the handle of the test that wraps the actor.
  #[cfg(feature = "test-support")]
  fn with_handle(mut self, handle: ActorHandle) -> Self {
    self.handle = Some(handle);
    self
  }
}

impl SpawnOrigin {
  /// Returns whether the actor waits for its parent's `Supervise` before it starts.
  pub(super) fn is_deferred(self) -> bool {
    matches!(self, Self::External | Self::Attach | Self::AttachExplicit)
  }

  /// Returns whether the actor uses an unstarted queue pointed by its guardian
  /// on `Supervise` (`RepointableActorRef`).
  pub(super) fn is_attached(self) -> bool {
    matches!(self, Self::Attach | Self::AttachExplicit)
  }

  /// Returns whether the caller supplied an explicit per-child strategy (#350).
  pub(super) fn has_spawn_strategy(self) -> bool {
    matches!(self, Self::Explicit | Self::External | Self::AttachExplicit)
  }
}

/// Validates one actor name the way every creation entry point must.
///
/// Mirrors `Children.checkName` together with
/// `ActorPath.validatePathElement`: the entry point itself refuses
/// only the empty name (Pekko also refuses null, which a Rust `&str`
/// cannot hold), and every other refusal is the one message of
/// `validate_path_element`.
pub(crate) fn validate_actor_name(name: &str) -> Result<(), InvalidActorNameError> {
  if name.is_empty() {
    return Err(InvalidActorNameError::empty_name());
  }
  ActorPath::validate_path_element(name).map_err(InvalidActorNameError::invalid_name)
}

impl SharedTables {
  /// Refuses a top-level actor created from outside a system whose `/user`
  /// is a guardian it was given, as `ActorSystemImpl.actorOf` does
  /// (`ActorSystem.scala:944-967`), before the name is checked.
  pub(crate) fn refuse_outside_top_level(&self, name: Option<&str>) -> Result<(), ActorCreationError> {
    if self.has_provided_user_guardian() {
      return Err(UnsupportedOperationError::outside_top_level(name).into());
    }
    Ok(())
  }

  /// Returns the identifier of an actor about to be created at `path`: the
  /// one drawn ahead for it, or a fresh one.
  #[cfg(feature = "test-support")]
  pub(super) fn spawn_actor_id(&self, path: &ActorPath) -> u64 {
    if !self.has_ids_drawn_ahead.load(Ordering::Acquire) {
      return next_actor_id();
    }
    let drawn = self.inner.with(|s| {
      let index = s.ids_drawn_ahead.iter().position(|(at, _)| at == path)?;
      let id = s.ids_drawn_ahead.remove(index).1;
      if s.ids_drawn_ahead.is_empty() {
        self.has_ids_drawn_ahead.store(false, Ordering::Release);
      }
      Some(id)
    });
    drawn.unwrap_or_else(next_actor_id)
  }

  /// Returns the identifier of an actor about to be created at a path.
  #[cfg(not(feature = "test-support"))]
  #[expect(clippy::unused_self, reason = "uses self under feature = \"test-support\"")]
  pub(super) fn spawn_actor_id(&self, _path: &ActorPath) -> u64 {
    next_actor_id()
  }

  /// Starts a top-level actor after both the name checks and the
  /// configuration checks, as the user guardian's own `context.actorOf`
  /// does (`async = false`).
  pub(crate) fn try_spawn_user(&self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    self.try_start_user(props, name, SpawnOrigin::Inherited)
  }

  /// Attaches a top-level actor, as `ActorSystem.actorOf` does through the
  /// user guardian's `attachChild` (`async = true`,
  /// `dungeon/Children.scala:63-66`).
  ///
  /// The name, state and configuration checks refuse the actor here, as
  /// `makeChild` and `LocalActorRefProvider.actorOf` throw to the caller. A
  /// guardian that has begun to stop refuses it before its name is reserved
  /// (Pekko's `isTerminating`), and nothing refuses it after that.
  /// The handle then returns at once, and the guardian starts the actor
  /// when it takes the `Supervise` in its turn, unless it has begun to stop
  /// (`ActorCell.scala:712-733`).
  /// A mailbox queue that throws fails the actor's initialization there
  /// instead of refusing it (`RepointableActorRef.scala:112-121`).
  pub(crate) fn try_attach_user(&self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    self.try_start_user(props, name, SpawnOrigin::Attach)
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
    if self.is_user_guardian_down() {
      return Err(ActorSpawnError::Terminating.into());
    }
    let guardian_strategy = self.guardian_strategy();
    self.require_restart_clock(&guardian_strategy);
    let guardian = self.user_guardian();
    let path = match name {
      | Some(name) => guardian.path().with_child(name),
      | None => self.next_child_path(guardian),
    };
    let draft = self.draft(path, props, Some(guardian))?;
    self.try_spawn_router(draft, Some(guardian.clone()), SupervisorStrategy::default_strategy(), origin, name.is_some())
  }

  /// Reserves the name of `path` on `parent`'s [`ChildrenHub`] for a child
  /// about to be created (`dungeon/Children.scala:316`).
  pub(super) fn reserve_child(&self, parent: &ActorRef, path: ActorPath) -> Result<ReservedName, ActorCreationError> {
    if !self.owns(parent) {
      return Err(ActorSpawnError::Terminating.into());
    }
    let Some(hub) = parent.children_hub() else {
      return Err(ActorSpawnError::Terminating.into());
    };
    hub.reserve_child(path).map_err(|error| match error {
      | ReserveError::NameTaken(path) => InvalidActorNameError::name_taken(path.name()).into(),
      | ReserveError::Terminating => {
        hub.note_hook_child_creation_refused();
        ActorSpawnError::Terminating.into()
      },
    })
  }

  /// Drafts the actor at `path`: its name is reserved on `parent`'s container,
  /// the deployment for it overrides `props`, `..` takes the dispatcher of
  /// `parent` (`ActorRefProvider.scala:686-709`), and the result is verified.
  pub(super) fn draft(
    &self,
    path: ActorPath,
    props: Props,
    parent: Option<&ActorRef>,
  ) -> Result<Draft, ActorCreationError> {
    let owner = parent.unwrap_or_else(|| self.user_guardian());
    let name = self.reserve_child(owner, path)?;
    let deploy = self.deployer.deployment_for(name.path());
    let props = if deploy.is_none() && !Self::takes_parent_dispatcher(&props) {
      props
    } else {
      let parent_dispatcher = parent.filter(|parent| self.is_local(parent)).and_then(|parent| {
        parent.actor_node().filter(|node| node.is_active()).and_then(|node| node.dispatcher_id().map(str::to_string))
      });
      Self::overridden_props(props, deploy, parent_dispatcher.as_deref())
    };
    let mailbox = self.verify_configuration(&props, name.path())?;
    Ok(Draft { name, props, mailbox })
  }

  /// Drafts the next unnamed child of `parent`, and returns the strategy it is
  /// placed under: `strategy`, or the one of `parent` without it.
  ///
  /// # Panics
  ///
  /// Panics when `parent` or the system stops.
  pub(super) fn draft_unnamed_child(
    &self,
    parent: &ActorRef,
    props: Props,
    strategy: Option<SupervisorStrategy>,
  ) -> Result<(Draft, SupervisorStrategy), ActorCreationError> {
    self.assert_running();
    assert!(self.owns(parent), "{TERMINATED_MESSAGE}");
    assert!(!(self.builtin_user_guardian() == Some(parent) && self.is_user_guardian_down()), "{TERMINATED_MESSAGE}");
    let Some(hub) = parent.children_hub() else {
      panic!("{TERMINATED_MESSAGE}");
    };
    let Some(inherited) = hub.strategy_for_unnamed_child(strategy.is_none()) else {
      panic!("{TERMINATED_MESSAGE}");
    };
    let path = parent.path().child(hub.next_child_name());
    let strategy = strategy.or(inherited).unwrap_or_else(SupervisorStrategy::default_strategy);
    let draft = self.draft(path, props, Some(parent))?;
    Ok((draft, strategy))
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
    drafted: Result<(Draft, SupervisorStrategy), ActorCreationError>,
    origin: SpawnOrigin,
  ) -> ActorRef {
    let created = drafted.and_then(|(draft, strategy)| self.spawn_child_at(parent, draft, strategy, origin, false));
    match created {
      | Ok(child) => child,
      | Err(ActorCreationError::Configuration(error)) => panic!("{error}"),
      | Err(error) => panic!("spawn cannot conflict on child name: {error:?}"),
    }
  }

  fn assert_can_spawn_under(&self, parent: &ActorRef) {
    assert!(self.owns(parent), "{TERMINATED_MESSAGE}");
    assert!(!self.is_terminating(parent), "{TERMINATED_MESSAGE}");
    assert!(!(self.builtin_user_guardian() == Some(parent) && self.is_user_guardian_down()), "{TERMINATED_MESSAGE}");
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
    recheck_parent: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    self.require_restart_clock(&strategy);
    self.try_spawn_router(draft, Some(parent.clone()), strategy, origin, recheck_parent)
  }

  /// Starts the actor `draft` describes, which is no router.
  pub(super) fn try_spawn_at(
    &self,
    draft: Draft,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    recheck_parent: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    let Draft { name, props, mailbox: plan } = draft;
    let path = name.path().clone();
    let mailbox = match self.build_spawn_mailbox(plan, origin) {
      | Ok(built) => built,
      | Err(payload) => return Err(Self::refuse_queue(Self::queue_problem(&path, &props), payload).into()),
    };
    let self_ref = ActorRef::for_mailbox(self.spawn_actor_id(&path), path, Arc::clone(&mailbox.1));
    self.install_actor(NewActor::new(name, self_ref, kind, props, mailbox), parent, strategy, origin, recheck_parent)
  }

  /// Builds the mailbox `plan` chose for an actor created through `origin`.
  pub(super) fn build_spawn_mailbox(
    &self,
    plan: MailboxPlan,
    origin: SpawnOrigin,
  ) -> Result<BuiltMailbox, PanicPayload> {
    self.build_mailbox(plan, origin.is_deferred(), origin.is_attached())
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
  pub(super) fn hold_creation_failure(mailbox: &Mailbox<ActorCell>, creation_failure: Option<PanicPayload>) {
    if let Some(payload) = creation_failure {
      let unheld = mailbox.fail_cell_creation(payload);
      debug_assert!(unheld.is_none(), "an attached actor waits unstarted with its cell in the mailbox");
      drop(unheld);
    }
  }

  /// Installs an actor whose name nobody else asks for: the dead letter
  /// listener, or the guardian the system was given, which
  /// [`start_user_guardian`](Self::start_user_guardian) starts later.
  #[allow(clippy::too_many_arguments)]
  pub(super) fn install_system_actor(
    &self,
    self_ref: ActorRef,
    mailbox: BuiltMailbox,
    parent: ActorRef,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    props: Props,
    is_dead_letter_listener: bool,
  ) -> ActorRef {
    let self_ref = self_ref.with_kind(ActorRefKind::Child).with_parent(&parent);
    let (mailbox, node) = self.attach_cell_and_node(
      &self_ref,
      Some(parent.clone()),
      &parent,
      props,
      mailbox,
      None,
      0,
      is_dead_letter_listener,
      #[cfg(feature = "test-support")]
      &strategy,
    );
    if !origin.is_deferred() {
      self.queue_create(&mailbox, Some(&parent), &self_ref);
    }
    let refused = self.inner.with(|_| {
      if self.is_terminated() || self.is_system_guardian_down() {
        return true;
      }
      let spawn_strategy = origin.has_spawn_strategy().then(|| strategy.clone());
      let record = ChildRecord { child: self_ref.clone(), history: RestartHistory::new(), spawn_strategy };
      mailbox.enter_table();
      let _entered = node.mark_entered_parent();
      if let Some(hub) = parent.children_hub() {
        hub.insert_direct(record, &strategy);
      }
      false
    });
    if refused {
      drop(mailbox.close());
      panic!("{TERMINATED_MESSAGE}");
    }
    if !origin.is_deferred() {
      if let Err(error) = Self::start_installed_actor(&mailbox) {
        panic!("{error}");
      }
    }
    self_ref
  }

  /// Puts the cell of `self_ref` into its mailbox and attaches its per-actor
  /// [`ActorNode`] directly to the mailbox.
  #[allow(clippy::too_many_arguments)]
  pub(super) fn attach_cell_and_node(
    &self,
    self_ref: &ActorRef,
    cell_parent: Option<ActorRef>,
    creator: &ActorRef,
    props: Props,
    (setup, mailbox): BuiltMailbox,
    deferred_pool: Option<Box<PoolPlan>>,
    child_names_after: usize,
    is_dead_letter_listener: bool,
    #[cfg(feature = "test-support")] strategy: &SupervisorStrategy,
  ) -> (Arc<Mailbox<ActorCell>>, Arc<ActorNode>) {
    let log_class = props.actor_log_class();
    let actor_kind = props.actor_kind();
    let tags = props.tags().clone();
    let dispatcher_id = props.dispatcher().map(str::to_string);
    let activity = Arc::new(CellActivity::new());
    let found_by_node = Arc::downgrade(&activity);
    let cell = ActorCell::pending(self_ref.clone(), cell_parent, props, setup, activity);
    #[cfg(feature = "test-support")]
    let cell = cell.with_strategy(strategy.clone());
    let node = Arc::new(ActorNode::new(
      &*self.locks,
      log_class,
      actor_kind,
      tags,
      dispatcher_id,
      is_dead_letter_listener,
      creator.downgrade(),
      found_by_node,
      deferred_pool,
      child_names_after,
    ));
    mailbox.attach_node(Arc::clone(&node));
    mailbox.put_back_cell(Box::new(cell));
    mailbox.attach_observer(self_ref);
    (mailbox, node)
  }

  /// Queues `Create` for an actor that starts at once, while nobody else knows
  /// it (`dungeon/Dispatch.scala:78-115`).
  fn queue_create(&self, mailbox: &Mailbox<ActorCell>, parent: Option<&ActorRef>, self_ref: &ActorRef) {
    mailbox.system_enqueue(SystemMessage::Create { failure: None }).ok();
    self.tell_parent_of_child(parent, self_ref);
  }

  /// Sends `parent` the `Supervise` of a child that waits for nothing from it.
  fn tell_parent_of_child(&self, parent: Option<&ActorRef>, self_ref: &ActorRef) {
    // Pekko's `ActorCell.init` queues `Supervise` at the parent before the
    // child starts (`dungeon/Dispatch.scala:108-113`), so an open parent
    // takes it ahead of the child's end. This child waits for nothing from
    // its parent, so all the parent does is to log it, and one that logs
    // nothing is not told. A closed parent is, which makes `Supervise` the
    // dead letter it is upstream.
    let is_told = |parent: &&ActorRef| self.is_debug_lifecycle() || parent.mailbox_is_closed();
    if let Some(parent) = parent.filter(|parent| parent.mailbox_endpoint().is_some()).filter(is_told) {
      self.send_system(parent, SystemMessage::Supervise { child: self_ref.clone(), is_async: false });
    }
  }

  /// Asks the parent of an actor to start it (`RepointableActorRef.scala:95-104`).
  fn ask_to_supervise(&self, parent: Option<&ActorRef>, child: &ActorRef) {
    if let Some(parent) = parent {
      self.send_system(parent, SystemMessage::Supervise { child: child.clone(), is_async: true });
    }
  }

  /// Sends `child` a suspend for one of its parent's (`dungeon/Children.scala:339-347`).
  /// It asks for a run by itself, unless the parent starts the child later. The
  /// cell of the child catches what that throws (`dungeon/Dispatch.scala:151-153`).
  fn suspend_new_child(mailbox: &Arc<Mailbox<ActorCell>>, child: &ActorRef) {
    child.catch_send(mailbox, || match Mailbox::system_send(mailbox, SystemMessage::Suspend) {
      | Ok(refusal) => child.report_refusal(refusal, mailbox),
      | Err(refused) => mailbox.route_refused_system(refused, child.clone()),
    });
  }

  /// Starts an actor that others can find by now (`dungeon/Children.scala:349`,
  /// `dungeon/Dispatch.scala:130-134`): its dispatcher registers it, and then its
  /// mailbox asks for the first run (`dispatch/AbstractDispatcher.scala:196-199`).
  /// If the executor rejects the first run twice, returns
  /// [`RejectedExecutionError`] to the caller without catching it
  /// (`Dispatcher.scala:146-171`).
  pub(super) fn start_installed_actor(mailbox: &Arc<Mailbox<ActorCell>>) -> Result<(), ActorCreationError> {
    mailbox.observer.notify_registered();
    if Mailbox::attach(mailbox).is_some() {
      return Err(RejectedExecutionError::execution_rejected().into());
    }
    Ok(())
  }

  /// Installs `actor` below `parent`, or below `/user` without one, and starts
  /// it unless its parent does that later.
  ///
  /// The order is the one of Pekko's `makeChild` once the name is reserved
  /// (`dungeon/Children.scala:319-350`): `Create`, or the request to the parent;
  /// one suspend for each of the parent's; the place under the name; the start.
  /// The head of a router starts before the suspends and the place, as
  /// `provider.actorOf` starts its cell (`RepointableActorRef.scala:130-131`, #3141).
  /// Only the parent's own [`ChildrenHub`] lock is taken; no system-wide actor
  /// lock is touched.
  ///
  /// `recheck_parent` refuses an actor that starts at once when its parent has
  /// begun to stop since the name was reserved.
  pub(super) fn install_actor(
    &self,
    actor: NewActor,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    let deferred = origin.is_deferred();
    let actor = self.attach_new_actor(
      actor,
      parent,
      #[cfg(feature = "test-support")]
      &strategy,
    );
    if !deferred {
      self.queue_create(&actor.mailbox, actor.parent.as_ref(), &actor.self_ref);
    }
    let (self_ref, mailbox) = (actor.self_ref.clone(), Arc::clone(&actor.mailbox));
    let filed_after_start = (!deferred && actor.kind == ActorRefKind::RouterHead)
      .then(|| (actor.parent.clone(), Arc::clone(actor.parent_hub())));
    let node = if filed_after_start.is_some() {
      self.note_actor(actor, &strategy, origin, recheck_parent, false)?
    } else {
      self.publish_actor(actor, &strategy, origin, recheck_parent)?
    };
    if !deferred {
      let started = catch_unwind(|| Self::start_installed_actor(&mailbox));
      if !matches!(started, Ok(Ok(()))) {
        node.mark_start_refused();
      }
      started.unwrap_or_else(|payload| resume_panic(payload))?;
    }
    if let Some((parent, hub)) = filed_after_start {
      Self::file_noted_child(parent.as_ref(), &hub, &self_ref, &mailbox);
    }
    Ok(self_ref)
  }

  /// Attaches the head of a pool that starts at once, which nobody can find yet, and
  /// keeps it from running while it makes its routees. Its parent hears of it as
  /// `RepointableActorRef.initialize` tells it, before `point`
  /// (`RepointableActorRef.scala:95-104`).
  ///
  /// # Errors
  ///
  /// Returns the refusal of a parent that takes no child, before any routee exists.
  pub(super) fn attach_pool_head(
    &self,
    head: NewActor,
    parent: Option<ActorRef>,
    #[cfg(feature = "test-support")] strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<AttachedActor, ActorCreationError> {
    let hub = Arc::clone(head.name.hub());
    hub
      .state
      .with(|state| self.check_parent_takes(state, &hub, parent.as_ref(), head.kind, origin, recheck_parent))
      .inspect_err(|_| drop(head.mailbox.1.close()))?;
    let head = self.attach_new_actor(
      head,
      parent,
      #[cfg(feature = "test-support")]
      strategy,
    );
    head.mailbox.hold_start();
    head.node.mark_active_before_parent();
    self.tell_parent_of_child(head.parent.as_ref(), &head.self_ref);
    Ok(head)
  }

  /// Gives `actor` its cell and its node. Nobody else can find it yet.
  fn attach_new_actor(
    &self,
    actor: NewActor,
    parent: Option<ActorRef>,
    #[cfg(feature = "test-support")] strategy: &SupervisorStrategy,
  ) -> AttachedActor {
    // A top-level actor is created without a parent handle; the user
    // guardian is the parent that creates it.
    let creator = parent.as_ref().unwrap_or_else(|| self.user_guardian());
    let self_ref = actor.self_ref.with_kind(actor.kind).with_parent(creator);
    let (mailbox, node) = self.attach_cell_and_node(
      &self_ref,
      parent.clone(),
      creator,
      actor.props,
      actor.mailbox,
      actor.pool,
      actor.child_names_after,
      false,
      #[cfg(feature = "test-support")]
      strategy,
    );
    #[cfg(feature = "test-support")]
    if let Some(handle) = actor.handle {
      drop(mailbox.attach_handle(handle));
    }
    AttachedActor { name: actor.name, self_ref, kind: actor.kind, parent, mailbox, node }
  }

  /// Puts `actor` under its name below its parent, where others find it from now on
  /// (`initChild`, `dungeon/Children.scala:348`), and returns its node.
  fn publish_actor(
    &self,
    actor: AttachedActor,
    strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<Arc<ActorNode>, ActorCreationError> {
    let (parent, self_ref) = (actor.parent.clone(), actor.self_ref.clone());
    let (parent_hub, mailbox) = (Arc::clone(actor.parent_hub()), Arc::clone(&actor.mailbox));
    let deferred = origin.is_deferred();
    let is_ready = !deferred && Self::suspend_count_of(parent.as_ref()) == 0;
    let node = self.note_actor(actor, strategy, origin, recheck_parent, is_ready)?;
    if deferred {
      self.ask_to_supervise(parent.as_ref().or(Some(self.user_guardian())), &self_ref);
    }
    if !is_ready {
      Self::file_noted_child(parent.as_ref(), &parent_hub, &self_ref, &mailbox);
    }
    Ok(node)
  }

  fn suspend_count_of(parent: Option<&ActorRef>) -> usize {
    parent.and_then(ActorRef::mailbox_endpoint).map_or(0, |parent| parent.suspend_count())
  }

  /// Gives `child`, which [`note_actor`](Self::note_actor) has noted, one suspend for each of
  /// its parent's (`dungeon/Children.scala:339-347`), and lets others find it from now on
  /// (`initChild`, `dungeon/Children.scala:348`). A child that has ended since is not filed.
  pub(super) fn file_noted_child(
    parent: Option<&ActorRef>,
    parent_hub: &ChildrenHub,
    child: &ActorRef,
    mailbox: &Arc<Mailbox<ActorCell>>,
  ) {
    for _ in 0..Self::suspend_count_of(parent) {
      Self::suspend_new_child(mailbox, child);
    }
    parent_hub.init_child(child);
  }

  /// Notes `actor` in the reservation of its name, and returns its node. Its parent holds it
  /// from now on and stops it with its other children. Others find it at once if `is_ready`,
  /// and otherwise only behind [`file_noted_child`](Self::file_noted_child).
  ///
  /// # Errors
  ///
  /// Returns the refusal of a parent that takes no child any more. The mailbox of `actor` is
  /// closed then.
  pub(super) fn note_actor(
    &self,
    actor: AttachedActor,
    strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
    is_ready: bool,
  ) -> Result<Arc<ActorNode>, ActorCreationError> {
    let AttachedActor { name, self_ref, kind, parent, mailbox, node } = actor;
    let parent_ref = parent.as_ref();
    let spawn_strategy = origin.has_spawn_strategy().then(|| strategy.clone());
    let record = ChildRecord { child: self_ref, history: RestartHistory::new(), spawn_strategy };
    let parent_hub = Arc::clone(name.hub());
    let name_str = name.path().name();
    let refused = parent_hub.state.with(|state| {
      if let Err(error) = self.check_parent_takes(state, &parent_hub, parent_ref, kind, origin, recheck_parent) {
        return Some((error, record));
      }
      if let Some(record) = state.commit_reservation(name_str, record, is_ready) {
        return Some((ActorSpawnError::Terminating, record));
      }
      if state.strategy.is_none() {
        state.strategy = Some(strategy.clone());
      }
      mailbox.enter_table();
      let _entered = node.mark_entered_parent();
      None
    });
    match refused {
      | None => name.mark_used(),
      | Some((error, record)) => {
        // The head of a pool has watched its routees by now, which may end at any time.
        node.mark_start_refused();
        drop(mailbox.close());
        drop(node.take_deferred_pool());
        drop(record);
        drop(name);
        return Err(error.into());
      },
    }
    Ok(node)
  }

  /// Installs and starts a `TestActorRef` attached to a non-cell supervisor
  /// (such as a `FunctionRef`, `dead_letters`, or an ask reply ref) that owns
  /// no [`ChildrenHub`] (`TestActorRef.scala:49-53`).
  ///
  /// The actor is tracked in `orphaned_stopping` (without incrementing any
  /// guardian branch's active count) so `stop_all` still closes its mailbox
  /// and descendants on shutdown while graceful guardian termination never
  /// stalls waiting on an unsupervised branch.
  #[cfg(feature = "test-support")]
  pub(super) fn install_unparented_test_actor(
    &self,
    path: ActorPath,
    props: Props,
    plan: MailboxPlan,
    parent: ActorRef,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    let mailbox = match self.build_spawn_mailbox(plan, SpawnOrigin::Inherited) {
      | Ok(built) => built,
      | Err(payload) => {
        let problem = Self::queue_problem(&path, &props);
        return Err(Self::refuse_queue(problem, payload).into());
      },
    };
    let self_ref = ActorRef::for_mailbox(self.spawn_actor_id(&path), path, Arc::clone(&mailbox.1));
    let self_ref = self_ref.with_kind(ActorRefKind::TestActor).with_parent(&parent);
    let strategy = SupervisorStrategy::default_strategy();
    let (mailbox, node) =
      self.attach_cell_and_node(&self_ref, Some(parent.clone()), &parent, props, mailbox, None, 0, false, &strategy);
    drop(mailbox.attach_handle(handle));
    self.queue_create(&mailbox, Some(&parent), &self_ref);
    let refused = self.inner.with(|s| {
      if self.is_terminated() {
        return true;
      }
      mailbox.enter_table();
      node.mark_active_unparented();
      self.record_orphaned_stopping_in(s, &self_ref);
      false
    });
    if refused {
      drop(mailbox.close());
      return Err(ActorSpawnError::Terminating.into());
    }
    if let Err(error) = Self::start_installed_actor(&mailbox) {
      self.abort_rejected_router_head(&self_ref, Some(&parent));
      return Err(error);
    }
    Ok(self_ref)
  }

  /// Checks that `parent` can take a new actor, in the section of `parent`'s
  /// own [`ChildrenHub`] that commits the child. Upstream nothing is refused
  /// any more once the name is reserved (`dungeon/Children.scala:316-350`).
  ///
  /// A parent that has begun to stop leaves an actor that it would start later
  /// unstarted, so only one that has ended refuses it.
  fn check_parent_takes(
    &self,
    state: &ChildrenState,
    parent_hub: &ChildrenHub,
    parent: Option<&ActorRef>,
    kind: ActorRefKind,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<(), ActorSpawnError> {
    if self.is_terminated() || state.is_terminated_final() {
      return Err(ActorSpawnError::Terminating);
    }
    if origin.is_deferred() {
      let has_ended = match parent {
        | Some(parent) => parent.mailbox_is_closed(),
        | None => false,
      };
      return if has_ended { Err(ActorSpawnError::Terminating) } else { Ok(()) };
    }
    if !recheck_parent {
      return Ok(());
    }
    let Some(parent) = parent else {
      return if self.is_user_guardian_down() { Err(ActorSpawnError::Terminating) } else { Ok(()) };
    };
    if state.is_terminating() {
      parent_hub.note_hook_child_creation_refused();
      return Err(ActorSpawnError::Terminating);
    }
    if state.strategy.is_some() {
      return Ok(());
    }
    // Only a test actor may be the first child of its parent before the parent
    // opened its strategy entry.
    let parent_is_active = self.has_entry(parent);
    if kind.is_test_actor() && (parent_is_active || self.is_guardian(parent)) {
      return Ok(());
    }
    Err(ActorSpawnError::Terminating)
  }

  /// Gives `actor` a parent table entry before its first start, so that its
  /// constructor can create children. Returns whether the entry is new, or
  /// `None` while the actor waits for its children and must not start.
  pub(super) fn open_parent_entry(&self, actor: ActorRef) -> Option<bool> {
    self.owns(&actor).then(|| actor.children_hub()?.open_strategy()).flatten()
  }

  /// Ensures `parent` has a parent table entry before its constructor runs so
  /// `ActorContext::actor_of` can create children during construction.
  pub(crate) fn ensure_parent_entry(&self, parent: ActorRef) {
    if !self.owns(&parent) {
      return;
    }
    if let Some(hub) = parent.children_hub() {
      hub.ensure_strategy();
    }
  }

  /// Records the strategy `parent` applies to the children it starts.
  pub(crate) fn register_parent_strategy(&self, parent: ActorRef, strategy: SupervisorStrategy) {
    // A built-in `/user` guardian may be configured with a windowed strategy
    // before the caller installs a monotonic clock; the clock check runs when a
    // child is added instead (design §4.3).
    if self.builtin_user_guardian() != Some(&parent) {
      self.require_restart_clock(&strategy);
    }
    if !self.owns(&parent) {
      return;
    }
    if let Some(hub) = parent.children_hub() {
      hub.register_strategy(strategy);
    }
  }

  /// Starts a named child of `parent` under the parent's strategy.
  pub(crate) fn spawn_named_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: &str,
  ) -> Result<ActorRef, ActorCreationError> {
    // `actorOf` looks at the form of the name before `makeChild` looks at the
    // parent (`dungeon/Children.scala:61-62`).
    validate_actor_name(name)?;
    // The built-in user guardian supervises top-level actors through
    // `try_spawn_user`. A guardian that is stopping, or that is already down,
    // refuses the child as `attachChild` does; the refusal is recorded so a
    // child-terminated hook that tried it fails the guardian.
    if self.builtin_user_guardian() == Some(parent) {
      if self.is_terminated() || self.is_user_guardian_down() {
        self.user_children.note_hook_child_creation_refused();
        return Err(ActorSpawnError::Terminating.into());
      }
      let guardian_strategy = self.guardian_strategy();
      self.require_restart_clock(&guardian_strategy);
      return self.try_spawn_user(props, Some(name));
    }
    if !self.owns(parent) {
      return Err(ActorSpawnError::Terminating.into());
    }
    let Some(hub) = parent.children_hub() else {
      return Err(ActorSpawnError::Terminating.into());
    };
    let Some(strategy) = hub.strategy() else {
      return Err(ActorSpawnError::Terminating.into());
    };
    self.check_named_child(parent, name, false)?;
    let draft = self.draft(parent.path().with_child(name), props, Some(parent))?;
    self.spawn_child_at(parent, draft, strategy, SpawnOrigin::Inherited, true)
  }

  /// Makes the checks shared by every named entry, once the form of `name` is
  /// known to be valid.
  pub(super) fn check_named_child(
    &self,
    parent: &ActorRef,
    name: &str,
    deferred: bool,
  ) -> Result<(), ActorCreationError> {
    if !self.owns(parent) {
      return Err(ActorSpawnError::Terminating.into());
    }
    let Some(hub) = parent.children_hub() else {
      return Err(ActorSpawnError::Terminating.into());
    };
    let (has_entry, parent_terminating, name_taken_in_parent) = hub.check_named_state(name);
    if !has_entry && !deferred {
      return Err(ActorSpawnError::Terminating.into());
    }
    if self.is_terminated() || parent_terminating {
      hub.note_hook_child_creation_refused();
      return Err(ActorSpawnError::Terminating.into());
    }
    if name_taken_in_parent {
      return Err(InvalidActorNameError::name_taken(name).into());
    }
    Ok(())
  }

  /// Checks that `parent` takes a new child.
  ///
  /// Only an actor has children, as only `ActorCell` has Pekko's `actorOf`
  /// (`dungeon/Children.scala:59-66`). A function reference has no cell
  /// (`ActorRef.scala:858-862`).
  pub(super) fn check_new_child(&self, parent: &ActorRef) -> Result<(), ActorCreationError> {
    if parent == self.dead_letters.as_ref() && self.root_children.contains_function_ref(parent) {
      return Err(ActorSpawnError::NotAnActor { parent: parent.path() }.into());
    }
    if !self.owns(parent) {
      return Err(ActorSpawnError::Terminating.into());
    }
    if let Some(hub) = parent.children_hub() {
      if hub.is_terminating() {
        return Err(ActorSpawnError::Terminating.into());
      }
      if self.is_live(parent) || self.is_guardian(parent) {
        return Ok(());
      }
      return Err(ActorSpawnError::Terminating.into());
    }
    if parent.function_ref_state().is_some_and(|state| state.is_live()) {
      return Err(ActorSpawnError::NotAnActor { parent: parent.path() }.into());
    }
    Err(ActorSpawnError::Terminating.into())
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
    self.try_attach_child(parent, props, name, strategy, true)
  }

  /// Attaches a child to `parent` asynchronously via `Supervise`. When
  /// `explicit_strategy` is `false`, the child inherits `parent`'s strategy.
  pub(super) fn try_attach_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
    explicit_strategy: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(ActorSpawnError::Terminating.into());
    }
    if self.is_guardian(parent) {
      if self.guardian_is_down(parent) {
        return Err(ActorSpawnError::Terminating.into());
      }
      if self.builtin_user_guardian() == Some(parent) {
        let guardian_strategy = self.guardian_strategy();
        self.require_restart_clock(&guardian_strategy);
      }
    }
    self.check_new_child(parent)?;
    let is_attached = self.builtin_user_guardian() == Some(parent) || parent == &self.system_guardian;
    let origin = match (is_attached, explicit_strategy) {
      | (true, false) => SpawnOrigin::Attach,
      | (true, true) => SpawnOrigin::AttachExplicit,
      | (false, true) => SpawnOrigin::External,
      | (false, false) => SpawnOrigin::Attach,
    };
    let path = match name {
      | Some(name) => {
        self.check_named_child(parent, name, true)?;
        parent.path().with_child(name)
      },
      | None => self.next_child_path(parent),
    };
    let draft = self.draft(path, props, Some(parent))?;
    self.spawn_child_at(parent, draft, strategy, origin, name.is_some())
  }

  /// Returns the path for the next unnamed child of `parent`, under the name
  /// Pekko's `randomName` gives it.
  pub(super) fn next_child_path(&self, parent: &ActorRef) -> ActorPath {
    let name = self
      .owns(parent)
      .then(|| parent.children_hub())
      .flatten()
      .map(|hub| hub.next_child_name())
      .unwrap_or_else(|| super::child_names::ChildNames::child_name(0));
    parent.path().child(name)
  }
}
