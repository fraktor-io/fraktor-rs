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
  executor_value::{ActorEntry, ActorKey, ExecutorState, ParentEntry, SharedTables, TERMINATED_MESSAGE},
  guardian::Guardian,
  live_actors::ReservedName,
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
    error::{
      ActorCreationError, ConfigurationException, IllegalStateException, InvalidActorNameException,
      UnsupportedOperationException,
    },
    supervision::{ErrorCause, SupervisorStrategy},
    Props,
  },
  dispatch::{calling_thread::ManualTask, mailbox::Mailbox, SystemMessage, INTERNAL_DISPATCHER_ID},
  event::{event_stream_unsubscriber::EventStreamUnsubscriber, EventStreamBusWeak},
  execution_host::{catch_unwind, describe_panic_payload, resume_panic},
  message::Envelope,
  sync::{Arc, LockCell},
};

#[cfg(feature = "test-support")]
mod test_actor;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SpawnOrigin {
  Explicit,
  Inherited,
  /// A child that somebody else attaches to an actor (Pekko's `attachChild`),
  /// which starts it in its own turn, or to `/`.
  External,
  /// A top-level actor of `ActorSystem::actor_of` (Pekko's `attachChild`):
  /// the handle returns at once and the user guardian starts the actor in
  /// its own turn.
  Attach,
}

/// An actor about to be created: the name reserved for it, its recipe after the
/// deployment for its path, and the mailbox the verification of the recipe
/// chose for it.
pub(super) struct Draft<'t> {
  pub(super) name: ReservedName<'t>,
  pub(super) props: Props,
  pub(super) mailbox: MailboxPlan,
}

/// An actor that is ready to be installed: its mailbox is built, and only its
/// creator knows it.
pub(super) struct NewActor<'t> {
  name: ReservedName<'t>,
  self_ref: ActorRef,
  kind: ActorRefKind,
  props: Props,
  mailbox: BuiltMailbox,
  /// The first routees of a pool whose head its parent starts later.
  pool: Option<DeferredPool>,
  /// The handle of the test that wraps the actor.
  #[cfg(feature = "test-support")]
  handle: Option<ActorHandle>,
}

impl<'t> NewActor<'t> {
  pub(super) fn new(
    name: ReservedName<'t>,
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
      #[cfg(feature = "test-support")]
      handle: None,
    }
  }

  /// Gives the head of a pool what its parent creates the first routees from.
  pub(super) fn with_pool(mut self, pool: Option<DeferredPool>) -> Self {
    self.pool = pool;
    self
  }

  /// Attaches the handle of the test that wraps the actor.
  #[cfg(feature = "test-support")]
  fn with_handle(mut self, handle: ActorHandle) -> Self {
    self.handle = Some(handle);
    self
  }
}

/// What one look at the tables says about a recipe for a path.
enum Verdict {
  /// Nothing overrides the recipe, and its configuration was verified.
  Unchanged(Result<MailboxPlan, ConfigurationException>),
  /// The recipe takes this deployment, or the dispatcher of its parent, first.
  Overridden(Option<Box<Deploy>>, Option<String>),
}

/// Marks the start of the actor of this mailbox as failed when a panic unwinds
/// out of its hand-over to its dispatcher.
///
/// `ActorCell.start` attaches the actor outside of `catch handleException`
/// (`actor/dungeon/Dispatch.scala:130-134`). When the executor of the
/// dispatcher cannot be made, `registerForExecution` leaves the mailbox
/// scheduled (`dispatch/Dispatcher.scala:146-171`), so nothing ever runs the
/// actor. Here the end of the system runs what is left in the mailbox itself,
/// and this mark keeps it from creating the actor.
pub(super) struct FailStartOnUnwind<'a>(&'a Mailbox<ActorCell>);

impl FailStartOnUnwind<'_> {
  /// Runs `start`, which hands the actor of `mailbox` to its dispatcher.
  pub(super) fn guard(mailbox: &Arc<Mailbox<ActorCell>>, start: impl FnOnce(&Arc<Mailbox<ActorCell>>)) {
    let failed = FailStartOnUnwind(mailbox);
    start(mailbox);
    mem::forget(failed);
  }
}

impl Drop for FailStartOnUnwind<'_> {
  fn drop(&mut self) {
    self.0.fail_start();
  }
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

  /// Handles a child's `Supervise` in the turn of the built-in `guardian`
  /// (Pekko's `ActorCell.supervise`, `ActorCell.scala:712-733`): a guardian that
  /// has begun to stop leaves the child unstarted. Any other puts it in its
  /// place, starts it and logs `now supervising`.
  pub(super) fn supervise_attached(&self, guardian: &ActorRef, child: &ActorRef) {
    let which = if guardian == self.user_guardian() { Guardian::User } else { Guardian::System };
    // One section, because a guardian that begins to stop finds the children it
    // has to wait for in the tree.
    let takes_child = self.inner.with(|s| {
      let takes_child = !self.is_terminated() && !s.lifecycle.refuses_children(which);
      if takes_child {
        self.tree.init_child(child);
      }
      takes_child
    });
    if !takes_child {
      self.abort_unstarted_child(child.key());
      return;
    }
    if let Err(payload) = catch_unwind(|| self.point_child(child.key())) {
      // The guardian fails with it, and waits only for actors that have started
      // (`dungeon/Children.scala:132-146`).
      self.abort_unstarted_child(child.key());
      let (cause_name, message) = describe_panic_payload(payload.as_ref());
      self.guardian_failed(guardian, cause_name, message.as_deref(), Some(ErrorCause::from_payload(payload)));
      return;
    }
    // A pool whose routee was refused failed the guardian inside the turn,
    // as Pekko's `handleSupervise` throws before the log.
    if !self.guardian_is_down(guardian) {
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
    let (stops, guardian_strategy) =
      self.inner.with(|s| (s.lifecycle.refuses_children(Guardian::User), s.guardian_strategy.clone()));
    if stops {
      return Err(IllegalStateException::terminating().into());
    }
    self.require_restart_clock(&guardian_strategy);
    let guardian = self.user_guardian();
    let path = match name {
      | Some(name) => guardian.path().with_child(name),
      | None => self.next_child_path(guardian),
    };
    let draft = self.draft(path, props, Some(guardian))?;
    self.try_spawn_router(draft, None, SupervisorStrategy::default_strategy(), origin, name.is_some())
  }

  /// Reserves the name of `path` for a child that is about to be created
  /// (`dungeon/Children.scala:316`).
  pub(super) fn reserve_child(&self, path: ActorPath) -> Result<ReservedName<'_>, InvalidActorNameException> {
    self.tree.reserve_child(path).map_err(|path| InvalidActorNameException::name_taken(path.name()))
  }

  /// Drafts the actor at `path`: its name is reserved, the deployment for it
  /// overrides `props`, `..` takes the dispatcher of `parent`
  /// (`ActorRefProvider.scala:686-709`), and the result is verified.
  pub(super) fn draft(
    &self,
    path: ActorPath,
    props: Props,
    parent: Option<&ActorRef>,
  ) -> Result<Draft<'_>, ActorCreationError> {
    let name = self.reserve_child(path)?;
    let verdict = self.inner.with(|s| Self::judge_recipe(s, &props, name.path(), parent));
    Ok(self.drafted(name, props, verdict)?)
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

  fn drafted<'t>(
    &self,
    name: ReservedName<'t>,
    props: Props,
    verdict: Verdict,
  ) -> Result<Draft<'t>, ConfigurationException> {
    let (props, mailbox) = match verdict {
      | Verdict::Unchanged(mailbox) => (props, mailbox?),
      | Verdict::Overridden(deploy, parent_dispatcher) => {
        let props = Self::overridden_props(props, deploy.map(|deploy| *deploy), parent_dispatcher.as_deref());
        let mailbox = self.verify_configuration(&props, name.path())?;
        (props, mailbox)
      },
    };
    Ok(Draft { name, props, mailbox })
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
  ) -> Result<(Draft<'_>, SupervisorStrategy), ActorCreationError> {
    self.assert_running();
    let inherits = strategy.is_none();
    let drafted = self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::User) && self.builtin_user_guardian() == Some(parent) {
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
    let name = self.reserve_child(path)?;
    Ok((self.drafted(name, props, verdict)?, strategy))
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
    drafted: Result<(Draft<'_>, SupervisorStrategy), ActorCreationError>,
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
    assert!(!self.is_terminating(parent), "{TERMINATED_MESSAGE}");
    assert!(
      !(self.builtin_user_guardian() == Some(parent) && self.inner.with(|s| s.lifecycle.is_down(Guardian::User))),
      "{TERMINATED_MESSAGE}"
    );
    self.assert_running();
  }

  /// Creates the child `draft` describes under `parent`, using the start and
  /// strategy rules of `origin`.
  pub(super) fn spawn_child_at(
    &self,
    parent: &ActorRef,
    draft: Draft<'_>,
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
    draft: Draft<'_>,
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
    let self_ref = ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), path, Arc::clone(&mailbox.1));
    self.install_actor(NewActor::new(name, self_ref, kind, props, mailbox), parent, strategy, origin, recheck_parent)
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

  /// Installs an actor whose name nobody else asks for: the dead letter
  /// listener, or the guardian the system was given, which
  /// [`start_user_guardian`](Self::start_user_guardian) starts later.
  pub(super) fn install_system_actor(
    &self,
    self_ref: ActorRef,
    mailbox: BuiltMailbox,
    parent: ActorRef,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    props: Props,
  ) -> ActorRef {
    let self_ref = self_ref.with_kind(ActorRefKind::Child).with_parent(&parent);
    let entry = Self::make_entry(
      &self_ref,
      Some(parent.clone()),
      props,
      mailbox,
      #[cfg(feature = "test-support")]
      &strategy,
    );
    let mailbox = Arc::clone(&entry.mailbox);
    if !origin.is_deferred() {
      self.queue_create(&mailbox, Some(&parent), &self_ref);
    }
    self.inner.with(|s| {
      Self::commit_actor_entry(s, Some(&parent), &self_ref, &strategy, origin, entry);
      self.tree.insert_cell(self_ref.clone());
    });
    if !origin.is_deferred() {
      self.start_installed_actor(&mailbox, Some(&parent), &self_ref);
    }
    self_ref
  }

  /// Puts the cell of `self_ref` into its mailbox, and returns what the table
  /// of all actors keeps for it.
  fn make_entry(
    self_ref: &ActorRef,
    parent: Option<ActorRef>,
    props: Props,
    (setup, mailbox): BuiltMailbox,
    #[cfg(feature = "test-support")] strategy: &SupervisorStrategy,
  ) -> Box<ActorEntry> {
    let log_class = props.actor_log_class();
    let actor_kind = props.actor_kind();
    let tags = props.tags().clone();
    let dispatcher_id = props.dispatcher().map(str::to_string);
    let activity = Arc::new(CellActivity::new());
    let cell = ActorCell::pending(self_ref.clone(), parent, props, setup, Arc::clone(&activity));
    #[cfg(feature = "test-support")]
    let cell = cell.with_strategy(strategy.clone());
    mailbox.put_back_cell(Box::new(cell));
    mailbox.attach_observer(self_ref);
    Box::new(ActorEntry {
      self_ref: self_ref.clone(),
      mailbox,
      log_class,
      actor_kind,
      tags,
      supervision: None,
      function_ref_registration_closed: false,
      restart_history: RestartHistory::new(),
      deferred_pool: None,
      child_names: ChildNames::default(),
      dispatcher_id,
      activity,
    })
  }

  fn commit_actor_entry(
    s: &mut ExecutorState,
    parent: Option<&ActorRef>,
    self_ref: &ActorRef,
    strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    mut entry: Box<ActorEntry>,
  ) {
    if let Some(names) = s.entryless_child_names.remove(&self_ref.key()) {
      entry.child_names = names;
    }
    entry.mailbox.enter_table();
    s.actors.insert(self_ref.key(), entry);
    let Some(parent) = parent else { return };
    let spawn_strategy = (origin != SpawnOrigin::Inherited).then(|| strategy.clone());
    let record = ChildRecord { child: self_ref.clone(), history: RestartHistory::new(), spawn_strategy };
    let Some(parent_actor) = s.actors.get_mut(&parent.key()) else {
      if s.parent_entry(parent).is_none() {
        s.insert_parent_entry(ParentEntry::new(parent.clone(), strategy.clone()));
      }
      if let Some(family) = s.parent_entry_mut(parent) {
        family.children.push(record);
      }
      return;
    };
    let family = parent_actor.supervision.get_or_insert_with(|| ParentEntry::new(parent.clone(), strategy.clone()));
    family.children.push(record);
  }

  /// Queues `Create` for an actor that starts at once, while nobody else knows
  /// it (`dungeon/Dispatch.scala:78-115`).
  fn queue_create(&self, mailbox: &Mailbox<ActorCell>, parent: Option<&ActorRef>, self_ref: &ActorRef) {
    mailbox.system_enqueue(SystemMessage::Create).ok();
    // Pekko's `ActorCell.init` queues `Supervise` at the parent before the
    // child starts (`dungeon/Dispatch.scala:108-113`), so an open parent
    // takes it ahead of the child's end. This child waits for nothing from
    // its parent, so all the parent does is to log it, and one that logs
    // nothing is not told. A closed parent is, which makes `Supervise` the
    // dead letter it is upstream.
    let is_told = |parent: &&ActorRef| self.is_debug_lifecycle() || parent.mailbox_is_closed();
    if let Some(parent) = parent.filter(|parent| parent.mailbox_endpoint().is_some()).filter(is_told) {
      self.send_system(parent, SystemMessage::Supervise { child: self_ref.clone() });
    }
  }

  /// Asks the parent of an actor to start it (`RepointableActorRef.scala:95-104`).
  /// `/` takes no `Supervise`, so whoever creates an actor there starts it.
  fn ask_to_supervise(&self, parent: Option<&ActorRef>, origin: SpawnOrigin, child: &ActorRef) {
    let child = child.clone();
    match parent {
      | Some(parent) if parent.mailbox_endpoint().is_some() => {
        self.send_system(parent, SystemMessage::Supervise { child });
      },
      | Some(parent) if parent == &self.system_guardian => {
        self.manual.enqueue_system_supervise(ManualTask::SystemGuardianSupervise(child), parent.key());
      },
      | _ if origin == SpawnOrigin::Attach => {
        self.manual.enqueue_user_supervise(ManualTask::UserGuardianSupervise(child));
      },
      | _ => {},
    }
  }

  /// Sends `child` a suspend for one of its parent's (`dungeon/Children.scala:339-347`).
  /// It asks for a run by itself, unless the parent starts the child later. The
  /// cell of the child catches what that throws (`dungeon/Dispatch.scala:151-153`).
  fn suspend_new_child(mailbox: &Arc<Mailbox<ActorCell>>, child: &ActorRef) {
    child.catch_send(mailbox, || {
      FailStartOnUnwind::guard(mailbox, |mailbox| match Mailbox::system_send(mailbox, SystemMessage::Suspend) {
        | Ok(dispatched) => child.report_unless(dispatched, mailbox),
        | Err(refused) => mailbox.route_refused_system(refused, child.clone()),
      });
    });
  }

  /// Starts an actor that others can find by now (`dungeon/Children.scala:349`,
  /// `dungeon/Dispatch.scala:130-134`): its dispatcher registers it, and then its
  /// mailbox asks for the first run (`dispatch/AbstractDispatcher.scala:196-199`).
  /// An actor whose `register` panics waits with its `Create` for the next message.
  fn start_installed_actor(&self, mailbox: &Arc<Mailbox<ActorCell>>, parent: Option<&ActorRef>, self_ref: &ActorRef) {
    mailbox.observer.notify_registered();
    FailStartOnUnwind::guard(mailbox, Mailbox::attach);
    // A guardian has no turn and logs here.
    if parent.and_then(ActorRef::mailbox_endpoint).is_none() {
      if let Some(guardian) = self.guardian_at(&self_ref.path().parent()) {
        self.publish_now_supervising(&guardian, self_ref);
      }
    }
  }

  /// Installs `actor` below `parent`, or below `/user` without one, and starts
  /// it unless its parent does that later.
  ///
  /// The order is the one of Pekko's `makeChild` once the name is reserved
  /// (`dungeon/Children.scala:319-350`): `Create`, or the request to the parent;
  /// one suspend for each of the parent's; the place under the name; the start.
  /// Upstream the child exists from `Create` on. Whoever runs an actor here needs
  /// its entry in the table of all actors, so the child enters it before
  /// anything can ask for a run.
  ///
  /// `recheck_parent` refuses an actor that starts at once when its parent has
  /// begun to stop since the name was reserved.
  pub(super) fn install_actor(
    &self,
    actor: NewActor<'_>,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    // A top-level actor is created without a parent handle; the user
    // guardian is the parent that creates it.
    let creator = parent.as_ref().unwrap_or_else(|| self.user_guardian());
    let self_ref = actor.self_ref.with_kind(actor.kind).with_parent(creator);
    let mut entry = Self::make_entry(
      &self_ref,
      parent.clone(),
      actor.props,
      actor.mailbox,
      #[cfg(feature = "test-support")]
      &strategy,
    );
    entry.deferred_pool = actor.pool;
    let mailbox = Arc::clone(&entry.mailbox);
    #[cfg(feature = "test-support")]
    if let Some(handle) = actor.handle {
      drop(mailbox.attach_handle(handle));
    }
    let (name, kind, parent) = (actor.name, actor.kind, parent.as_ref());
    let deferred = origin.is_deferred();
    if !deferred {
      self.queue_create(&mailbox, parent, &self_ref);
    }
    // A child with nothing left to wait for takes its place in the section that
    // gives it its entry: `/user` has no cell, and finds its children in the tree.
    let suspend_count = || parent.and_then(ActorRef::mailbox_endpoint).map_or(0, |parent| parent.suspend_count());
    let is_ready = !deferred && suspend_count() == 0;
    let refused = self.inner.with(|s| {
      if let Err(error) = self.check_parent_takes(s, parent, kind, origin, recheck_parent) {
        return Some((error, entry, name));
      }
      Self::commit_actor_entry(s, parent, &self_ref, &strategy, origin, entry);
      if is_ready {
        name.init_child(self_ref.clone());
      } else {
        name.note_child(self_ref.clone());
      }
      None
    });
    if let Some((error, entry, name)) = refused {
      drop(mailbox.close());
      if let Some(pool) = entry.deferred_pool {
        pool.abandon();
      }
      drop(name);
      return Err(error.into());
    }
    if deferred {
      self.ask_to_supervise(parent, origin, &self_ref);
    }
    if !is_ready {
      for _ in 0..suspend_count() {
        Self::suspend_new_child(&mailbox, &self_ref);
      }
      self.tree.init_child(&self_ref);
    }
    if !deferred {
      self.start_installed_actor(&mailbox, parent, &self_ref);
    }
    Ok(self_ref)
  }

  /// Checks that `parent` can take a new actor, in the section that gives the
  /// actor its entry. Upstream nothing is refused any more once the name is
  /// reserved (`dungeon/Children.scala:316-350`).
  ///
  /// A parent that has begun to stop leaves an actor that it would start later
  /// unstarted, so only one that has ended refuses it.
  fn check_parent_takes(
    &self,
    s: &mut ExecutorState,
    parent: Option<&ActorRef>,
    kind: ActorRefKind,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<(), IllegalStateException> {
    if self.is_terminated() {
      return Err(IllegalStateException::terminating());
    }
    if origin.is_deferred() {
      let has_ended = parent.is_some_and(ActorRef::mailbox_is_closed);
      return if has_ended { Err(IllegalStateException::terminating()) } else { Ok(()) };
    }
    if !recheck_parent {
      return Ok(());
    }
    let Some(parent) = parent else {
      let is_down = s.lifecycle.is_down(Guardian::User);
      return if is_down { Err(IllegalStateException::terminating()) } else { Ok(()) };
    };
    if let Some(family) = s.parent_entry(parent) {
      if family.is_terminating() {
        s.hook_child_creation_refused.insert(parent.key());
        return Err(IllegalStateException::terminating());
      }
      return Ok(());
    }
    // Only a test actor may be the first child of its parent.
    if kind.is_test_actor() && (s.actors.contains_key(&parent.key()) || self.is_guardian(parent)) {
      return Ok(());
    }
    Err(IllegalStateException::terminating())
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
    // `actorOf` looks at the form of the name before `makeChild` looks at the
    // parent (`dungeon/Children.scala:61-62`).
    validate_actor_name(name)?;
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

  /// Makes the checks shared by every named entry, once the form of `name` is
  /// known to be valid.
  pub(super) fn check_named_child(
    &self,
    parent: &ActorRef,
    name: &str,
    deferred: bool,
  ) -> Result<(), ActorCreationError> {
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
    if name_taken_in_parent {
      return Err(InvalidActorNameException::name_taken(name).into());
    }
    Ok(())
  }

  /// Checks that `parent` takes a new child.
  ///
  /// Only an actor has children, as only `ActorCell` has Pekko's `actorOf`
  /// (`dungeon/Children.scala:59-66`). A function reference has no cell
  /// (`ActorRef.scala:858-862`).
  pub(super) fn check_new_child(&self, parent: &ActorRef) -> Result<(), ActorCreationError> {
    let checked = self.inner.with(|s| match s.parent_entry(parent) {
      | Some(entry) if entry.is_terminating() => Some(Err(IllegalStateException::terminating().into())),
      | Some(_) => Some(Ok(())),
      | None => s.function_refs.contains(parent).then(|| {
        let refusal = format!("{} is not an actor, so it cannot have children", parent.path());
        Err(IllegalStateException::new(refusal).into())
      }),
    });
    match checked {
      | Some(checked) => checked,
      | None if self.is_live(parent) || self.is_guardian(parent) => Ok(()),
      | None => Err(IllegalStateException::terminating().into()),
    }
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
    self.check_new_child(parent)?;
    // A guardian without a cell attaches the child as `attachChild` does
    // (`async = true`, `dungeon/Children.scala:63-66`): the handle returns at
    // once and the guardian starts the child in its own turn.
    let is_attached = self.builtin_user_guardian() == Some(parent) || parent == &self.system_guardian;
    let origin = if is_attached { SpawnOrigin::Attach } else { SpawnOrigin::External };
    let path = match name {
      | Some(name) => {
        self.check_named_child(parent, name, true)?;
        parent.path().with_child(name)
      },
      | None => self.next_child_path(parent),
    };
    let draft = self.draft(path, props, Some(parent))?;
    let child = self.spawn_child_at(parent, draft, strategy, origin, name.is_some())?;
    // `/` has no turn in which it could start the child, or fail with it.
    if origin == SpawnOrigin::External && parent.mailbox_endpoint().is_none() {
      if let Err(payload) = catch_unwind(|| self.point_child(child.key())) {
        self.abort_unstarted_child(child.key());
        resume_panic(payload);
      }
      self.publish_now_supervising(parent, &child);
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

  /// Handles a child's `Supervise` in the run of its parent `cell`
  /// (`ActorCell.scala:712-733`): a parent that stops leaves the child
  /// unstarted. Any other puts it in its place, starts it and logs
  /// `now supervising`.
  ///
  /// A start that panics fails the parent (`ActorCell.scala:541-544`). The child
  /// then keeps its name and never starts, and the parent does not wait for it
  /// (`dungeon/Children.scala:132-146`).
  pub(super) fn handle_supervise(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, child: &ActorRef) {
    let parent = cell.self_ref();
    if self.is_terminating(&parent) {
      self.abort_unstarted_child(child.key());
      return;
    }
    self.tree.init_child(child);
    match catch_unwind(|| self.point_child(child.key())) {
      | Ok(()) => self.publish_now_supervising(&parent, child),
      | Err(payload) => self.fail_with_panic(cell, mailbox, payload),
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
      if let Some(failure) = mailbox.build_unstarted_queue(refused, || child.report_unless(false, &mailbox)) {
        Self::hold_creation_failure(&mailbox, Some(failure));
        drop(pool);
        child.clear_routed_routees();
        FailStartOnUnwind::guard(&mailbox, Mailbox::point_and_enqueue_create);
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
            FailStartOnUnwind::guard(&mailbox, Mailbox::point_and_enqueue_create);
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
      child.open_routing_if_empty_after(|| {
        FailStartOnUnwind::guard(&mailbox, Mailbox::point_and_enqueue_create);
      });
    }
  }

  /// Returns the path for the next unnamed child of `parent`, under the name
  /// Pekko's `randomName` gives it.
  pub(super) fn next_child_path(&self, parent: &ActorRef) -> ActorPath {
    let name = self.inner.with(|s| match s.actors.get_mut(&parent.key()) {
      | Some(entry) => entry.child_names.next_child(),
      | None => s.entryless_child_names.entry(parent.key()).or_default().next_child(),
    });
    parent.path().child(name)
  }
}
