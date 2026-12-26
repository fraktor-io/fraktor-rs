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

//! One actor inside the executor, with the behaviour it runs.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::format;
use alloc::vec::Vec;
#[cfg(feature = "test-support")]
use core::any::Any;

#[cfg(feature = "test-support")]
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::supervision::{run_actor_hook, ActorError, DeathPactException, FailureCause, HookOutcome};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::dispatch_settings::CapacityLimit,
  actor::BeforeInstallToken,
  actor::DeliveryToken,
  actor::{
    timer::{TimerInterceptOutcome, TimerMsgHeader, TimerScheduler, TimerSchedulerImpl},
    Actor, ActorContext, BehaviorStack, Props,
  },
  dispatch::SystemMessage,
  executor::{FailedMessage, SharedTables},
  message::{Envelope, Message},
  sync::Arc,
};

use super::cell::{CellActivity, CellFrame, CellSetup, CreationFailure};
use super::timing::NotInfluenceSnapshot;
use alloc::collections::btree_map::Entry;
use alloc::vec;
use core::mem;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::PanicPayload;

#[cfg(test)]
#[path = "actor_cell_test.rs"]
mod tests;

/// A reply to send to `reply_to` after the actor it was registered on stops.
pub(crate) struct DeferredReply {
  pub(crate) reply_to: ActorRef,
  pub(crate) message: Message,
}

/// The per-actor mutable state lent to [`ActorContext`] while a message or
/// lifecycle hook runs.
pub(crate) struct CellLocalState {
  pub(crate) death_watch: DeathWatch,
  pub(crate) stash: Vec<(u64, Envelope)>,
  pub(crate) capacities: (CapacityLimit, CapacityLimit),
  pub(crate) deferred_replies: Vec<DeferredReply>,
  pub(crate) timers: Option<TimerSchedulerImpl>,
}

impl CellLocalState {
  pub(crate) fn new(capacities: (CapacityLimit, CapacityLimit)) -> Self {
    Self { death_watch: DeathWatch::new(), stash: Vec::new(), capacities, deferred_replies: Vec::new(), timers: None }
  }

  pub(crate) fn cancel_all_timers(&mut self) {
    if let Some(timers) = self.timers.as_mut() {
      timers.cancel_all();
    }
  }

  /// Resets all per-incarnation state owned by the cell at lifecycle
  /// boundaries (`create_now`, `fault_create`, `finish_recreate`, `run_post_stop`).
  /// Add any new incarnation-scoped field cleanup here so every transition
  /// clears it consistently.
  pub(crate) fn reset_incarnation(&mut self) {
    if let Some(mut timers) = self.timers.take() {
      timers.cancel_all();
    }
  }

  pub(crate) fn intercept_timer_msg(&mut self, header: &TimerMsgHeader) -> TimerInterceptOutcome {
    self.timers.as_mut().map_or(TimerInterceptOutcome::Removed, |timers| timers.intercept_timer_msg(header))
  }
}

/// The key of one watched actor: its identifier, generation, and the address
/// of its delivery endpoint.
///
/// The endpoint identity keeps a detached no-op reference with the same
/// identifier and generation as a stopped actor distinct from the stopped
/// actor itself, which is what the UID-clash case needs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) struct WatchKey(u64, u32, usize);

impl WatchKey {
  /// Builds the key of one watched actor.
  pub(crate) fn new(id: u64, generation: u32, endpoint: usize) -> Self {
    Self(id, generation, endpoint)
  }
}

/// The first termination value for a watched actor and its delivery state.
pub(crate) enum TerminatedNotice {
  /// The end of the system does not wait for it: the mailbox refused it, or a
  /// team shares the queue and another member may take it.
  Uncounted(Option<Message>),
  /// It is in the mailbox of the watcher, and the end of the system waits
  /// until the watcher has taken it.
  Queued(Option<Message>),
}

impl TerminatedNotice {
  pub(crate) fn is_queued(&self) -> bool {
    matches!(self, Self::Queued(_))
  }

  pub(crate) fn into_custom(self) -> Option<Message> {
    match self {
      | Self::Uncounted(custom) | Self::Queued(custom) => custom,
    }
  }
}

/// What an `unwatch` takes out of a [`DeathWatch`]: the registration, and the notice
/// that is still queued.
pub(crate) type RemovedWatch = (Option<(ActorRef, Option<Message>)>, Option<TerminatedNotice>);

/// The DeathWatch state of one cell (Pekko's `dungeon.DeathWatch`).
///
/// The watcher keeps its registrations and the first termination values.
/// The watchee keeps the actors to tell when it stops.
#[derive(Default)]
pub(crate) struct DeathWatch {
  /// Pekko's `watching`: watched actor to its handle and optional custom
  /// notice.
  watching: BTreeMap<WatchKey, (ActorRef, Option<Message>)>,
  /// Pekko's `watchedBy`: the watchers of this cell.
  watched_by: BTreeMap<WatchKey, ActorRef>,
  /// Pekko's `terminatedQueued` with the delivery state used for accounting.
  terminated_notices: BTreeMap<WatchKey, TerminatedNotice>,
}

impl DeathWatch {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Returns the registration for `key`, when this actor watches it.
  pub(crate) fn watching_entry(&self, key: &WatchKey) -> Option<&(ActorRef, Option<Message>)> {
    self.watching.get(key)
  }

  /// Registers `reference` as watched with `message`, replacing any existing
  /// registration for the key.
  pub(crate) fn insert_watching(&mut self, key: WatchKey, reference: ActorRef, message: Option<Message>) {
    self.watching.insert(key, (reference, message));
  }

  /// Registers `watchee` for the plain `Terminated` notice. Returns `Ok(true)` for a
  /// new registration and `Ok(false)` when this actor already waits for that notice.
  ///
  /// # Errors
  ///
  /// Returns the notice of its own that `watchee` is already watched with, which stays
  /// registered (`dungeon/DeathWatch.scala:126-132`).
  pub(crate) fn register_plain_watch(&mut self, watchee: &ActorRef) -> Result<bool, Message> {
    let key = watchee.watch_key();
    match self.watching.get(&key) {
      | None => {
        self.insert_watching(key, watchee.clone(), None);
        Ok(true)
      },
      | Some((_, None)) => Ok(false),
      | Some((_, Some(notice))) => Err(notice.clone()),
    }
  }

  /// Returns whether this actor watches `key`.
  pub(crate) fn is_watching(&self, key: &WatchKey) -> bool {
    self.watching.contains_key(key)
  }

  /// Removes the registration for `key`, returning the watched handle and
  /// its custom notice.
  pub(crate) fn remove_watching(&mut self, key: &WatchKey) -> Option<(ActorRef, Option<Message>)> {
    self.watching.remove(key)
  }

  /// Takes every registration, leaving this actor watching nothing.
  pub(crate) fn take_watching(&mut self) -> vec::Vec<(ActorRef, Option<Message>)> {
    mem::take(&mut self.watching).into_values().collect()
  }

  /// Records `watcher` as watching this cell and returns the previous handle.
  pub(crate) fn insert_watched_by(&mut self, key: WatchKey, watcher: ActorRef) -> Option<ActorRef> {
    self.watched_by.insert(key, watcher)
  }

  /// Removes `key` from the watchers of this cell and returns its handle.
  pub(crate) fn remove_watched_by(&mut self, key: &WatchKey) -> Option<ActorRef> {
    self.watched_by.remove(key)
  }

  /// Takes every watcher, leaving none.
  pub(crate) fn take_watchers(&mut self) -> vec::Vec<ActorRef> {
    mem::take(&mut self.watched_by).into_values().collect()
  }

  /// Keeps the first value for `key` without counting its notice as queued.
  pub(crate) fn retain_uncounted(&mut self, key: WatchKey, message: &mut Option<Message>) {
    self.terminated_notices.entry(key).or_insert_with(|| TerminatedNotice::Uncounted(message.take()));
  }

  /// Records acceptance and returns whether this key now counts as queued.
  /// Keeps the first value and leaves any unused message with the caller.
  pub(crate) fn queue_terminated(&mut self, key: WatchKey, message: &mut Option<Message>) -> bool {
    match self.terminated_notices.entry(key) {
      | Entry::Vacant(slot) => {
        slot.insert(TerminatedNotice::Queued(message.take()));
        true
      },
      | Entry::Occupied(mut slot) => {
        let TerminatedNotice::Uncounted(custom) = slot.get_mut() else {
          return false;
        };
        let custom = custom.take();
        slot.insert(TerminatedNotice::Queued(custom));
        true
      },
    }
  }

  /// Takes the first value of `key` and its delivery state.
  pub(crate) fn take_terminated(&mut self, key: &WatchKey) -> Option<TerminatedNotice> {
    self.terminated_notices.remove(key)
  }

  /// Takes every termination record for accounting and disposal.
  pub(crate) fn take_terminated_notices(&mut self) -> BTreeMap<WatchKey, TerminatedNotice> {
    mem::take(&mut self.terminated_notices)
  }
}

/// An actor that the executor owns and drives.
///
/// Mirrors the mailbox-and-actor pair that an `org.apache.pekko.actor.ActorCell`
/// keeps: the executor owns the behaviour, the behaviour stack that `become`
/// installs, the recipe that created it, and the handle, and lends the context
/// out only while a message is being handled. The recipe is kept so the cell
/// can be re-created after a failure, as a parent does for its child.
pub(crate) struct ActorCell {
  behavior: Option<Box<dyn Actor>>,
  stack: BehaviorStack,
  self_ref: ActorRef,
  parent: Option<ActorRef>,
  props: Props,
  /// The strategy the actor was started under, which a test actor attached
  /// to this actor before it has a child of its own is supervised by.
  #[cfg(feature = "test-support")]
  strategy: SupervisorStrategy,
  failed_start: bool,
  failed_fatally: bool,
  failed_message: Option<FailedMessage>,
  /// What went wrong with the mailbox, which the first `Create` raises.
  creation_failure: Option<CreationFailure>,
  /// Per-actor mutable state lent to `ActorContext` (DeathWatch, stash,
  /// capacities, and deferred stop-and-reply messages).
  pub(crate) local: CellLocalState,
  /// How many messages were handed to this actor so far. Only the run that
  /// holds the cell counts, and a restart goes on with the number, so an entry
  /// that the stash keeps over a restart never has the number of a later one.
  deliveries: u64,
  /// System messages set aside while suspended or waiting for children.
  pub(crate) system_stash: VecDeque<SystemMessage>,
  /// The child whose failure this actor's recorded failure answers for, or
  /// the actor itself for its own failure.
  perpetrator: Option<ActorRef>,
  /// What the executor's entry of this actor reads without the executor's
  /// lock.
  activity: Arc<CellActivity>,
  /// The `NotInfluenceReceiveTimeout` types this cell looks messages up in.
  not_influence: NotInfluenceSnapshot,
  /// Restarts used when a parent without a child table (guardian) decides.
  #[cfg(feature = "test-support")]
  handle: Option<ActorHandle>,
}

impl ActorCell {
  /// Creates a cell before the actor exists, so the executor can build the
  /// actor under a catcher that already belongs to a cell.
  pub(super) fn pending(
    self_ref: ActorRef,
    parent: Option<ActorRef>,
    props: Props,
    setup: CellSetup,
    activity: Arc<CellActivity>,
  ) -> Self {
    let creation_failure = setup
      .wrong_queue
      .map(|problem| CreationFailure::WrongQueue(format!("{}: Actor [{self_ref}] {problem}", self_ref.path())));
    Self {
      behavior: None,
      stack: BehaviorStack::new(),
      self_ref,
      parent,
      props,
      #[cfg(feature = "test-support")]
      strategy: SupervisorStrategy::default_strategy(),
      failed_start: false,
      failed_fatally: false,
      failed_message: None,
      creation_failure,
      local: CellLocalState::new(setup.capacities),
      deliveries: 0,
      system_stash: VecDeque::new(),
      perpetrator: None,
      activity,
      not_influence: NotInfluenceSnapshot::empty(),
      #[cfg(feature = "test-support")]
      handle: None,
    }
  }

  /// Attaches the handle a test started this actor through, which the
  /// executor's test-support face writes into as the actor starts,
  /// restarts, and stops.
  #[cfg(feature = "test-support")]
  pub(crate) fn set_handle(&mut self, handle: ActorHandle) {
    self.handle = Some(handle);
  }

  /// Returns the handle a test started this actor through, when one is
  /// attached.
  #[cfg(feature = "test-support")]
  pub(crate) fn handle(&self) -> Option<&ActorHandle> {
    self.handle.as_ref()
  }

  /// Takes the snapshot the current instance publishes for a test's
  /// probe, or `None` when it publishes none.
  #[cfg(feature = "test-support")]
  pub(crate) fn probe_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    self.behavior.as_ref().and_then(|behavior| behavior.underlying_snapshot())
  }

  /// Returns the key of the actor's entry in the executor.
  pub(crate) fn key(&self) -> (u64, u32) {
    self.self_ref.key()
  }

  /// Returns what this cell shares with the executor's entry of its actor.
  pub(super) fn activity(&self) -> &CellActivity {
    &self.activity
  }

  /// Enters a frame of a lifecycle hook of this cell's actor.
  pub(super) fn enter_hook_frame(&self) -> CellFrame<Arc<CellActivity>> {
    CellFrame::enter(Arc::clone(&self.activity))
  }

  /// Returns this cell's copy of the `NotInfluenceReceiveTimeout` types.
  pub(super) fn not_influence_snapshot(&mut self) -> &mut NotInfluenceSnapshot {
    &mut self.not_influence
  }

  /// Returns the handle of the actor that this cell runs.
  pub(crate) fn self_ref(&self) -> ActorRef {
    self.self_ref.clone()
  }

  /// Returns the handle of the actor that started this actor, when it has one.
  pub(crate) fn parent(&self) -> Option<ActorRef> {
    self.parent.clone()
  }

  /// Records the strategy the actor was started under.
  #[cfg(feature = "test-support")]
  pub(crate) fn with_strategy(mut self, strategy: SupervisorStrategy) -> Self {
    self.strategy = strategy;
    self
  }

  /// Returns the strategy the actor was started under.
  #[cfg(feature = "test-support")]
  pub(crate) fn strategy(&self) -> &SupervisorStrategy {
    &self.strategy
  }

  /// Returns whether the recipe has built the behaviour for this cell.
  ///
  /// A cell that never finishes `pre_start` has no behaviour, and Pekko does not
  /// run `handleChildTerminated` for such a parent.
  pub(crate) fn is_created(&self) -> bool {
    self.behavior.is_some()
  }

  /// Takes the behaviour stack out of the cell so the executor can lend it to
  /// the context while the actor runs.
  pub(crate) fn take_stack(&mut self) -> BehaviorStack {
    mem::replace(&mut self.stack, BehaviorStack::new())
  }

  /// Puts the behaviour stack back after the actor has run.
  pub(crate) fn restore_stack(&mut self, stack: BehaviorStack) {
    self.stack = stack;
  }

  /// Takes the per-actor context state out of the cell so a lifecycle hook
  /// can lend it to `ActorContext`.
  pub(crate) fn take_local_state(&mut self) -> CellLocalState {
    let capacities = self.local.capacities;
    mem::replace(&mut self.local, CellLocalState::new(capacities))
  }

  /// Puts the per-actor context state back after the hook has run.
  pub(crate) fn restore_local_state(&mut self, local: CellLocalState) {
    self.local = local;
  }

  /// Returns whether this cell currently watches `target`.
  pub(crate) fn is_watching_target(&self, target: &ActorRef) -> bool {
    self.local.death_watch.is_watching(&target.watch_key())
  }

  /// Returns the DeathWatch state of this cell to change.
  pub(crate) fn death_watch_mut(&mut self) -> &mut DeathWatch {
    &mut self.local.death_watch
  }

  /// Takes every stashed envelope out of this cell.
  pub(crate) fn take_stash(&mut self) -> Vec<(u64, Envelope)> {
    mem::take(&mut self.local.stash)
  }

  /// Returns whether this cell has deferred stop-and-reply messages queued.
  pub(crate) fn has_deferred_replies(&self) -> bool {
    !self.local.deferred_replies.is_empty()
  }

  /// Takes every deferred reply out of this cell.
  pub(crate) fn take_deferred_replies(&mut self) -> Vec<DeferredReply> {
    mem::take(&mut self.local.deferred_replies)
  }

  /// Validates an incoming timer header against this cell's active timer
  /// scheduler and unwraps the original user message when still valid.
  pub(crate) fn intercept_timer_msg(&mut self, header: &TimerMsgHeader) -> TimerInterceptOutcome {
    self.local.intercept_timer_msg(header)
  }

  /// Appends a system message to this cell's system stash.
  pub(crate) fn push_system_stash(&mut self, message: SystemMessage) {
    self.system_stash.push_back(message);
  }

  /// Returns whether this cell has set a system message aside.
  pub(crate) fn has_system_stash(&self) -> bool {
    !self.system_stash.is_empty()
  }

  /// Drains every stashed system message in FIFO order.
  pub(crate) fn drain_system_stash(&mut self) -> Vec<SystemMessage> {
    self.system_stash.drain(..).collect()
  }

  /// Returns the perpetrator recorded for this cell's current failure.
  pub(crate) fn perpetrator(&self) -> Option<&ActorRef> {
    self.perpetrator.as_ref()
  }

  /// Records or clears the perpetrator of this cell's current failure.
  pub(crate) fn set_perpetrator(&mut self, perpetrator: Option<ActorRef>) {
    self.perpetrator = perpetrator;
  }

  /// Takes the perpetrator recorded for this cell's current failure.
  pub(crate) fn take_perpetrator(&mut self) -> Option<ActorRef> {
    self.perpetrator.take()
  }

  /// Returns whether this cell's recorded failure answers for a child.
  pub(crate) fn is_escalation(&self) -> bool {
    self.perpetrator.as_ref().is_some_and(|p| p != &self.self_ref)
  }

  /// Builds the behaviour from the recipe and runs its `pre_start`.
  ///
  /// The stack starts empty, so a `change_behavior` in `pre_start` installs the
  /// frame that answers the first message; with none installed the initial
  /// `receive` answers, as Pekko's `newActor` does when the stack is empty.
  ///
  /// The strategy the behaviour applies to its own children is read from
  /// `Actor::supervisor_strategy` and registered with the executor before
  /// `pre_start`, so a child that `pre_start` starts is placed under it. A
  /// parent table entry made for this start (`entry_is_new`) already has the
  /// default strategy.
  pub(crate) fn create(&mut self, context: &mut ActorContext<'_>, entry_is_new: bool) -> Result<(), ActorError> {
    let mut behavior = self.props.create_actor(context);
    let strategy = behavior.supervisor_strategy();
    if !(entry_is_new && strategy.is_default()) {
      context.register_parent_strategy(strategy);
    }
    behavior.pre_start(context)?;
    self.behavior = Some(behavior);
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      handle.mark_started();
    }
    Ok(())
  }

  /// Returns a number that tells one delivery to this actor apart from every
  /// other one to it, which is all that `stash` compares
  /// (`Stash.scala:183-186` compares the envelope with the last one put aside).
  pub(crate) fn next_delivery(&mut self) -> u64 {
    self.deliveries += 1;
    self.deliveries
  }

  /// Hands one message from `sender` to the current behaviour, under
  /// `catcher` when there is one. The delivery's frame covers asking the actor
  /// whether to keep a copy too, so the actor reads as running while it answers.
  ///
  /// Returns `None` when nothing is left to do, and otherwise how the handling
  /// ended, with the record that a failure leaves. The context holds the one
  /// copy that both `stash` and `pre_restart` are served from, as both read
  /// Pekko's `currentMessage` (`Stash.scala:182`, `FaultHandling.scala:101`),
  /// and hands it to the record at the end.
  ///
  /// `current` is the current message when it is not `message` itself.
  ///
  /// The context borrows the cell's own handle and behaviour stack, so the
  /// delivery copies neither, and a failure or panic that unwinds out of it
  /// leaves the stack in the cell.
  pub(crate) fn receive(
    &mut self,
    shared: &SharedTables,
    message: Message,
    current: Option<Message>,
    sender: ActorRef,
    catcher: Option<&dyn FailureCatcher>,
  ) -> Option<(HookOutcome, Option<DeathPactException>, FailedMessage)> {
    let delivery = self.next_delivery();
    let Self { behavior, stack, self_ref, local, activity, .. } = self;
    let frame = CellFrame::enter(&**activity);
    let behavior = behavior.as_deref_mut()?;
    let retains = behavior.retains_message_during_receive();
    let moved_type = if retains { "" } else { current.as_ref().unwrap_or(&message).payload_type_name() };
    let kept = retains.then(|| (current.unwrap_or_else(|| message.clone()), delivery));
    let mut context = ActorContext::with_current_message(self_ref, sender, shared, stack, local, kept);
    let mut message = Some(message);
    let outcome = run_actor_hook(catcher, false, || match message.take() {
      | Some(message) => context.run_behavior(behavior, message),
      | None => Ok(()),
    });
    behavior.leave_delivery(DeliveryToken::new());
    let (sender, death_pact, kept) = context.into_outcome_parts();
    // The copy may be the last one, and what the user drops with it runs after
    // the frame.
    drop(frame);
    if matches!(outcome, HookOutcome::Completed) {
      return None;
    }
    let message = kept.map(|(message, _)| message);
    let message_type = message.as_ref().map_or(moved_type, Message::payload_type_name);
    Some((outcome, death_pact, FailedMessage { sender, message, delivery, message_type, is_child_failure: false }))
  }

  /// Runs `pre_restart` on the current behaviour.
  pub(crate) fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if let Some(behavior) = self.behavior.as_mut() {
      behavior.pre_restart(context, reason, message)?;
    }
    Ok(())
  }

  /// Replaces the behaviour with a fresh instance from the recipe and runs its
  /// `post_restart` with `reason`, the cause the restart answered, as Pekko's
  /// `finishRecreate` calls `postRestart(cause)`.
  ///
  /// The executor clears the behaviour stack before it calls this, as Pekko's
  /// `clearActorFields` does, so a `become` from before the restart is gone and
  /// the initial `receive` answers again. Mirrors what Pekko does for a
  /// restarted child: the old instance is discarded, the recipe creates the
  /// next one, and `postRestart` runs on it before any further message is
  /// handled. The handle stays the same, so a handle taken before the restart
  /// reaches the new instance. Like `create`, this registers the re-created
  /// instance's child-facing strategy from `Actor::supervisor_strategy` right
  /// after the recipe builds it and before `post_restart` runs, so the strategy
  /// is built from the fields the recipe sets, as Pekko evaluates
  /// `supervisorStrategy` when it constructs the instance.
  pub(crate) fn restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    context.ensure_parent_entry();
    let mut behavior = self.props.create_actor(context);
    behavior.initialize_before_install(context, BeforeInstallToken::new())?;
    context.register_parent_strategy(behavior.supervisor_strategy());
    self.behavior = Some(behavior);
    if let Some(behavior) = self.behavior.as_mut() {
      behavior.post_restart(context, reason)?;
    }
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      handle.note_restart();
    }
    Ok(())
  }

  /// Runs the context-carrying stop hook on the behaviour, if the actor was
  /// created.
  ///
  /// The hook defaults to `post_stop`, so a behaviour that only overrides
  /// `post_stop` keeps working, while a behaviour that needs the message's
  /// original sender in `post_stop_with_context` receives it. This is the hook
  /// the stop path runs, so the failing child's original sender reaches only
  /// it.
  pub(crate) fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(behavior) = self.behavior.as_mut() {
      behavior.post_stop_with_context(context)?;
    }
    Ok(())
  }

  /// Returns whether a restart of this cell failed in its recipe or in
  /// `post_restart`, which Pekko's `finishRecreate` marks by setting the
  /// cell's fatal failure state.
  ///
  /// A fatally failed cell skips the next `pre_restart`, as Pekko's
  /// `faultRecreate` does for an actor in this state: the hook belongs to
  /// the failed restart, and the instance installed in the cell keeps its
  /// `post_stop` for the stop a later decision may send. The state is not
  /// cleared by a later successful restart or by the clearing of the
  /// ordinary failure record.
  pub(crate) fn is_failed_fatally(&self) -> bool {
    self.failed_fatally
  }

  /// Records that a restart of this cell failed in its recipe or in
  /// `post_restart`.
  pub(crate) fn mark_failed_fatally(&mut self) {
    self.failed_fatally = true;
  }

  /// Returns whether the start of this cell failed: the mark that there
  /// is no instance, which a retry of the start clears.
  pub(crate) fn has_failed_start(&self) -> bool {
    self.failed_start
  }

  /// Keeps what the mailbox queue threw, for the first `Create` to raise as
  /// the failure of the actor's initialization.
  pub(crate) fn fail_creation(&mut self, payload: PanicPayload) {
    self.creation_failure = Some(CreationFailure::Queue(payload));
  }

  /// Takes what went wrong with the mailbox, once.
  pub(crate) fn take_creation_failure(&mut self) -> Option<CreationFailure> {
    self.creation_failure.take()
  }

  /// Records that the start failed.
  pub(crate) fn record_start_failure(&mut self) {
    self.failed_start = true;
  }

  /// Forgets the failed start, as a retry of the start does, and returns
  /// whether there was one.
  pub(crate) fn take_start_failure(&mut self) -> bool {
    mem::take(&mut self.failed_start)
  }

  /// Returns the sender stored in the cell's [`FailedMessage`], if any.
  ///
  /// A child's `Failed` system message records the child as the sender.
  /// The contexts for `pre_restart`, `post_stop`, and the child-terminated
  /// hook use this sender.
  pub(crate) fn failed_sender(&self) -> Option<ActorRef> {
    self.failed_message.as_ref().map(|failed| failed.sender.clone())
  }

  /// Returns the sender of the retained system failure, if there is one.
  pub(crate) fn failed_envelope_child(&self) -> Option<ActorRef> {
    self.failed_message.as_ref().filter(|failed| failed.is_child_failure).map(|failed| failed.sender.clone())
  }

  /// Returns the message whose handling failed, which `pre_restart` receives
  /// as its `message` argument (Pekko's `optionalMessage` of `faultRecreate`).
  pub(crate) fn failed_message(&self) -> Option<Message> {
    self.failed_message.as_ref().and_then(|failed| failed.message.clone())
  }

  /// Returns the failed message paired with its original delivery ID, so
  /// `pre_restart` and `post_stop_with_context` keep it as the current
  /// message for `ActorContext::stash`.
  pub(crate) fn failed_current_message(&self) -> Option<(Message, u64)> {
    self.failed_message.as_ref().and_then(|failed| failed.message.clone().map(|message| (message, failed.delivery)))
  }

  /// Returns the name of the type of the message whose handling failed,
  /// which a `PreRestartException` names beside the original cause
  /// (Pekko's `optionalMessage` of `faultRecreate`). Kept in the same
  /// record as [`failed_sender`](Self::failed_sender).
  pub(crate) fn failed_message_type(&self) -> Option<&'static str> {
    self.failed_message.as_ref().map(|failed| failed.message_type)
  }

  /// Gives back the message of the record and what it holds of the user's, and
  /// keeps its sender. A built-in guardian shows its hook only the sender.
  pub(crate) fn release_failed_payload(&mut self) {
    let message = self.failed_message.as_mut().and_then(|failed| failed.message.take());
    drop(message);
  }

  /// Records or clears the failed message as one record.
  pub(crate) fn set_failed_message(&mut self, failed_message: Option<FailedMessage>) {
    self.failed_message = failed_message;
  }
}
