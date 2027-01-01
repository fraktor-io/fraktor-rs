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
use core::cmp::Ordering;

#[cfg(feature = "test-support")]
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::supervision::{
  run_actor_hook, ActorError, DeathPactError, FailureCause, FailureDescriptions, HookOutcome,
};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::actor_ref::ActorRef,
  actor::dispatch_settings::CapacityLimit,
  actor::BeforeInstallToken,
  actor::DeliveryToken,
  actor::{
    timer::{TimerInterceptOutcome, TimerMsgHeader, TimerSchedulerImpl},
    Actor, ActorContext, BehaviorStack, Props,
  },
  dispatch::SystemMessage,
  drop_one_by_one::DropOneByOne,
  execution_host,
  executor::{FailedMessage, Leftover, SharedTables},
  message::{Envelope, Message},
  sync::Arc,
};

use super::cell::{CellActivity, CellFrame, CellSetup, CreationFailure, DiscardedMessages, Watching};
use super::timing::NotInfluenceSnapshot;
use alloc::vec;
use core::mem;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::PanicPayload;

#[cfg(test)]
#[path = "actor_cell_test.rs"]
mod tests;

/// The five user-holding fields taken out of an [`ActorCell`] for termination
/// drop (`behavior`, `stack`, `local.props`, `local.stash`, `failed_message`). The
/// failed message comes with the system messages that the cell has set aside, and
/// both are taken apart, because one failure may hold several errors.
pub(crate) type TerminationValues =
  (Option<Box<dyn Actor>>, BehaviorStack, Props, DropOneByOne<Vec<(u64, Envelope)>>, DropOneByOne<Vec<Leftover>>);

/// A reply to send to `reply_to` after the actor it was registered on stops.
pub(crate) struct DeferredReply {
  pub(crate) reply_to: ActorRef,
  pub(crate) message: Message,
}

/// The failures of children, each with its child.
pub(crate) type ChildFailures = DropOneByOne<Vec<(ActorRef, FailureCause)>>;

/// What an incarnation leaves behind: the failures that it recorded for its
/// children, and its stash.
pub(crate) type EndedIncarnation = (ChildFailures, DropOneByOne<Vec<(u64, Envelope)>>);

/// The per-actor mutable state lent to [`ActorContext`] while a message or
/// lifecycle hook runs.
pub(crate) struct CellLocalState {
  /// The recipe of the actor, with its deployment applied.
  pub(crate) props: Props,
  pub(crate) death_watch: DeathWatch,
  pub(crate) stash: DropOneByOne<Vec<(u64, Envelope)>>,
  pub(crate) capacities: (CapacityLimit, CapacityLimit),
  pub(crate) deferred_replies: DropOneByOne<Vec<DeferredReply>>,
  pub(crate) timers: Option<TimerSchedulerImpl>,
  /// Per-incarnation child failures recorded by a stateless supervision
  /// decider for watched children, allocated only when a watched child fails. The box
  /// keeps this field to one pointer (8 B and not 24 B) until then.
  pub(crate) child_failures: Option<Box<ChildFailures>>,
  /// The messages that the actor is done with and that the kernel has yet to drop.
  pub(crate) discarded: DiscardedMessages,
}

impl CellLocalState {
  pub(crate) fn new(props: Props, capacities: (CapacityLimit, CapacityLimit), activity: Arc<CellActivity>) -> Self {
    let death_watch = DeathWatch::new(activity);
    Self {
      props,
      death_watch,
      stash: DropOneByOne::default(),
      capacities,
      deferred_replies: DropOneByOne::default(),
      timers: None,
      child_failures: None,
      discarded: DiscardedMessages::default(),
    }
  }

  /// Records the failure `cause` of `child`, and returns the one that it replaces.
  #[must_use = "the drop of a failure is code of the user"]
  pub(crate) fn record_child_failure(&mut self, child: ActorRef, cause: FailureCause) -> Option<FailureCause> {
    let list = self.child_failures.get_or_insert_default();
    if let Some((_, existing)) = list.iter_mut().find(|(recorded, _)| recorded == &child) {
      return Some(mem::replace(existing, cause));
    }
    list.push((child, cause));
    None
  }

  pub(crate) fn take_child_failure(&mut self, child: &ActorRef) -> Option<FailureCause> {
    let list = self.child_failures.as_deref_mut()?;
    list.iter().position(|(recorded, _)| recorded == child).map(|idx| list.swap_remove(idx).1)
  }

  /// Takes the recorded failures of the children out.
  #[must_use = "the drop of a failure is code of the user"]
  pub(crate) fn take_child_failures(&mut self) -> ChildFailures {
    self.child_failures.take().map(|failures| *failures).unwrap_or_default()
  }

  /// Takes the stash out.
  #[must_use = "the drop of a message is code of the user"]
  pub(crate) fn take_stash(&mut self) -> DropOneByOne<Vec<(u64, Envelope)>> {
    mem::take(&mut self.stash)
  }

  /// Resets all per-incarnation state owned by the cell at lifecycle
  /// boundaries (`create_now`, `fault_create`, `finish_recreate`, `run_post_stop`).
  /// Add any new incarnation-scoped field cleanup here so every transition
  /// clears it consistently.
  ///
  /// Every value may run code of the user as it is dropped, so the caller gets
  /// them. It has cancelled the timers: a panic of one that is left stays
  /// inside, and nobody hears of it.
  #[must_use = "the drop of a value is code of the user"]
  pub(crate) fn reset_incarnation(&mut self) -> EndedIncarnation {
    self.timers = None;
    (self.take_child_failures(), self.take_stash())
  }

  pub(crate) fn intercept_timer_msg(&mut self, header: &TimerMsgHeader) -> TimerInterceptOutcome {
    self.timers.as_mut().map_or(TimerInterceptOutcome::Removed, |timers| timers.intercept_timer_msg(header))
  }
}

impl Drop for CellLocalState {
  /// Drops what no transition has taken: a hook that unwinds takes the state
  /// lent to it along.
  fn drop(&mut self) {
    drop(self.reset_incarnation());
  }
}

/// The key of one watched or watching actor. Pekko keys its watches by the
/// equality of `ActorRef`, which is path and uid (`ActorRef.scala:181-184`).
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum WatchKey {
  /// An actor of a system in this process: its identifier, generation, and the
  /// address of its delivery endpoint.
  ///
  /// The endpoint identity keeps a detached no-op reference with the same
  /// identifier and generation as a stopped actor distinct from the stopped
  /// actor itself, which is what the UID-clash case needs.
  Local(u64, u32, usize),
  /// A remote actor: its path and uid. Each time a remote path is resolved, the
  /// reference gets an identifier and an endpoint of its own, so neither names
  /// the actor.
  Remote(ActorPath, i32),
}

impl Ord for WatchKey {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self, other) {
      | (Self::Local(id, generation, endpoint), Self::Local(other_id, other_generation, other_endpoint)) => {
        (id, generation, endpoint).cmp(&(other_id, other_generation, other_endpoint))
      },
      | (Self::Remote(path, uid), Self::Remote(other_path, other_uid)) => {
        uid.cmp(other_uid).then_with(|| path.identity_cmp(other_path))
      },
      | (Self::Local(..), Self::Remote(..)) => Ordering::Less,
      | (Self::Remote(..), Self::Local(..)) => Ordering::Greater,
    }
  }
}

impl PartialOrd for WatchKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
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

  /// Marks the notice as queued. Returns `false` when it was queued already.
  pub(crate) fn count(&mut self) -> bool {
    let Self::Uncounted(custom) = self else {
      return false;
    };
    *self = Self::Queued(custom.take());
    true
  }

  pub(crate) fn into_custom(self) -> Option<Message> {
    match self {
      | Self::Uncounted(custom) | Self::Queued(custom) => custom,
    }
  }
}

/// The DeathWatch state of one cell (Pekko's `dungeon.DeathWatch`).
///
/// The watcher keeps its registrations and the first termination values.
/// The watchee keeps the actors to tell when it stops.
pub(crate) struct DeathWatch {
  /// Pekko's `watching` and `terminatedQueued`, which a test may change while a
  /// run has the cell.
  activity: Arc<CellActivity>,
  /// Pekko's `watchedBy`: the watchers of this cell.
  watched_by: BTreeMap<WatchKey, ActorRef>,
}

impl DeathWatch {
  /// Returns the state of an actor that nobody watches, and that watches what is in
  /// `activity`.
  pub(crate) fn new(activity: Arc<CellActivity>) -> Self {
    Self { activity, watched_by: BTreeMap::new() }
  }

  /// Returns the actors that this actor watches.
  pub(crate) fn watching(&self) -> &Watching {
    self.activity.watching()
  }

  /// Records `watcher` as watching this cell and returns the previous handle.
  pub(crate) fn insert_watched_by(&mut self, key: WatchKey, watcher: ActorRef) -> Option<ActorRef> {
    let remote = self.activity.watching().remote_references();
    remote.add(&watcher);
    self.watched_by.insert(key, watcher).inspect(|previous| remote.remove(previous))
  }

  /// Removes `key` from the watchers of this cell and returns its handle.
  pub(crate) fn remove_watched_by(&mut self, key: &WatchKey) -> Option<ActorRef> {
    self.watched_by.remove(key).inspect(|watcher| self.activity.watching().remote_references().remove(watcher))
  }

  /// Takes the watchers on the node at `address`, which is gone.
  pub(crate) fn remove_watchers_at(&mut self, address: &Address) -> Vec<ActorRef> {
    let dead: Vec<_> =
      self.watched_by.extract_if(.., |_, watcher| watcher.is_at(address)).map(|(_, watcher)| watcher).collect();
    self.count_out(&dead);
    dead
  }

  fn count_out(&self, watchers: &[ActorRef]) {
    watchers.iter().for_each(|watcher| self.activity.watching().remote_references().remove(watcher));
  }

  /// Takes every watcher, leaving none.
  pub(crate) fn take_watchers(&mut self) -> vec::Vec<ActorRef> {
    let watchers: Vec<_> = mem::take(&mut self.watched_by).into_values().collect();
    self.count_out(&watchers);
    watchers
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
  /// The strategy the actor was started under, which a test actor attached
  /// to this actor before it has a child of its own is supervised by.
  #[cfg(feature = "test-support")]
  strategy: SupervisorStrategy,
  failed_start: bool,
  failed_fatally: bool,
  failed_message: Option<FailedMessage>,
  /// What went wrong with the mailbox, which the first `Create` raises.
  creation_failure: Option<CreationFailure>,
  /// Per-actor state lent to `ActorContext` (the recipe, DeathWatch, stash,
  /// capacities, and deferred stop-and-reply messages).
  pub(crate) local: CellLocalState,
  /// How many messages were handed to this actor so far. Only the run that
  /// holds the cell counts, and a restart goes on with the number, so an entry
  /// that the stash keeps over a restart never has the number of a later one.
  deliveries: u64,
  /// System messages set aside while suspended or waiting for children.
  pub(crate) system_stash: DropOneByOne<VecDeque<SystemMessage>>,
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

impl Drop for ActorCell {
  /// Drops what no stop has taken, one value at a time. A system that ends by force drops its
  /// cells one after another, and a second panic during the unwind of a first one ends the
  /// process. Nobody is left to hear of them (#3871).
  fn drop(&mut self) {
    self.clear_for_termination();
  }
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
    let creation_failure =
      setup.wrong_queue.map(|problem| CreationFailure::WrongQueue(format!("Actor [{self_ref}] {problem}")));
    Self {
      behavior: None,
      stack: BehaviorStack::new(),
      self_ref,
      parent,
      #[cfg(feature = "test-support")]
      strategy: SupervisorStrategy::default_strategy(),
      failed_start: false,
      failed_fatally: false,
      failed_message: None,
      creation_failure,
      local: CellLocalState::new(props, setup.capacities, Arc::clone(&activity)),
      deliveries: 0,
      system_stash: DropOneByOne::default(),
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

  /// Enters a frame of a lifecycle hook of this cell's actor, which `context` runs.
  pub(super) fn enter_hook_frame(&self, context: Option<usize>) -> CellFrame<Arc<CellActivity>> {
    CellFrame::enter(Arc::clone(&self.activity), context)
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
  /// can lend it to `ActorContext`. The cell and the hook watch the same actors
  /// meanwhile, and the cell keeps the recipe: a hook that unwinds takes the lent
  /// state with it, and the next restart still builds the actor.
  pub(crate) fn take_local_state(&mut self) -> CellLocalState {
    let empty = CellLocalState::new(self.local.props.clone(), self.local.capacities, Arc::clone(&self.activity));
    mem::replace(&mut self.local, empty)
  }

  /// Puts the per-actor context state back after the hook has run.
  pub(crate) fn restore_local_state(&mut self, local: CellLocalState) {
    self.local = local;
  }

  /// Returns whether this cell currently watches `target`.
  pub(crate) fn is_watching_target(&self, target: &ActorRef) -> bool {
    self.watching().contains(&target.watch_key())
  }

  /// Returns the actors that this actor watches.
  pub(crate) fn watching(&self) -> &Watching {
    self.local.death_watch.watching()
  }

  /// Returns the DeathWatch state of this cell to change.
  pub(crate) fn death_watch_mut(&mut self) -> &mut DeathWatch {
    &mut self.local.death_watch
  }

  /// Takes every stashed envelope out of this cell.
  pub(crate) fn take_stash(&mut self) -> DropOneByOne<Vec<(u64, Envelope)>> {
    self.local.take_stash()
  }

  /// Returns whether this cell has deferred stop-and-reply messages queued.
  pub(crate) fn has_deferred_replies(&self) -> bool {
    !self.local.deferred_replies.is_empty()
  }

  /// Takes every deferred reply out of this cell.
  pub(crate) fn take_deferred_replies(&mut self) -> DropOneByOne<Vec<DeferredReply>> {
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
  pub(crate) fn drain_system_stash(&mut self) -> DropOneByOne<VecDeque<SystemMessage>> {
    mem::take(&mut self.system_stash)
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
    let mut behavior = self.local.props.create_actor(context);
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
  /// The copy of a handled message may be the last one. It goes in the same frame
  /// and under the same run of `catcher` as the handling, and so do the messages
  /// that the actor has discarded, so a delivery pays for neither a second time. A
  /// panic of such a drop is published, and fails nobody: Pekko only forgets the
  /// message (`ActorCell.scala:578`).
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
    descriptions: Option<&FailureDescriptions>,
  ) -> Option<Box<(HookOutcome, Option<DeathPactError>, FailedMessage)>> {
    let delivery = self.next_delivery();
    let Self { behavior, stack, self_ref, local, activity, .. } = self;
    let frame = CellFrame::enter(&**activity, shared.effective_context_id());
    let behavior = behavior.as_deref_mut()?;
    let retains = behavior.retains_message_during_receive();
    let moved_type = if retains { "" } else { current.as_ref().unwrap_or(&message).payload_type_name() };
    let kept = retains.then(|| (current.unwrap_or_else(|| message.clone()), delivery));
    let has_delivery_hooks = local.props.has_delivery_hooks();
    let mut context = ActorContext::with_current_message(self_ref, sender, shared, stack, local, kept);
    let mut is_handled = false;
    let outcome = run_actor_hook(catcher, descriptions, false, || {
      context.run_behavior(behavior, message, has_delivery_hooks)?;
      is_handled = true;
      // The copy goes first. When its drop panics, the discarded messages are still in the
      // list, and each gets a run of the catcher below. The copy would get none.
      context.forget_current_message();
      context.drop_discarded();
      Ok(())
    });
    if has_delivery_hooks {
      behavior.leave_delivery(DeliveryToken::new());
    }
    if matches!(outcome, HookOutcome::Completed) {
      return None;
    }
    let (sender, death_pact, kept) = context.into_outcome_parts();
    let failure = match outcome {
      | HookOutcome::Failed(failure) if is_handled => {
        shared.publish_failed_drop(self_ref, *failure);
        None
      },
      | failed => Some(Self::build_receive_failure(failed, death_pact, sender, kept, delivery, moved_type)),
    };
    shared.drop_discarded_messages(self_ref, local);
    drop(frame);
    failure
  }

  #[cold]
  #[inline(never)]
  fn build_receive_failure(
    outcome: HookOutcome,
    death_pact: Option<DeathPactError>,
    sender: ActorRef,
    kept: Option<(Message, u64)>,
    delivery: u64,
    moved_type: &'static str,
  ) -> Box<(HookOutcome, Option<DeathPactError>, FailedMessage)> {
    let message = kept.map(|(message, _)| message);
    let message_type = message.as_ref().map_or(moved_type, Message::payload_type_name);
    Box::new((outcome, death_pact, FailedMessage { sender, message, delivery, message_type, is_child_failure: false }))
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
    let mut behavior = self.local.props.create_actor(context);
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

  /// Runs `post_stop_with_context` with `self.local` borrowed in place, so an
  /// unwind on a catcherless host preserves `death_watch` and leaves no cloned
  /// `Props` in a placeholder. The caller has cancelled the timers.
  pub(crate) fn run_post_stop_hook(
    &mut self,
    shared: &SharedTables,
    sender: ActorRef,
    catcher: Option<&dyn FailureCatcher>,
    descriptions: Option<&FailureDescriptions>,
  ) -> (HookOutcome, BehaviorStack) {
    let current_message = self.failed_current_message();
    let Self { behavior, self_ref, local, .. } = self;
    let mut post_stop_stack = BehaviorStack::new();
    let outcome = {
      let mut context =
        ActorContext::with_current_message(self_ref, sender, shared, &mut post_stop_stack, local, current_message);
      run_actor_hook(catcher, descriptions, false, || {
        if let Some(behavior) = behavior.as_mut() {
          behavior.post_stop_with_context(&mut context)?;
        }
        Ok(())
      })
    };
    (outcome, post_stop_stack)
  }

  /// Takes all five user-holding fields out of the cell for termination drop
  /// (`behavior`, `stack`, `local.props`, `local.stash`, `failed_message`), with
  /// the system messages that it has set aside, and
  /// resets the state of the incarnation. The timers and the failures that the
  /// actor recorded for its children go here when the caller has left them, and
  /// nobody hears of a panic of theirs.
  ///
  /// Idempotent on repeat calls: once cleared, subsequent calls return empty
  /// values without allocating or double-dropping.
  pub(crate) fn take_termination_values(&mut self) -> TerminationValues {
    let (child_failures, stash) = self.local.reset_incarnation();
    drop(child_failures);
    let behavior = self.behavior.take();
    let stack = self.take_stack();
    let props = mem::replace(&mut self.local.props, Props::empty());
    let failed = self.failed_message.take().map(Leftover::of_message);
    let set_aside = mem::take(&mut self.system_stash).into_iter().map(Leftover::of_system);
    let failures = DropOneByOne(failed.into_iter().chain(set_aside).flatten().collect());
    (behavior, stack, props, stash, failures)
  }

  /// Drops all five user-holding fields for termination (`behavior`, `stack`,
  /// `local.props`, `local.stash`, `failed_message`) before closing the mailbox
  /// or notifying the parent or watchers (#2480, approved 2026-12-31).
  ///
  /// Each field is dropped inside [`execution_host::ignore_unwind`] so a
  /// panicking destructor during unwind cleanup cannot skip clearing the
  /// remaining fields or prevent parent notification.
  pub(crate) fn clear_for_termination(&mut self) {
    execution_host::ignore_unwind(|| drop(mem::take(&mut self.local.discarded)));
    let (behavior, stack, props, stash, failures) = self.take_termination_values();
    execution_host::ignore_unwind(|| drop(behavior));
    execution_host::ignore_unwind(|| drop(stack));
    execution_host::ignore_unwind(|| drop(props));
    execution_host::ignore_unwind(|| drop(stash));
    drop(failures);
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

  /// Takes the message out of the record with what it holds of the user's, and
  /// keeps its sender. A built-in guardian shows its hook only the sender.
  #[must_use = "the drop of a message is code of the user"]
  pub(crate) fn take_failed_payload(&mut self) -> Option<Message> {
    self.failed_message.as_mut().and_then(|failed| failed.message.take())
  }

  /// Returns whether the cell keeps a failed message.
  #[inline]
  pub(crate) fn has_failed_message(&self) -> bool {
    self.failed_message.is_some()
  }

  /// Records or clears the failed message, and returns the record that it replaces.
  #[must_use = "the drop of a message is code of the user"]
  pub(crate) fn replace_failed_message(&mut self, failed_message: Option<FailedMessage>) -> Option<FailedMessage> {
    mem::replace(&mut self.failed_message, failed_message)
  }

  /// Takes the record of the failed message out. Its drop may be the last one of the message.
  #[must_use = "the drop of a message is code of the user"]
  pub(crate) fn take_failed_message(&mut self) -> Option<FailedMessage> {
    self.failed_message.take()
  }

  /// Records or clears the failed message as one record.
  #[inline]
  pub(crate) fn set_failed_message(&mut self, failed_message: Option<FailedMessage>) {
    if self.failed_message.is_none() && failed_message.is_none() {
      return;
    }
    self.failed_message = failed_message;
  }
}
