// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The view an actor gets while it handles one message.

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::death_watch::WatchNotice;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::error::ForeignFunctionRefError;
use crate::kernel::actor::error::WatchMessageMismatchError;
use crate::kernel::actor::error::{StashError, StashOverflowError};
use crate::kernel::actor::fsm::{FsmTimerMode, TimerPort};
use crate::kernel::actor::logging::{ActorLogClass, Mdc};
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::scheduler::{Cancellable, ScheduleError, Scheduler, TaskExecutor};
use crate::kernel::actor::supervision::{ActorError, DeathPactError, FailureCause, SupervisorStrategy};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::actor::timer::TimerScheduler;
use crate::kernel::actor::timer::TimerSchedulerImpl;
use crate::kernel::actor::Actor;
use crate::kernel::actor::BehaviorStack;
use crate::kernel::actor::DeliveryToken;
use crate::kernel::actor::FunctionRef;
use crate::kernel::actor::Props;
use crate::kernel::actor::Running;
use crate::kernel::actor::Terminated;
use crate::kernel::event::EventStream;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::{CellLocalState, DeferredReply, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use crate::kernel::sync::LockCell;
use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::mem;
use core::time::Duration;

#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_path;

/// What an actor may do while it handles a message: address itself, name its
/// sender, send messages, start children, swap behaviour, and stop itself after
/// a reply.
///
/// Mirrors `org.apache.pekko.actor.ActorContext`. Pekko keeps the context on
/// the actor and lets it be read at any time; the port lends it out only for
/// the duration of one `receive` call, as the ownership model decides.
///
/// The context borrows the executor for the duration of the call. The executor
/// takes the running actor out of its table before it builds this context, so
/// the actor may start a child or stop itself through the context without
/// borrowing the actor table twice. The context also borrows the running
/// actor's behaviour stack, which `change_behavior`, `push_behavior`, and
/// `pop_behavior` update while a frame runs.
pub struct ActorContext<'a> {
  self_ref: &'a ActorRef,
  sender: ActorRef,
  shared: &'a SharedTables,
  stack: &'a mut BehaviorStack,
  local: &'a mut CellLocalState,
  current_message: Option<(Message, u64)>,
  delivery_mdc: Option<Arc<LockCell<Mdc>>>,
  death_pact: Option<DeathPactError>,
}

impl<'a> ActorContext<'a> {
  pub(crate) fn new(
    self_ref: &'a ActorRef,
    sender: ActorRef,
    shared: &'a SharedTables,
    stack: &'a mut BehaviorStack,
    local: &'a mut CellLocalState,
  ) -> Self {
    Self::with_current_message(self_ref, sender, shared, stack, local, None)
  }

  /// Creates a context with an already-active current message, which `stash()`
  /// puts aside: the message that a delivery handles, and in `pre_restart` and
  /// `post_stop_with_context` the one whose handling failed
  /// (`ActorCell.scala:572,578`, `Stash.scala:181-189`).
  pub(crate) fn with_current_message(
    self_ref: &'a ActorRef,
    sender: ActorRef,
    shared: &'a SharedTables,
    stack: &'a mut BehaviorStack,
    local: &'a mut CellLocalState,
    current_message: Option<(Message, u64)>,
  ) -> Self {
    Self { self_ref, sender, shared, stack, local, current_message, delivery_mdc: None, death_pact: None }
  }

  /// Ends the context and gives back the sender it was lent, as the message
  /// carried it, together with any [`DeathPactError`] recorded by
  /// [`unhandled`](Self::unhandled) and the current message it was lent.
  pub(crate) fn into_outcome_parts(self) -> (ActorRef, Option<DeathPactError>, Option<(Message, u64)>) {
    (self.sender, self.death_pact, self.current_message)
  }

  /// Drops the current message, which the actor has handled.
  pub(crate) fn forget_current_message(&mut self) {
    drop(self.current_message.take());
  }

  /// Returns the recipe this actor was created from, with its deployment applied.
  ///
  /// Mirrors `ActorContext.props` (`ActorCell.scala:73`).
  #[must_use]
  pub const fn props(&self) -> &Props {
    &self.local.props
  }

  /// Returns a handle to the actor that is handling the message.
  pub fn self_ref(&self) -> ActorRef {
    self.self_ref.clone()
  }

  /// Returns a handle to the parent that supervises this actor, or dead letters
  /// when no parent is registered.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorContext.parent`.
  pub fn parent(&self) -> ActorRef {
    self.shared.parent_of(self.self_ref).unwrap_or_else(|| self.dead_letters())
  }

  /// Returns a selection for `path`, anchored at the root guardian of its
  /// address.
  ///
  /// Mirrors `ActorContext.actorSelection(path: ActorPath)`.
  pub fn actor_selection(&self, path: &ActorPath) -> ActorSelection {
    self.shared.actor_selection(path.clone())
  }

  /// Returns a selection for the string `path`, resolving a relative path
  /// from this actor.
  ///
  /// Mirrors `ActorContext.actorSelection(path: String)`: a path starting
  /// with `/` and the empty path are anchored at the root guardian, any other
  /// relative path at this actor, an absolute path at the root guardian of
  /// its address, and a malformed path selects dead letters.
  pub fn actor_selection_from_string(&self, path: &str) -> ActorSelection {
    self.shared.actor_selection_from_string(self.self_ref, path)
  }

  /// Returns a handle to the actor that sent the message being handled, or the
  /// dead letters of the system when nobody did.
  ///
  /// Mirrors `ActorCell.sender` (`ActorCell.scala:615-619`). A message that was
  /// sent without a sender takes the dead letters handle here, and not at the
  /// send as Pekko's `Envelope.apply` does.
  pub fn sender(&self) -> ActorRef {
    self.sender.clone().or_dead_letters(|| self.dead_letters())
  }

  /// Sends a message to `target`, naming this actor as the sender.
  pub fn tell<M: Any + Send + Sync>(&mut self, target: &ActorRef, message: M) {
    let sender = self.self_ref();
    target.send_message(Message::new(message), sender);
  }

  /// Reports `message` as one this actor did not handle.
  ///
  /// Mirrors `org.apache.pekko.actor.Actor.unhandled`, which an actor calls
  /// from `receive` for a message its behaviour does not cover:
  ///
  /// - when `message` is a [`Terminated`](crate::kernel::actor::Terminated), records a
  ///   [`DeathPactError`] for the terminated actor and unwinds immediately without publishing
  ///   an [`UnhandledMessage`](crate::kernel::actor::UnhandledMessage), so the supervisor decides
  ///   with [`FailureKind::DeathPact`](crate::kernel::actor::supervision::FailureKind::DeathPact) (which
  ///   stops under the default decider);
  /// - for any other message, publishes `UnhandledMessage(message, sender(), self)` on the event
  ///   stream through the executor and offers a `Warning` to the event sink.
  ///
  /// # Panics
  ///
  /// Panics with the [`DeathPactError`] message when `message` is a
  /// [`Terminated`](crate::kernel::actor::Terminated).
  pub fn unhandled<M: Any + Send + Sync>(&mut self, message: M) {
    let message = Message::new(message);
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let exception = DeathPactError::new(terminated.target().clone());
      let text = String::from(exception.message());
      self.death_pact = Some(exception);
      panic!("{text}");
    }
    let sender = self.sender();
    let recipient = self.self_ref();
    self.shared.publish_unhandled(&message, sender, recipient);
    self.discard(message);
  }

  /// Lets the kernel drop a message, or a part of it, that no function of the user has taken, once
  /// [`Actor::receive`] or the running hook has returned. A panic of that drop is published as an
  /// `Error` and fails nobody: Pekko only forgets a message (`ActorCell.scala:578`).
  pub fn discard(&mut self, message: Message) {
    self.local.discarded.push(message);
  }

  /// Drops the [discarded](Self::discard) messages up to the first that panics.
  #[inline]
  pub(crate) fn drop_discarded(&mut self) {
    self.local.discarded.drop_each();
  }

  /// Returns the dead letters handle of the system.
  ///
  /// Mirrors `context.system.deadLetters`. An actor that reports a message
  /// it dropped on purpose names this handle as the sender of the report,
  /// which is the port's convention for a report with no real sender.
  pub fn dead_letters(&self) -> ActorRef {
    self.shared.dead_letters()
  }

  /// Returns the system this actor runs in, as a non-owning handle.
  ///
  /// Mirrors `ActorContext.system`, which Pekko keeps available to every
  /// actor whatever test kit the build depends on. An actor may read the
  /// system's dead letters or resolve a path through the handle, or hand it
  /// to a `TestActorRef` that a test reads from its own thread afterwards.
  ///
  /// The context itself is lent for one `receive` call, so unlike Pekko's
  /// thread-safe `ActorContext.system`, the handle is taken on the actor's
  /// thread. The handle it returns is `Send + Sync` and may be kept.
  pub fn system(&self) -> WeakActorSystem {
    self.shared.weak_system()
  }

  /// Resolves `path` to a handle, as the system's own resolution
  /// does, reached from inside an actor that is running in the system.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn resolve_actor_ref(&self, path: &actor_path::ActorPath) -> ActorRef {
    self.shared.resolve_actor_ref(path)
  }

  /// Starts an actor a test wraps, attaching `handle` to its cell.
  ///
  /// Mirrors the creation `TestActorRef` performs from inside an
  /// actor: the call goes through the same executor entry as the one a
  /// test thread reaches through a non-owning handle, so the checks
  /// and the choice of strategy do not depend on the entry. A
  /// supervisor that is omitted places the actor below the user
  /// guardian, not below this actor.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name, the parent's state,
  /// or the configuration is refused.
  ///
  /// # Panics
  ///
  /// Panics when the supervisor is an actor that has not started yet.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn try_spawn_test_actor(
    &mut self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    self.shared.try_spawn_test_actor(supervisor, props, name, handle)
  }

  /// Publishes `event` on the event stream of the system.
  ///
  /// Mirrors `context.system.eventStream.publish(event)`, which is how an
  /// actor reports a [`Dropped`](crate::kernel::actor::Dropped) message.
  pub fn publish_event<E: Any + Send + Sync>(&mut self, event: E) {
    self.shared.publish_event(event);
  }

  /// Returns the event stream of the system, if one is set.
  /// Returns the `pekko.actor.debug` settings of the system.
  pub(crate) fn debug_settings(&self) -> DebugSettings {
    self.shared.debug_settings()
  }

  /// Returns the class of the running actor, as Pekko's `clazz(actor)`.
  pub fn actor_log_class(&self) -> Option<ActorLogClass> {
    self.shared.actor_log_class(self.self_ref)
  }

  /// Returns the deployment tags of the running actor, as Pekko's `props.deploy.tags`.
  pub fn actor_tags(&self) -> BTreeSet<String> {
    self.shared.actor_tags(self.self_ref)
  }

  /// Records the diagnostic context of a `DiagnosticActorLogging` actor's
  /// logger for the message being handled, which the actor may change as it
  /// handles the message.
  pub(crate) fn set_delivery_mdc(&mut self, mdc: Arc<LockCell<Mdc>>) {
    self.delivery_mdc = Some(mdc);
  }

  /// Returns the diagnostic context of the message being handled, when the
  /// actor is a `DiagnosticActorLogging` one.
  pub(crate) fn delivery_mdc(&self) -> Option<Mdc> {
    self.delivery_mdc.as_ref().map(|mdc| {
      mdc.try_with(|mdc| mdc.clone()).unwrap_or_else(|| panic!("already borrowed: re-entrant or concurrent use"))
    })
  }

  /// Returns the system's event stream, if the system has one.
  pub fn event_stream(&self) -> Option<EventStream> {
    self.shared.event_stream()
  }

  /// Replaces the current behaviour with `behavior`; the frames below it stay.
  ///
  /// Mirrors `context.become(behavior, discardOld = true)`, which is
  /// `behavior :: behaviorStack.tail`: only the current head is dropped and the
  /// frames below it remain. `become` is a reserved word in Rust, so the method
  /// is named for what it does. The new behaviour answers the next message; a
  /// later `pop_behavior` reaches the frame that was below the replaced head.
  pub fn change_behavior<F>(&mut self, behavior: F)
  where
    F: FnMut(&mut ActorContext<'_>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    self.stack.change(Box::new(behavior));
  }

  /// Installs `behavior` above the current behaviour without dropping it.
  ///
  /// Mirrors `context.become(behavior, discardOld = false)`. A later
  /// `pop_behavior` restores the behaviour below.
  pub fn push_behavior<F>(&mut self, behavior: F)
  where
    F: FnMut(&mut ActorContext<'_>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    self.stack.push(Box::new(behavior));
  }

  /// Drops the top behaviour, restoring the one below it.
  ///
  /// Mirrors `context.unbecome()`. Called from the frame that is running, it
  /// drops that frame once it returns, so the next message reaches the
  /// behaviour below it (or the initial `receive`).
  pub fn pop_behavior(&mut self) {
    self.stack.pop();
  }

  /// Runs the behaviour of `initial` for one message.
  ///
  /// The top frame of the stack runs when there is one; otherwise the initial
  /// `Actor::receive` runs. The frame is taken out of the stack before it runs,
  /// so it may call `change_behavior`, `push_behavior`, or `pop_behavior` on
  /// the same stack through this context, and the stack it leaves behind is the
  /// one Pekko holds after the same calls.
  ///
  /// When the actor has no delivery hooks (`!has_delivery_hooks`) and no
  /// pushed behaviour frame (`self.stack.is_empty()`), this calls
  /// `initial.receive` directly without constructing `RunningRestore` or
  /// touching `delivery_mdc` (since `finish_running(Running::Receive)` is a
  /// no-op on both normal return and unwind).
  ///
  /// The current message stays in the context, whose owner takes it back for
  /// the record of a failure.
  #[inline]
  pub(crate) fn run_behavior(
    &mut self,
    initial: &mut dyn Actor,
    message: Message,
    has_delivery_hooks: bool,
  ) -> Result<(), ActorError> {
    if !has_delivery_hooks && self.stack.is_empty() {
      return initial.receive(self, message);
    }
    self.run_behavior_slow(initial, message, has_delivery_hooks)
  }

  #[inline(never)]
  fn run_behavior_slow(
    &mut self,
    initial: &mut dyn Actor,
    message: Message,
    has_delivery_hooks: bool,
  ) -> Result<(), ActorError> {
    if has_delivery_hooks {
      if let Err(error) = initial.enter_delivery(self, &message, DeliveryToken::new()) {
        self.delivery_mdc = None;
        return Err(error);
      }
    }
    let running = self.stack.take_running();
    // The taken frame goes back even when the behaviour fails or panics: a
    // failure of one delivery must not silently drop the behaviour the
    // actor switched to, as Pekko's stack keeps the head it ran. The
    // guard restores it on error/unwind as on the normal return, and the
    // failure itself is handled exactly as before.
    let mut restore = RunningRestore::new(self.stack as *mut BehaviorStack, running);
    let result = match restore.running() {
      | Running::Frame { frame, .. } => frame(self, message),
      | Running::Receive => initial.receive(self, message),
    };
    restore.has_returned = true;
    drop(restore);
    if has_delivery_hooks {
      self.delivery_mdc = None;
    }
    result
  }

  /// Puts the message being handled aside, with its sender, until
  /// `unstash_all`.
  ///
  /// Mirrors `UnrestrictedStash.stash()`, which Pekko's `Stash` and the stash
  /// of `AbstractFSMWithStash` provide. The stash belongs to the actor, not to
  /// the behaviour, so it survives `change_behavior` and a state change.
  ///
  /// The default `Actor::pre_restart` and `Actor::post_stop_with_context`
  /// return the stash to the front of the mailbox via `unstash_all()`,
  /// matching Pekko's `UnrestrictedStash.preRestart` and `postStop`
  /// (`Stash.scala:88-101`). An override of `pre_restart` or
  /// `post_stop_with_context` decides whether and when that happens: to keep
  /// the stash (so a restarted instance receives it, or a stopped actor
  /// forwards it to dead letters), the override must call `context.unstash_all()`
  /// (or delegate to the default hook); otherwise any remaining stashed
  /// messages are discarded. During `pre_restart` and `post_stop_with_context`
  /// triggered by a message failure, the failed message remains the current
  /// message so `stash()` may put it aside before `unstash_all()`.
  /// Terminating the system releases every stash with the other queues.
  /// The stash capacity comes from the actor's dispatcher and mailbox
  /// definitions in the system's
  /// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings): when a
  /// capacity is set and the stash is full, `stash` refuses the message.
  ///
  /// Each error leaves the stash as it was. An actor may react to it, as a
  /// Pekko actor catches the exception, or return it from `receive`, so that
  /// the supervisor decides, as an uncaught exception does in Pekko.
  ///
  /// # Errors
  ///
  /// - [`StashError::NoCurrentMessage`] outside the handling of a message.
  /// - [`StashError::AlreadyStashed`] when the message being handled is still the newest entry of
  ///   the stash (`Stash.scala:183-184`). Pekko compares the delivery with the last stashed one, so
  ///   a delivery may stash again after `unstash_all` has emptied the stash; the port does the
  ///   same.
  /// - [`StashError::Overflow`] when the stash is at capacity (`Stash.scala:185-188`).
  pub fn stash(&mut self) -> Result<(), StashError> {
    let (message, delivery) = self.current_message.clone().ok_or(StashError::NoCurrentMessage)?;
    if self.local.stash.last().is_some_and(|(last, _)| *last == delivery) {
      return Err(StashError::AlreadyStashed);
    }
    let (_, stash_capacity) = self.local.capacities;
    if !stash_capacity.allows(self.local.stash.len()) {
      return Err(StashOverflowError::new(stash_capacity.bound().unwrap_or(0)).into());
    }
    let sender = self.sender.clone();
    self.local.stash.push((delivery, Envelope::without_recipient(message, sender)));
    Ok(())
  }

  /// Returns every stashed message to the front of this actor's mailbox, in
  /// the order they were stashed.
  ///
  /// Mirrors `UnrestrictedStash.unstashAll()`, which prepends the stash to the
  /// mailbox: the stashed messages are handled before any message that is
  /// still queued for this actor, and after the current one returns. The port
  /// keeps one queue per shard, so they also go ahead of messages queued for
  /// other actors of the same shard; Pekko's per-actor mailboxes promise no
  /// order between actors.
  ///
  /// A stashed `Terminated` is queued again as a DeathWatch notice, as Pekko's
  /// `enqueueFirst` does: the actor receives it again, and an `unwatch` of its
  /// target before it is handled cancels it. Notices for one target share one
  /// record, as Pekko keys `terminatedQueued` by the target, so the first one
  /// handled consumes it and the others are dropped.
  /// If the notice overflows a bounded deque and goes to dead letters, the
  /// record lets the actor receive a later `Terminated` for the same target.
  pub fn unstash_all(&mut self) {
    let stash = mem::take(&mut self.local.stash);
    self.shared.unstash_envelopes(self.self_ref, self.local.death_watch.watching(), self.local.capacities, stash);
  }

  /// Takes every stashed message with its sender out of the stash, in the
  /// order they were stashed, without returning them to the mailbox.
  ///
  /// Mirrors `StashSupport.clearStash` (`Stash.scala:259-263`). An actor with
  /// a second stash of its own moves the messages there, as `Eventsourced`
  /// does (`Eventsourced.scala:590-595`).
  pub fn clear_stash(&mut self) -> Vec<(Message, ActorRef)> {
    let stash = mem::take(&mut self.local.stash);
    stash
      .into_iter()
      .map(|(_, envelope)| {
        let (_, message, sender) = envelope.into_parts();
        (message, sender.or_dead_letters(|| self.dead_letters()))
      })
      .collect()
  }

  /// Puts `messages` with their senders at the front of this actor's mailbox,
  /// so that the first one is handled next.
  ///
  /// Mirrors `StashSupport.enqueueFirst` (`Stash.scala:270-275`) for a stash
  /// that the actor keeps itself. The mailbox takes them as
  /// [`unstash_all`](Self::unstash_all) says, its capacity included.
  pub fn enqueue_first(&mut self, messages: Vec<(Message, ActorRef)>) {
    let envelopes =
      messages.into_iter().map(|(message, sender)| (0, Envelope::without_recipient(message, sender))).collect();
    self.shared.unstash_envelopes(self.self_ref, self.local.death_watch.watching(), self.local.capacities, envelopes);
  }

  /// Registers a function on this actor's cell and returns its handle.
  ///
  /// Mirrors `ActorCell.addFunctionRef`: the reference lives below this
  /// actor's path, runs `handler` for each message sent to it with the
  /// message's sender, ends when this actor ends, and can be removed
  /// with [`remove_function_ref`](Self::remove_function_ref).
  ///
  /// # Panics
  ///
  /// Panics when the actor system has terminated or this actor has ended.
  pub fn add_function_ref<H>(&mut self, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let parent = self.self_ref();
    self.shared.add_function_ref(&parent, handler)
  }

  /// Registers a function on this actor's cell with an optional name suffix
  /// and returns its handle.
  ///
  /// Mirrors `ActorCell.addFunctionRef(f, name)`: when `name` is non-empty,
  /// the generated path segment includes `-{name}`.
  ///
  /// # Panics
  ///
  /// Panics when the actor system has terminated or this actor has ended.
  pub fn add_function_ref_with_name<H>(&mut self, name: &str, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let parent = self.self_ref();
    self.shared.add_function_ref_with_name(&parent, name, handler)
  }

  /// Removes a function reference this actor created with
  /// [`add_function_ref`](Self::add_function_ref).
  ///
  /// Mirrors `ActorCell.removeFunctionRef`: the reference's watchers
  /// receive `Terminated` and later messages to it go to dead letters.
  /// Removing one's own reference again changes nothing.
  ///
  /// # Errors
  ///
  /// Returns [`ForeignFunctionRefError`] when `target` is a function reference
  /// of another actor. Returned from the actor's own hook or `receive`, it fails
  /// the actor as the original's `require` does (`Children.scala:98`).
  pub fn remove_function_ref(&mut self, target: &FunctionRef) -> Result<(), ForeignFunctionRefError> {
    let parent = self.self_ref();
    self.shared.remove_function_ref(&parent, target)
  }

  /// Removes `target` if it is a live function reference created by this actor.
  ///
  /// Mirrors the `FunctionRef` branch of Pekko's `ActorContextAdapter.stop`:
  /// when `target` is a direct child function reference of this actor, it is
  /// removed and stopped (notifying watchers and sending later messages to
  /// dead letters) and this method returns `true`. Otherwise it returns
  /// `false` without changing anything.
  pub fn try_remove_function_ref(&mut self, target: &ActorRef) -> bool {
    let parent = self.self_ref();
    self.shared.try_remove_function_ref(&parent, target)
  }

  /// Registers the function reference `watcher` to receive the
  /// `Terminated` of `target` as a message to its function.
  ///
  /// Mirrors `FunctionRef.watch`, lent through the context because the
  /// handle itself holds no executor reference.
  /// The registration survives the notice until
  /// [`function_ref_unwatch`](Self::function_ref_unwatch) or the
  /// reference's own stop.
  pub fn function_ref_watch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.shared.function_ref_watch(watcher, target)
  }

  /// Stops the function reference `watcher` from watching `target`.
  ///
  /// Mirrors `FunctionRef.unwatch`, which is idempotent.
  pub fn function_ref_unwatch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.shared.function_ref_unwatch(watcher, target)
  }

  /// Returns whether the function reference `watcher` watches `target`.
  ///
  /// Mirrors `FunctionRef.isWatching`.
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    self.shared.function_ref_is_watching(watcher, target)
  }

  /// Starts a child of this actor with `props` and `strategy` and returns its
  /// handle.
  ///
  /// Pekko classic uses the parent's strategy for every child. Fraktor also
  /// accepts a strategy at creation. If this actor has a recorded parent,
  /// `strategy` alone determines the directive and its all-for-one scope,
  /// even when this actor has its own decider or all-for-one strategy.
  ///
  /// If this actor was created at the top level by the actor system, the
  /// first applicable strategy decides its child's failure, in this order:
  ///
  /// 1. An all-for-one strategy, checking this actor's before the supplied one.
  /// 2. This actor's custom decider.
  /// 3. The supplied custom decider on initialization failure or escalation.
  /// 4. The supplied strategy's policy, without invoking its custom decider.
  ///
  /// Children created with [`actor_of`](Self::actor_of) inherit this actor's
  /// supervisor strategy for all failures.
  pub fn actor_of_with_strategy(&mut self, props: Props, strategy: SupervisorStrategy) -> ActorRef {
    let parent = self.self_ref();
    self.shared.spawn_child(&parent, props, None, strategy)
  }

  /// Starts a routee that this pool head adds while it runs.
  ///
  /// # Errors
  ///
  /// Returns the error that refuses the routee: its configuration, its dispatcher,
  /// or a head or system that stops.
  pub(crate) fn spawn_pool_routee(&mut self, props: Props) -> Result<ActorRef, ActorCreationError> {
    let head = self.self_ref();
    self.shared.spawn_pool_routee(&head, props)
  }

  /// Starts an anonymous child of this actor using this actor's strategy.
  ///
  /// Mirrors `ActorContext.actorOf(props)`: the kernel generates a name such
  /// as `$a`, and the child is placed under the strategy that this actor
  /// reports through `Actor::supervisor_strategy`.
  pub fn actor_of_anonymous(&mut self, props: Props) -> ActorRef {
    let parent = self.self_ref();
    self.shared.spawn_anonymous_child(&parent, props)
  }

  /// Starts a child of this actor under `name`, using this actor's strategy.
  ///
  /// Mirrors `ActorContext.actorOf(props, name)`. The child is placed under the
  /// strategy that this actor reports through
  /// `Actor::supervisor_strategy`. A name that a live child of this actor
  /// already uses is refused with
  /// [`InvalidActorNameError`](crate::kernel::actor::error::InvalidActorNameError), and a name is
  /// reusable once the child that held it has stopped and this actor has
  /// learned of it. Once the name checks pass, the recipe's dispatcher and
  /// mailbox are verified against the system configuration; a refusal leaves
  /// the name free, so the same name can be retried at once with a valid
  /// recipe. The child's `pre_start` runs in the child's own run, after this
  /// call has returned. The name is checked as
  /// given; the port does not treat any prefix specially, so a caller that
  /// wants a generated name must generate one, as Pekko's
  /// `context.actorOf(props)` does.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is taken by a live child of
  /// this actor, when this actor is terminating or terminated, or when the
  /// configuration is refused.
  pub fn actor_of(&mut self, props: Props, name: &str) -> Result<ActorRef, ActorCreationError> {
    let parent = self.self_ref();
    self.shared.spawn_named_child(&parent, props, name)
  }

  /// Returns the handle of this actor's live child named `name`, if any.
  ///
  /// Mirrors `ActorContext.child(name)`. A child that has stopped and
  /// whose end this actor has handled is no longer in the table, so the
  /// answer is `None` for it, as it is for a name no child ever held.
  pub fn child(&self, name: &str) -> Option<ActorRef> {
    self.shared.child_of(self.self_ref, name)
  }

  /// Returns the handles of this actor's children, ordered by name.
  ///
  /// Mirrors `ActorContext.children`, which reads the child table Pekko keeps
  /// as a `TreeMap` keyed by name. A child that has been asked to stop stays
  /// in the list, and [`child`](Self::child) still finds it, until this actor
  /// has handled its end; a name whose creation was refused is never listed.
  /// Function references are not children here, as in Pekko.
  ///
  /// The list is a copy taken at the call, so the context can be used mutably
  /// (for example to `stop` each child) while walking it.
  #[must_use]
  pub fn children(&self) -> Vec<ActorRef> {
    self.shared.children_of(self.self_ref)
  }

  /// Publishes a warning that names this actor as its source.
  ///
  /// Mirrors `log.warning(...)` of an FSM subclass: the executor builds
  /// a `Warning` whose source is this actor's path and offers it to the
  /// event stream and the event sink.
  pub(crate) fn publish_warning(&self, message: &str) {
    let source = self.self_ref();
    self.shared.publish_warning(&source, message);
  }

  /// Publishes an error without a cause that names this actor as its source.
  ///
  /// Mirrors `log.error(...)` of an FSM subclass: the executor builds
  /// an `Error` without a cause (`Error.NoCause`) whose source is this
  /// actor's path and offers it to the event stream and the event sink.
  pub(crate) fn publish_error(&self, message: &str) {
    let source = self.self_ref();
    self.shared.publish_error(&source, message);
  }

  /// Returns whether the event stream's log level admits the debug level
  /// ([`SharedTables::is_debug_enabled`]).
  pub(crate) fn is_debug_enabled(&self) -> bool {
    self.shared.is_debug_enabled()
  }

  /// Publishes a debug event that names this actor as its source, when
  /// the event stream's log level admits the debug level.
  ///
  /// Mirrors `log.debug(...)` of a `LoggingFSM`: the actor's logging
  /// adapter publishes only while `isDebugEnabled`, so a system whose
  /// `pekko.loglevel` is above `DEBUG` publishes nothing. The event goes to
  /// the event stream and the event sink, as the executor's other debug
  /// events do, with this actor's class.
  pub(crate) fn log_debug(&self, message: &str) {
    if !self.is_debug_enabled() {
      return;
    }
    let source = self.self_ref();
    self.shared.publish_debug(&source, message);
  }

  /// Returns the monotonic elapsed time from the system clock, when available.
  #[must_use]
  pub fn monotonic_time(&self) -> Option<Duration> {
    self.shared.now_opt()
  }

  /// Returns the way of this actor's FSM timers to the scheduler.
  pub(crate) fn fsm_timer_port(&self) -> TimerPort {
    self.shared.fsm_timer_port(self.self_ref())
  }

  /// Has the scheduler send `marker`, the timeout of an FSM state, to this
  /// actor, which is the sender as well (`FSM.scala:901-904`).
  pub(crate) fn schedule_state_timeout(
    &self,
    marker: Message,
    delay: Duration,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.shared.schedule_fsm_message(self.self_ref, marker, self.self_ref(), delay, FsmTimerMode::Single)
  }

  /// Returns the tick duration of the system's scheduler, which rejects a
  /// delay whose ticks do not fit in an `Int`, as Pekko's does.
  #[cfg(feature = "test-support")]
  pub(crate) fn scheduler_tick_duration(&self) -> Duration {
    self.shared.scheduler_tick_duration()
  }

  /// Registers this actor as a watcher of `target` and returns `target`'s
  /// handle.
  ///
  /// Mirrors `ActorContext.watch(ref)`, which returns `ref` so a caller can
  /// watch and keep the handle in one expression. The watcher receives a
  /// `Terminated` for `target` once it stops. Watching this actor itself does
  /// nothing, as Pekko's `watch` does.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when the pair already carries a
  /// custom message from [`watch_with`](Self::watch_with), as Pekko's
  /// `checkWatchingSame` throws (`DeathWatch.scala:126-132`). The first
  /// registration stays.
  pub fn watch(&mut self, target: &ActorRef) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, None)
  }

  /// Registers this actor as a watcher of `target`, with `message` as
  /// the notice instead of the plain [`Terminated`](crate::kernel::actor::Terminated).
  ///
  /// Mirrors `ActorContext.watchWith(ref, message)`, which returns `ref`.
  /// `receive` gets `message` whatever it is, so a
  /// [`PoisonPill`](crate::kernel::actor::PoisonPill) does not stop this actor.
  /// Once stashed and unstashed, it is a message like any other: that
  /// `PoisonPill` stops the actor.
  /// One (watcher, target) pair carries one notice: calling `watch_with`
  /// with a different message for a target this actor already watches,
  /// or calling [`watch`](Self::watch) for a target watched with a
  /// custom message, is refused, as Pekko's
  /// `checkWatchingSame` throws `IllegalStateException`. Repeating the
  /// same registration is idempotent. Two messages are the same when they
  /// have one type and are equal by its `PartialEq`, as Pekko compares
  /// them with `!=`.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when the pair already carries a
  /// different notice. The first registration stays. Returned from `receive`,
  /// the error reaches the supervisor's decider with its type.
  pub fn watch_with<M: Any + Send + Sync + PartialEq>(
    &mut self,
    target: &ActorRef,
    message: M,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, Some(WatchNotice::new(message)))
  }

  /// Watches `target` as [`watch_with`](Self::watch_with) does, keeping the
  /// `Display` text of `message`.
  ///
  /// The failure of a second registration renders each message as Pekko
  /// renders its `toString`: with this text, where `watch_with` renders a
  /// message of a type it cannot print by the name of the type.
  ///
  /// # Errors
  ///
  /// Fails as [`watch_with`](Self::watch_with) does.
  pub fn watch_with_display<M: Any + Send + Sync + PartialEq + fmt::Display>(
    &mut self,
    target: &ActorRef,
    message: M,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, Some(WatchNotice::with_display(message)))
  }

  /// Watches `target` as [`watch_with`](Self::watch_with) does, with a
  /// `message` whose type has no `PartialEq`.
  ///
  /// Mirrors `ActorContext.watchWith(ref, message: Any)` for a class that does
  /// not define `equals` (`DeathWatch.scala:52-66`): such an object is equal
  /// only to itself. Each value given to this method is an object of its own,
  /// so a second one is refused, whatever it holds. To repeat a registration,
  /// give clones of one [`Message`]: they are one object, and `receive` gets
  /// the value inside. A type with `PartialEq` belongs to `watch_with`.
  ///
  /// # Errors
  ///
  /// Fails as [`watch_with`](Self::watch_with) does. The failure renders the
  /// message by the name of its type, or by its `Display` text when it is a
  /// `Message` made by [`Message::with_display`].
  pub fn watch_with_any<M: Any + Send + Sync>(
    &mut self,
    target: &ActorRef,
    message: M,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, Some(WatchNotice::by_identity(message)))
  }

  fn watch_inner(
    &mut self,
    target: &ActorRef,
    notice: Option<WatchNotice>,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    let (watcher, watching) = (self.self_ref(), self.local.death_watch.watching());
    self.shared.register_watch(Some(watching), &watcher, target, notice.as_ref())?;
    Ok(target.clone())
  }

  /// Returns whether this actor watches `target`.
  ///
  /// Mirrors `ActorContext.isWatching(ref)`.
  pub fn is_watching(&self, target: &ActorRef) -> bool {
    self.local.death_watch.watching().contains(&target.watch_key())
  }

  /// Stops this actor from watching `target`.
  ///
  /// Mirrors `ActorContext.unwatch(ref)`, which returns `ref`. Removing a watch
  /// that was never registered changes nothing, as Pekko's `unwatch` is
  /// idempotent. Cancels a DeathWatch notice that is still queued for delivery
  /// to this actor.
  pub fn unwatch(&mut self, target: &ActorRef) -> ActorRef {
    self.shared.remove_watch(Some(self.local.death_watch.watching()), &self.self_ref(), target);
    target.clone()
  }

  /// Returns a no-op reference with the same identity as a stopped local actor.
  ///
  /// Mirrors the colliding reference the original UidClash case watches in
  /// `postRestart`: `old`'s identifier, generation, and path over a delivery
  /// entity that ignores ordinary messages and does not answer a watch.
  ///
  /// # Panics
  /// Panics if `old` is live or does not address an actor on this shard.
  pub fn stopped_noop_ref(&self, old: &ActorRef) -> ActorRef {
    self.shared.stopped_noop_ref(old)
  }

  /// Returns the scheduler of the actor system this actor runs in.
  ///
  /// Mirrors `ActorContext.system.scheduler`.
  pub fn scheduler(&self) -> Arc<dyn Scheduler> {
    self.shared.scheduler()
  }

  /// Returns the dispatcher this actor runs on, as an execution context.
  ///
  /// Mirrors `ActorContext.dispatcher` (`ActorCell.scala:177`). A task runs on the
  /// threads of the dispatcher, also after the actor has stopped or the system is
  /// dropped, and never on the thread that hands it over, except when the
  /// dispatcher has no threads. The dispatcher of a pinned actor makes a new thread
  /// for a task that comes after the actor has stopped.
  pub fn dispatcher(&self) -> Arc<dyn TaskExecutor> {
    self.shared.dispatcher_of(self.self_ref)
  }

  /// Returns the default task executor for scheduled tasks on this system.
  ///
  /// It is the default dispatcher when that has threads. Otherwise a task that
  /// the thread of the system's own scheduler takes out runs on threads that the
  /// boundary provides, as a task of the [execution context] does. A task runs
  /// in place when somebody drives the system and so takes it out, when the user
  /// supplied the scheduler, and when the boundary provides no threads or the
  /// platform cannot tell them apart.
  ///
  /// [execution context]: crate::kernel::actor::actor_system::ActorSystem::execution_context
  pub fn default_task_executor(&self) -> Arc<dyn TaskExecutor> {
    self.shared.default_task_executor()
  }

  /// Returns the executor for tasks this actor schedules: its own
  /// [dispatcher](Self::dispatcher) when it runs on a dedicated dispatcher,
  /// and [`default_task_executor`](Self::default_task_executor) when it runs
  /// on the default dispatcher (so hand-driven systems still deliver in place).
  pub fn task_executor(&self) -> Arc<dyn TaskExecutor> {
    self.shared.task_executor_of(self.self_ref)
  }

  /// Returns this actor's timer scheduler.
  ///
  /// Mirrors `org.apache.pekko.actor.Timers.timers`. Timers scheduled through
  /// this handle are cancelled automatically before `pre_restart` and
  /// `post_stop`, and stale deliveries from superseded generations or prior
  /// actor incarnations are discarded before reaching `receive`.
  pub fn timers(&mut self) -> &mut dyn TimerScheduler {
    let self_ref = self.self_ref;
    let shared = self.shared;
    self.local.timers.get_or_insert_with(|| {
      TimerSchedulerImpl::new(
        self_ref.clone(),
        shared.dead_letters(),
        shared.scheduler(),
        shared.task_executor_of(self_ref),
        shared.not_influence_check(),
      )
    })
  }

  /// Returns whether the actor behind `target` has ended.
  ///
  /// Mirrors `ActorRef.isTerminated` from inside an actor, and answers as
  /// [`ActorSystem::is_actor_terminated`](crate::kernel::actor::actor_system::ActorSystem::is_actor_terminated)
  /// does, with the same limits: false until the mailbox of the actor is
  /// closed, whatever the actor does, also after a restart.
  pub fn is_terminated(&self, target: &ActorRef) -> bool {
    self.shared.is_actor_terminated(target)
  }

  /// Asks `target` to stop.
  ///
  /// Mirrors `ActorContext.stop(ref)`. An actor with a mailbox processes
  /// `Terminate` in its own run, after its current message. A child stopped
  /// here is still alive for the rest of the current delivery and its name
  /// stays reserved until it stops. This actor marks its own children in its
  /// table when asking them to stop. A temporary ask or scatter-gather reply
  /// address handles `Terminate` immediately.
  pub fn stop(&mut self, target: &ActorRef) {
    self.shared.stop_from_context(self.self_ref, target);
  }

  /// Sets the receive timeout of this actor.
  ///
  /// Mirrors `ActorContext.setReceiveTimeout`. Callable from `pre_start`,
  /// `post_restart`, and `receive`, as in Pekko.
  ///
  /// # Panics
  ///
  /// Panics when a finite timeout has no clock to run on. An actor system
  /// without a clock is refused at its creation, so this is a defect of fraktor.
  pub fn set_receive_timeout(&mut self, timeout: ReceiveTimeoutSetting) {
    if matches!(timeout, ReceiveTimeoutSetting::Finite(_)) {
      self.shared.require_receive_timeout_clock();
    }
    self.shared.set_receive_timeout(self.self_ref, timeout);
  }

  /// Returns the receive timeout this actor set last.
  ///
  /// Mirrors `ActorContext.receiveTimeout`.
  pub fn receive_timeout(&self) -> ReceiveTimeoutSetting {
    self.shared.receive_timeout_setting(self.self_ref.key())
  }

  /// Ensures this actor has a parent table entry before its constructor runs.
  pub(crate) fn ensure_parent_entry(&self) {
    let self_ref = self.self_ref();
    self.shared.ensure_parent_entry(self_ref);
  }

  /// Records the strategy this actor applies to its children.
  pub(crate) fn register_parent_strategy(&mut self, strategy: SupervisorStrategy) {
    let self_ref = self.self_ref();
    self.shared.register_parent_strategy(self_ref, strategy);
  }

  /// Takes the failure cause recorded for a watched child by a stateless
  /// recording supervision decider.
  #[doc(hidden)]
  pub fn take_child_failure(&mut self, child: &ActorRef) -> Option<FailureCause> {
    self.local.take_child_failure(child)
  }

  /// Stops this actor and then sends `message` to `reply_to`.
  ///
  /// Mirrors a `context.stop(self)` followed by a reply piped from a background
  /// computation. The sending order is the contract: the actor finishes the
  /// step it is on, every watcher is sent its `DeathWatchNotification`, then
  /// the termination callbacks run, and only after them does `reply_to`
  /// receive the message. The notices are only sent at that point: a cell
  /// watcher is not guaranteed to have finished handling its `Terminated`
  /// before or after the reply arrives, because the two run in their own
  /// mailboxes.
  pub fn stop_and_reply_after_termination<M: Any + Send + Sync>(&mut self, reply_to: ActorRef, message: M) {
    let self_ref = self.self_ref();
    self.local.deferred_replies.push(DeferredReply { reply_to, message: Message::new(message) });
    self.shared.stop(&self_ref);
  }

  pub(crate) fn forward(&mut self, target: &ActorRef, message: Message) {
    let sender = self.sender();
    target.send_message(message, sender);
  }
}

/// Holds the behaviour head [`ActorContext::run_behavior`] took out of
/// the stack and puts it back when the delivery ends, on a panic as on
/// a return. A frame that has left the stack while it ran is dropped here, and
/// a panic of that drop stays inside when the delivery unwinds already.
///
/// The stack is named through a raw pointer because the running frame
/// receives the whole context, stack included, while it runs: the
/// guard must not hold a borrow of the stack across that call. The
/// pointer stays valid because the guard is dropped before the context
/// it was taken from, and the stack outlives both.
struct RunningRestore {
  stack: *mut BehaviorStack,
  running: mem::ManuallyDrop<Running>,
  has_returned: bool,
}

impl RunningRestore {
  fn new(stack: *mut BehaviorStack, running: Running) -> Self {
    Self { stack, running: mem::ManuallyDrop::new(running), has_returned: false }
  }

  fn running(&mut self) -> &mut Running {
    &mut self.running
  }
}

impl Drop for RunningRestore {
  fn drop(&mut self) {
    // SAFETY: `drop` runs once and `self.running` is never accessed after this take.
    let running = unsafe { mem::ManuallyDrop::take(&mut self.running) };
    // SAFETY: the pointer names the stack of the context this guard
    // was taken from, which outlives the guard, and no other borrow
    // of that stack is alive here.
    let left = unsafe { &mut *self.stack }.finish_running(running);
    if self.has_returned {
      drop(left);
    } else {
      ignore_unwind(|| drop(left));
    }
  }
}
