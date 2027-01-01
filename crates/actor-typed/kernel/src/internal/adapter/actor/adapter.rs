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

//! The kernel actor that runs a typed behavior.

use alloc::{boxed::Box, format, sync::Arc};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  mem,
};

use fraktor_actor_kernel::kernel::actor::deploy::DISPATCHER_SAME_AS_PARENT;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::ActorKind;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated as ClassicTerminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_typed_domain::behavior::NextBehaviorStep;

use crate::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, ChildFailed, MessageAdaptionFailure, Signal, Terminated},
  internal::{
    adapter::{
      actor::{ActorAdapterState, ActorContextAdapter, ComposedStoppingBehavior, TypeMismatchMessage},
      carried::{CarriedMessage, ErasedCarriedMessage},
      guardian::GuardianStartupBehavior,
      AdaptMessage, AdaptWithRegisteredMessageAdapter, ErasedWatchMessage,
    },
    behavior::PartialAnyReceive,
    context::erased::{ErasedContextView, FailedUnstash},
    supervision::{SupervisorSignal, TypedActorFailedError},
    timer::{actor::ActorTimersHandle, TimerMsg},
    UserDrop,
  },
  logging::{ActorLogger, LogLevel},
  props::{DispatcherSelector, MailboxSelector, Props as TypedProps},
  stash::{CaughtFailure, UnstashError},
};

/// A kernel actor that lets a typed behavior handle its messages and
/// signals.
///
/// Mirrors `ActorAdapter`. The actor starts its behavior in `pre_start`,
/// hands each typed message and each `Terminated` of an actor it watches to
/// the behavior, and moves on to the behavior that comes back. When the
/// behavior returns `stopped`, the actor stops itself and keeps the behavior
/// it ran before, which is sent `PostStop` once the actor has stopped, as
/// Pekko's `ComposedStoppingBehavior` does. A typed parent stops a child
/// that fails: a typed behavior restarts or resumes itself, in its own
/// actor, under `Behaviors.supervise`. When a behavior fails at a message that
/// a stash handed it, `PreRestart` or `PostStop` goes to that behavior, past
/// every interceptor and supervisor around it, as Pekko's
/// `handleUnstashException` installs it without them.
///
/// An actor started through the public adapter, from a classic parent or a
/// classic system, also takes a message of its own type that a classic
/// actor sent as it is, and stops itself when its behavior fails instead of
/// failing to its parent, as Pekko's `ActorAdapter` does with
/// `rethrowTypedFailure = false`.
///
/// A message adapter's function that fails is handed to the behavior as
/// [`MessageAdaptionFailure`], whose default handling fails the behavior
/// under its own supervision. A message of another type fails directly with
/// a type mismatch error inside message handling, matching
/// `ActorAdapter.aroundReceive` (`ActorAdapter.scala:119-121`).
pub(crate) struct ActorAdapter<T: 'static> {
  behavior: Behavior<T>,
  state: ActorAdapterState<T>,
  classic_message: Option<fn(&Message) -> Option<T>>,
  rethrow_typed_failure: bool,
}

/// Reads a message a classic actor sent as it is, cloning it out of the
/// kernel's message, which is shared and read by reference.
fn classic_message<T: Clone + 'static>(message: &Message) -> Option<T> {
  message.downcast_ref::<T>().cloned()
}

impl<T: Send + 'static> ActorAdapter<T> {
  /// Builds the system actor's behavior on start and stops it on typed failure.
  pub(crate) fn system_actor_props(make_behavior: impl Fn() -> Behavior<T> + Send + Sync + 'static) -> Props {
    Self::props_from(make_behavior, None, false)
  }

  fn props_from(
    make_behavior: impl Fn() -> Behavior<T> + Send + Sync + 'static,
    classic_message: Option<fn(&Message) -> Option<T>>,
    rethrow_typed_failure: bool,
  ) -> Props {
    Props::with_context(move |_classic: &mut ClassicActorContext<'_>| Self {
      behavior: make_behavior(),
      state: ActorAdapterState::new(),
      classic_message,
      rethrow_typed_failure,
    })
    .with_actor_kind(ActorKind::Typed)
  }

  /// Returns the kernel recipe of an actor that runs `behavior` as `props`
  /// choose, for a typed actor that the public adapter starts.
  ///
  /// Mirrors `PropsAdapter(behavior, props, rethrowTypedFailure = false)`
  /// (`PropsAdapter.scala:34-47`): the actor stops itself when its behavior
  /// fails, and takes a message of type `T` that a classic actor sent as it
  /// is, as Pekko's typed actor takes every message its classic reference is
  /// sent.
  pub(crate) fn adapted_props(behavior: Behavior<T>, props: &TypedProps) -> Props
  where
    T: Clone + Sync,
  {
    Self::apply_typed_props(Self::props_from(move || behavior.clone(), Some(classic_message::<T>), false), props)
  }

  /// Returns the kernel recipe of an actor that runs `behavior` as `props`
  /// choose.
  ///
  /// Mirrors `PropsAdapter.apply` (`PropsAdapter.scala:34-61`): an unset
  /// mailbox defaults to `pekko.actor.typed.default-mailbox`, a bounded
  /// mailbox selector becomes `bounded-capacity:<N>`, a mailbox selector from
  /// configuration names its id, the first [`DispatcherSelector`] selects the
  /// default dispatcher, a configured dispatcher path, or
  /// `DISPATCHER_SAME_AS_PARENT`, and the first
  /// [`ActorTags`](crate::props::ActorTags) sets `Deploy.tags` if nonempty.
  /// An empty first set shadows later sets.
  pub(crate) fn props_with(behavior: Behavior<T>, props: &TypedProps) -> Props {
    Self::apply_typed_props(Self::props_from(move || behavior.clone(), None, true), props)
  }

  /// Returns the kernel recipe of the guardian of a typed system, which runs
  /// `behavior` as `props` choose once [`GuardianStart`] tells it that the
  /// system has started.
  ///
  /// Mirrors the `PropsAdapter` of `ActorSystem.createInternal` with
  /// `rethrowTypedFailure = false` (`ActorSystem.scala:318-319`): a guardian
  /// that its supervisor has failed stops by itself, and `/` sees no failure.
  ///
  /// [`GuardianStart`]: crate::internal::adapter::guardian::GuardianStart
  pub(crate) fn guardian_props(behavior: Behavior<T>, props: &TypedProps) -> Props {
    let waiting = move || GuardianStartupBehavior::waiting_for_start(behavior.clone());
    Self::apply_typed_props(Self::props_from(waiting, None, false), props)
  }

  fn apply_typed_props(classic: Props, props: &TypedProps) -> Props {
    let classic = match props.mailbox() {
      | None => classic.with_mailbox(MailboxSelector::DEFAULT_MAILBOX_ID),
      | Some(MailboxSelector::Bounded(capacity)) => {
        classic.with_mailbox(&format!("{}{capacity}", DispatchSettings::BOUNDED_CAPACITY_PREFIX))
      },
      | Some(MailboxSelector::FromConfig(path)) => classic.with_mailbox(path),
    };
    let classic = match props.first_dispatcher() {
      | None | Some(DispatcherSelector::Default) => classic,
      | Some(DispatcherSelector::FromConfig(path)) => classic.with_dispatcher(path),
      | Some(DispatcherSelector::SameAsParent) => classic.with_dispatcher(DISPATCHER_SAME_AS_PARENT),
    };
    match props.first_tags() {
      | Some(actor_tags) if !actor_tags.is_empty() => classic.with_tags(actor_tags.tags().clone()),
      | _ => classic,
    }
  }

  /// A signal needs no owned value, even when the serializer keeps the pill
  /// (`ActorAdapter.scala:117-121`).
  fn handle_poison_pill<U: 'static>(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    carried: &CarriedMessage<U>,
  ) -> Result<(), ActorError> {
    let Some(_pill) = carried.lend_out() else { return Ok(()) };
    carried.close();
    self.handle_signal(classic, &Signal::PoisonPill)
  }

  /// Reports `message` as unhandled when a serializer keeps what is in its envelope, which this actor
  /// can then not take by value.
  fn report_kept<U: 'static>(classic: &mut ClassicActorContext<'_>, carried: &CarriedMessage<U>, message: &Message) {
    if carried.holds_message() {
      classic.unhandled(message.clone());
    }
  }

  /// Handles the message in `slot`, which stays there until the behavior takes
  /// it. The caller [discards](ClassicActorContext::discard) one that nobody has
  /// taken.
  fn handle_message(&mut self, classic: &mut ClassicActorContext<'_>, slot: &mut Option<T>) -> Result<(), ActorError> {
    let outcome = UnstashError::catching(|| self.interpret_message(classic, slot));
    outcome.map_err(|failure| self.handle_failure(classic, failure))
  }

  /// Handles `message`, which has come in no envelope of its own.
  fn handle_owned(&mut self, classic: &mut ClassicActorContext<'_>, message: T) -> Result<(), ActorError> {
    let outcome = UnstashError::catching(|| self.interpret_owned(classic, message));
    outcome.map_err(|failure| self.handle_failure(classic, failure))
  }

  fn interpret_owned(&mut self, classic: &mut ClassicActorContext<'_>, message: T) -> Result<(), ActorError> {
    let mut slot = Some(message);
    let interpreted = self.interpret_message(classic, &mut slot);
    if let Some(untaken) = slot {
      classic.discard(CarriedMessage::new(untaken).into_message());
    }
    interpreted
  }

  fn interpret_message(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    slot: &mut Option<T>,
  ) -> Result<(), ActorError> {
    let next = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_message_in_place(&mut context, slot)?
    };
    if self.next(classic, next)? {
      classic.unhandled(slot.take().map_or_else(CarriedMessage::<T>::empty, CarriedMessage::new).into_message());
    }
    Ok(())
  }

  fn handle_any_message(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Box<dyn Any + Send>,
  ) -> Result<(), ActorError> {
    let outcome = UnstashError::catching(|| self.interpret_any_message(classic, message));
    outcome.map_err(|failure| self.handle_failure(classic, failure))
  }

  fn interpret_any_message(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Box<dyn Any + Send>,
  ) -> Result<(), ActorError> {
    let interpreted = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_any_message_partial(&mut context, message)?
    };
    match interpreted {
      | PartialAnyReceive::Handled(next) => {
        if self.next(classic, next)? {
          classic.unhandled(CarriedMessage::<T>::empty().into_message());
        }
      },
      | PartialAnyReceive::Unhandled(declined) => {
        let envelope = if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
          CarriedMessage::new(declined).into_message()
        } else {
          match declined.downcast::<T>() {
            | Ok(typed) => CarriedMessage::new(*typed).into_message(),
            | Err(erased) => CarriedMessage::new(erased).into_message(),
          }
        };
        if self.next(classic, Behavior::unhandled())? {
          classic.unhandled(envelope);
        }
      },
    }
    Ok(())
  }

  fn handle_type_mismatch(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    let outcome = UnstashError::catching(|| self.interpret_type_mismatch(classic, message));
    outcome.map_err(|failure| self.handle_failure(classic, failure))
  }

  fn interpret_type_mismatch(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    // The behavior may answer without a look at the message, and the drop of the last handle is code of
    // the user.
    classic.discard(message.clone());
    let mismatch = TypeMismatchMessage::new(message.clone());
    let interpreted = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_any_message_partial(&mut context, Box::new(mismatch))?
    };
    let next = match interpreted {
      | PartialAnyReceive::Handled(next) => next,
      | PartialAnyReceive::Unhandled(_) => Behavior::unhandled(),
    };
    if self.next(classic, next)? {
      classic.unhandled(message);
    }
    Ok(())
  }

  fn adapt_and_handle(&mut self, classic: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(carried) = message.downcast_ref::<ErasedCarriedMessage>() {
      let Some(payload) = carried.take() else {
        Self::report_kept(classic, carried.as_carried(), &message);
        return Ok(());
      };
      let message_type = (*payload).type_id();
      let adapter = self.state.cold().and_then(|cold| {
        cold
          .message_adapters
          .iter()
          .find(|(ty, _)| *ty == message_type)
          .or_else(|| cold.message_adapters.iter().find(|(ty, _)| *ty == TypeId::of::<Box<dyn Any + Send>>()))
          .map(|(_, f)| Arc::clone(f))
      });
      if let Some(adapt) = adapter {
        self.with_safely_adapted(classic, move || adapt(payload), Self::interpret_any_message)?;
      } else {
        classic.unhandled(CarriedMessage::new(payload).into_message());
      }
      return Ok(());
    }
    let Some(cold) = self.state.cold() else {
      classic.unhandled(message);
      return Ok(());
    };
    let mut pending = Some(message);
    for (ty, f) in cold.message_adapters.iter() {
      let Some((_, extract)) = cold.message_adapter_extractors.iter().find(|(ety, _)| ety == ty) else {
        continue;
      };
      let current = pending.take().expect("pending message stays present while unmatched");
      match extract(current) {
        | Ok(payload) => {
          let adapt = Arc::clone(f);
          return self.with_safely_adapted(classic, move || adapt(payload), Self::interpret_any_message);
        },
        | Err(returned) => pending = Some(returned),
      }
    }
    if let Some(unmatched) = pending {
      classic.unhandled(unmatched);
    }
    Ok(())
  }

  /// Runs `adapt`, and hands what it returns to `body`, or its failure to the
  /// behavior as [`MessageAdaptionFailure`].
  ///
  /// Mirrors `ActorAdapter.withSafelyAdapted` (`ActorAdapter.scala:202-222`):
  /// the failure goes through the signal handlers, so the behavior's
  /// supervision decides what it does. A failure is caught where the
  /// execution host can catch a panic, as `Behaviors::supervise` catches one.
  ///
  /// `adapt` and `body` run under one catch, and a failure is told apart
  /// afterwards: one after `adapt` has returned is that of the behavior, which
  /// may have the layer of an unstash (`ActorAdapter.scala:156-166`). So `body`
  /// needs no catch of its own.
  ///
  /// The lines are those of Apache Pekko v2.0.0, commit
  /// `9fbd2283b1cf701c90a1223bf621942c191db61f`.
  fn with_safely_adapted<U>(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    adapt: impl FnOnce() -> U,
    body: impl FnOnce(&mut Self, &mut ClassicActorContext<'_>, U) -> Result<(), ActorError>,
  ) -> Result<(), ActorError> {
    let mut adapted = false;
    let caught = UnstashError::catching(|| {
      let message = adapt();
      adapted = true;
      body(self, classic, message)
    });
    match caught {
      | Ok(()) => Ok(()),
      | Err(failure) if adapted => Err(self.handle_failure(classic, failure)),
      | Err(failure) => self.adaption_failed(classic, failure.into_error()),
    }
  }

  fn adaption_failed(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    exception: ActorError,
  ) -> Result<(), ActorError> {
    let signal = Signal::MessageAdaptionFailure(MessageAdaptionFailure::new(exception));
    self.handle_signal(classic, &signal)
  }

  fn handle_signal(&mut self, classic: &mut ClassicActorContext<'_>, signal: &Signal) -> Result<(), ActorError> {
    let outcome = UnstashError::catching(|| self.interpret_signal(classic, signal));
    outcome.map_err(|failure| self.handle_failure(classic, failure))
  }

  fn interpret_signal(&mut self, classic: &mut ClassicActorContext<'_>, signal: &Signal) -> Result<(), ActorError> {
    let next = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_signal(&mut context, signal)?
    };
    self.next(classic, next).map(drop)
  }

  fn handle_supervisor_signal(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    signal: SupervisorSignal,
  ) -> Result<(), ActorError> {
    let outcome = UnstashError::catching(|| self.interpret_supervisor_signal(classic, signal));
    outcome.map_err(|failure| self.handle_failure(classic, failure))
  }

  fn interpret_supervisor_signal(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    signal: SupervisorSignal,
  ) -> Result<(), ActorError> {
    let next = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_supervisor_signal(&mut context, signal)?
    };
    self.next(classic, next).map(drop)
  }

  /// Moves on to `next`, the behavior the current behavior returned for an
  /// input, and tells whether the behavior left that input unhandled.
  ///
  /// The caller then builds the envelope for the unhandled message. It holds the
  /// message a behavior gave back, and is empty when the behavior took the
  /// message by value. A signal has none. This function takes no closure for
  /// that, because each message type would get a copy of it for each closure.
  ///
  /// Mirrors `ActorAdapter.next` with `Behavior.canonicalize`: `same` and
  /// `unhandled` keep the current behavior as it is, without resolving it
  /// again.
  fn next(&mut self, classic: &mut ClassicActorContext<'_>, next: Behavior<T>) -> Result<bool, ActorError> {
    match NextBehaviorStep::of(next.tag()) {
      | NextBehaviorStep::KeepCurrent => {},
      | NextBehaviorStep::Unhandled => {
        self.clear_behavior_on_failure(classic);
        return Ok(true);
      },
      | NextBehaviorStep::Fail => {
        if let Some(cause) = next.failed_cause() {
          if self.rethrow_typed_failure {
            // An unstash may have put its layer around the cause below the supervisor that handled it
            // (`ActorAdapter.scala:160-162`).
            self.recall_behavior_of_failure(classic, cause);
            let cause = UnstashError::unwrap(cause);
            let described = classic.system().describe_failure(cause).unwrap_or_else(|| cause.clone());
            return Err(ActorError::from(TypedActorFailedError::new(described)));
          }
          // `ActorAdapter.next` throws nothing here (`ActorAdapter.scala:172-176`), so
          // `handleUnstashException` installs nothing, and `PostStop` goes to the
          // behavior of the actor, also after a failed unstash.
        }
        classic.stop(&classic.self_ref());
      },
      | NextBehaviorStep::Stop => {
        let stop_callback = next.post_stop_callback();
        let last_behavior = mem::replace(&mut self.behavior, Behaviors::stopped());
        self.behavior = Behavior::receive(Arc::new(ComposedStoppingBehavior::new(last_behavior, stop_callback)));
        classic.stop(&classic.self_ref());
      },
      | NextBehaviorStep::Resolve => {
        let resolved = {
          let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
          next.canonicalize(&self.behavior, &mut context)?
        };
        self.move_on_to(classic, resolved);
      },
      | NextBehaviorStep::Replace => self.move_on_to(classic, next),
    }
    self.clear_behavior_on_failure(classic);
    Ok(false)
  }

  /// Runs `next` from here on, and drops the behavior before it.
  fn move_on_to(&mut self, classic: &ClassicActorContext<'_>, next: Behavior<T>) {
    let previous = mem::replace(&mut self.behavior, next);
    self.release(classic, previous);
  }

  /// Drops each value of the user that `behavior` owns by itself, and publishes each panic as an
  /// `Error` of the actor. In Pekko the garbage collector takes them, so a panic fails nobody.
  fn release(&self, classic: &ClassicActorContext<'_>, behavior: Behavior<T>) {
    behavior.release(&mut |payload| UserDrop::publish(self.state.logger(classic), payload));
  }

  /// Cancels every timer of the actor.
  ///
  /// Mirrors `ctx.cancelAllTimers()` in `ActorAdapter.preRestart` and
  /// `ActorAdapter.postStop` (`ActorAdapter.scala:313-339`). A task whose
  /// `cancel()` panics takes the place of the last signal there, and nothing
  /// cancels the tasks behind it. So the timers only come back for the signal.
  fn cancel_timers(&mut self) {
    if let Some(cold) = self.state.cold_mut() {
      if let Some(timers) = cold.timers.take() {
        timers.cancel_every_timer();
        cold.timers = Some(timers);
      }
    }
  }

  /// Takes one layer off the failure of an input, and keeps the behavior of the unstash that it has
  /// left, if any, for the last signal.
  ///
  /// Mirrors `ActorAdapter.handleUnstashException` (`ActorAdapter.scala:156-166`), which installs a
  /// behavior only for an `UnstashException`. [`Self::next`] has looked into a
  /// [`TypedActorFailedError`] already. A panic with anything else goes on as it is.
  #[cold]
  fn handle_failure(&mut self, classic: &ClassicActorContext<'_>, failure: CaughtFailure) -> ActorError {
    match failure.error() {
      | Some(error) if error.is::<TypedActorFailedError>() => {},
      | Some(error) => self.recall_behavior_of_failure(classic, error),
      | None => self.clear_behavior_on_failure(classic),
    }
    UnstashError::unwrap_caught(failure)
  }

  /// Keeps the behavior of the unstash that `error` has left for the last signal, and forgets every
  /// other one.
  fn recall_behavior_of_failure(&mut self, classic: &ClassicActorContext<'_>, error: &ActorError) {
    let recalled = UnstashError::identity(error).zip(self.state.cold_mut()).and_then(|(failure, cold)| {
      FailedUnstash::recall(&mut cold.failed_unstashes, failure, &mut cold.on_failure, &mut cold.nested_on_failure);
      Some((cold.on_failure.take()?, mem::take(&mut cold.nested_on_failure)))
    });
    self.clear_behavior_on_failure(classic);
    if let Some((behavior, layers)) = recalled {
      let cold = self.state.ensure_cold_mut();
      cold.on_failure.0 = Some(behavior);
      cold.nested_on_failure = layers;
    }
  }

  /// Forgets the behaviors a failed unstash left behind. Nearly every input finds
  /// none, so it asks first instead of dropping what is not there.
  #[inline]
  fn clear_behavior_on_failure(&mut self, classic: &ClassicActorContext<'_>) {
    if let Some(cold) = self.state.cold_mut() {
      if !cold.nested_on_failure.is_empty() {
        cold.nested_on_failure.clear();
      }
      let left_behind = cold.on_failure.take();
      if !cold.failed_unstashes.is_empty() {
        let failed_unstashes = mem::take(&mut cold.failed_unstashes);
        failed_unstashes
          .into_iter()
          .filter_map(FailedUnstash::into_behavior)
          .for_each(|behavior| self.release(classic, behavior));
      }
      if let Some(left_behind) = left_behind {
        self.release(classic, left_behind);
      }
    }
  }

  /// Moves on to the behavior a failed unstash left behind, and returns the number of interceptors that
  /// are still around the one that the unstash ran.
  ///
  /// Mirrors `ActorAdapter.handleUnstashException`. There the behavior of the `UnstashException` has none
  /// of them around it. Here they stay because one of them may change the message type, and the signal
  /// goes past them.
  fn install_behavior_on_failure(&mut self, classic: &ClassicActorContext<'_>) -> usize {
    let Some(cold) = self.state.cold_mut() else {
      return 0;
    };
    let around = cold.kept_behavior_depth().unwrap_or(0);
    cold.nested_on_failure.clear();
    if let Some(failed) = cold.on_failure.take() {
      self.move_on_to(classic, failed);
    }
    around
  }

  /// Sends `signal`, after which the actor ends or starts again, to the behavior that a failed unstash
  /// ran, and without one to the behavior of the actor.
  ///
  /// That behavior is the current one then (`ActorAdapter.scala:156-166`), so a context whose current
  /// behavior hides the stack around it goes with the signal.
  fn interpret_last_signal(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    signal: &Signal,
  ) -> Result<(), ActorError> {
    let around = self.install_behavior_on_failure(classic);
    let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
    if around == 0 {
      return self.behavior.interpret_last_signal_below(0, &mut context, signal);
    }
    let mut inside = ErasedContextView::with_current(&mut context, &self.behavior);
    self.behavior.interpret_last_signal_below(around, &mut inside, signal)
  }

  fn terminated(terminated: &ClassicTerminated, cause: Option<FailureCause>) -> Signal {
    let actor_ref: ActorRef<Infallible> = ActorRef::from_classic(terminated.target().clone());
    if let Some(cause) = cause {
      Signal::ChildFailed(ChildFailed::new(&actor_ref, cause))
    } else {
      Signal::Terminated(Terminated::new(&actor_ref))
    }
  }

  /// Handles every input of `receive` that is not a typed message.
  ///
  /// It is not inlined there, because each typed message would then set up a
  /// stack frame that has room for the variables of all these branches.
  #[inline(never)]
  fn receive_other(&mut self, classic: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<ClassicTerminated>() {
      let signal = Self::terminated(terminated, classic.take_child_failure(terminated.target()));
      self.handle_signal(classic, &signal)?;
    } else if let Some(signal) = message.downcast_ref::<SupervisorSignal>() {
      self.handle_supervisor_signal(classic, *signal)?;
    } else if let Some(timer) = message.downcast_ref::<TimerMsg>() {
      // Mirrors `ActorAdapter.handleMessage` (`ActorAdapter.scala:136`), which
      // asks the timers with `ctx.log` before the behavior sees a `TimerMsg`
      // and drops one they no longer stand for.
      let cold = self.state.ensure_cold();
      let log = self.state.logger(classic);
      let payload = match cold.timers.as_ref() {
        | Some(timers) => timers.intercept(log, timer),
        | None => {
          if log.is_enabled(LogLevel::Debug) {
            log.log(
              LogLevel::Debug,
              &format!("Received timer [{}] that has been removed, discarding", timer.key()),
              None,
              None,
            );
          }
          None
        },
      };
      if let Some(payload) = payload {
        self.handle_any_message(classic, payload.into_boxed())?;
      }
    } else if message.downcast_ref::<ReceiveTimeout>().is_some() {
      // Mirrors `ActorAdapter.aroundReceive` (`ActorAdapter.scala:102-107`):
      // the message is read when the timeout is handled, and a timeout that
      // was already queued when the behavior cancelled it is dropped.
      if let Some(payload) = self.state.cold().and_then(|cold| cold.receive_timeout_message.0.clone()) {
        self.handle_any_message(classic, payload.into_boxed())?;
      }
    } else if let Some(adapt) = message.downcast_ref::<AdaptMessage<T>>() {
      if let Some(run) = adapt.take() {
        self.with_safely_adapted(classic, run, Self::interpret_owned)?;
      }
    } else if let Some(adapt) = message.downcast_ref::<AdaptMessage<Box<dyn Any + Send>>>() {
      if let Some(run) = adapt.take() {
        self.with_safely_adapted(classic, run, Self::interpret_any_message)?;
      }
    } else if let Some(registered) = message.downcast_ref::<AdaptWithRegisteredMessageAdapter>() {
      if let Some(payload) = registered.take() {
        self.adapt_and_handle(classic, payload)?;
      }
    } else if let Some(carried) = message.downcast_ref::<CarriedMessage<PoisonPill>>() {
      self.handle_poison_pill(classic, carried)?;
    } else if let Some(carried) = message.downcast_ref::<ErasedCarriedMessage>() {
      if carried.carries::<PoisonPill>() {
        self.handle_poison_pill(classic, carried.as_carried())?;
      } else if let Some(payload) = carried.take() {
        self.handle_any_message(classic, payload)?;
      } else {
        Self::report_kept(classic, carried.as_carried(), &message);
      }
    } else if let Some(watch_msg) = message.downcast_ref::<ErasedWatchMessage>() {
      // A `watchWith` message reaches `aroundReceive` raw, so a PoisonPill there is a signal.
      match watch_msg.take() {
        | Some(payload) if payload.is::<PoisonPill>() => self.handle_signal(classic, &Signal::PoisonPill)?,
        | Some(payload) => self.handle_any_message(classic, payload)?,
        | None => {},
      }
    } else if message.downcast_ref::<PoisonPill>().is_some() {
      // A raw classic PoisonPill is a `Signal` in `aroundReceive`, whatever `T` is.
      self.handle_signal(classic, &Signal::PoisonPill)?;
    } else {
      // A classic actor and remoting may send an acknowledgement in another type than `T`.
      match StatusReply::retyped(TypeId::of::<T>(), message).try_into_inner::<T>() {
        | Ok(message) => self.handle_owned(classic, message)?,
        | Err(message) => {
          if let Some(copy) = self.classic_message.and_then(|read| read(&message)) {
            classic.discard(message);
            self.handle_owned(classic, copy)?;
          } else {
            // Mirrors `ActorAdapter.aroundReceive` (`ActorAdapter.scala:119-121`):
            // a message of another type flows through message handling so
            // `Ignore`/`Empty` behave as in `Behavior.scala:307-308,315-316`
            // (preserving the original payload even behind interceptors) and
            // receiving behaviors fail directly under supervision rather than
            // via `Signal::MessageAdaptionFailure`.
            self.handle_type_mismatch(classic, message)?;
          }
        },
      }
    }
    Ok(())
  }
}

impl<T: Send + 'static> Actor for ActorAdapter<T> {
  fn retains_message_during_receive(&self) -> bool {
    false
  }

  fn pre_start(&mut self, classic: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    if self.behavior.is_alive() {
      let started = {
        let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
        self.behavior.clone().start(&mut context)?
      };
      self.move_on_to(classic, started.validate_as_initial());
      self.clear_behavior_on_failure(classic);
    }
    if !self.behavior.is_alive() {
      // Unlike `next`, a start does not hand a failed behavior's cause to the
      // parent (`ActorAdapter.scala:303-311`): the parent sees `Terminated`.
      if let Some(callback) = self.behavior.post_stop_callback() {
        // Runs once, after `forget`, instead of when `PostStop` is interpreted.
        self.state.ensure_cold_mut().post_stop_callback.0 = Some(callback);
        self.move_on_to(classic, Behaviors::stopped());
      }
      classic.stop(&classic.self_ref());
    }
    Ok(())
  }

  /// Handles `message`.
  ///
  /// Mirrors `ActorAdapter.aroundReceive`. A typed message is tried first:
  /// every other kind of input is a type of its own, so the order in which
  /// the kinds are tried does not change which branch takes an input.
  fn receive(&mut self, classic: &mut ClassicActorContext<'_>, mut message: Message) -> Result<(), ActorError> {
    if let Some(carried) = message.downcast_mut::<CarriedMessage<T>>() {
      if CarriedMessage::<T>::carries::<PoisonPill>() {
        return self.handle_poison_pill(classic, carried);
      }
      let mut slot = carried.take_unique();
      if slot.is_none() {
        if let Some(shared) = message.downcast_ref::<CarriedMessage<T>>() {
          Self::report_kept(classic, shared, &message);
        }
        return Ok(());
      }
      let handled = self.handle_message(classic, &mut slot);
      if let Some(untaken) = slot {
        carried.put_back_unique(untaken);
        classic.discard(message);
      }
      return handled;
    }
    if let Some(carried) = message.downcast_ref::<CarriedMessage<T>>() {
      if CarriedMessage::<T>::carries::<PoisonPill>() {
        return self.handle_poison_pill(classic, carried);
      }
      return if let Some(taken) = carried.take() {
        self.handle_owned(classic, taken)
      } else {
        Self::report_kept(classic, carried, &message);
        Ok(())
      };
    }
    self.receive_other(classic, message)
  }

  /// Sends `PreRestart` to the behavior, and leaves the children alone.
  ///
  /// Mirrors `ActorAdapter.preRestart`, which overrides the classic default:
  /// the behavior is sent `PreRestart` instead of `PostStop`, and the
  /// children are not stopped. The new instance starts its initial behavior
  /// in `post_restart`, as `ActorAdapter.postRestart` does.
  fn pre_restart(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.cancel_timers();
    let result = self.interpret_last_signal(classic, &Signal::PreRestart);
    self.move_on_to(classic, Behaviors::stopped());
    result
  }

  fn post_stop_with_context(&mut self, classic: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    self.cancel_timers();
    // A behavior that has not started gets no signal (`ActorAdapter.scala:329-339`), and a failed
    // unstash in the first start installs nothing (`ActorAdapter.scala:303-311`).
    let result =
      if self.behavior.is_deferred() { Ok(()) } else { self.interpret_last_signal(classic, &Signal::PostStop) };
    self.move_on_to(classic, Behaviors::stopped());
    // `ComposedStoppingBehavior` runs the callback only after a successful `PostStop`.
    let callback = self.state.cold_mut().and_then(|cold| cold.post_stop_callback.take());
    if let (Ok(()), Some(callback)) = (&result, callback) {
      callback();
    }
    result
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    ActorAdapterState::<T>::supervisor_strategy()
  }
}

impl<T: 'static> Drop for ActorAdapter<T> {
  /// Drops the behavior of an actor that got no last signal. A panic may unwind here, so none leaves.
  fn drop(&mut self) {
    mem::replace(&mut self.behavior, Behaviors::stopped()).release(&mut UserDrop::discard);
  }
}
