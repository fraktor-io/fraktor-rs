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
use fraktor_actor_typed_domain::behavior::NextBehaviorStep;

use crate::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, ChildFailed, MessageAdaptionFailure, Signal, Terminated},
  internal::{
    adapter::{
      actor::{ActorAdapterState, ActorContextAdapter, ComposedStoppingBehavior, TypeMismatchMessage},
      carried::CarriedMessage,
      classic::ClassicRef,
      guardian::GuardianStartupBehavior,
      logger::KernelActorLogger,
      AdaptMessage, AdaptWithRegisteredMessageAdapter, ErasedWatchMessage,
    },
    behavior::PartialAnyReceive,
    supervision::{SupervisorSignal, TypedActorFailedError},
    timer::{actor::ActorTimersHandle, TimerMsg},
  },
  logging::{ActorLogger, LogLevel},
  props::{DispatcherSelector, MailboxSelector, Props as TypedProps},
  stash::UnstashError,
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
/// actor, under `Behaviors.supervise`. Before it sends `PreRestart` or
/// `PostStop`, the actor moves on to the behavior a stash kept while it handed
/// that behavior a message that failed, as Pekko's `handleUnstashException`
/// installs it.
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
  post_stop_callback: Option<Arc<dyn Fn() + Send + Sync>>,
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
      post_stop_callback: None,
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

  /// Handles what an envelope held, or nothing when its message was taken
  /// before.
  ///
  /// `ActorAdapter.aroundReceive` takes a signal before a protocol message
  /// (`ActorAdapter.scala:117-121`).
  fn handle_carried(&mut self, classic: &mut ClassicActorContext<'_>, slot: &mut Option<T>) -> Result<(), ActorError> {
    match slot {
      | Some(message) if Self::is_poison_pill(message) => self.handle_signal(classic, &Signal::PoisonPill),
      | Some(_) => self.handle_message(classic, slot),
      | None => Ok(()),
    }
  }

  /// Reports `message` as unhandled when a serializer keeps what is in its envelope, which this actor
  /// can then not take by value.
  fn report_kept<U: 'static>(classic: &mut ClassicActorContext<'_>, carried: &CarriedMessage<U>, message: &Message) {
    if carried.holds_message() {
      classic.unhandled(message.clone());
    }
  }

  /// Handles the message in `slot`, which stays there until the behavior takes
  /// it.
  fn handle_message(&mut self, classic: &mut ClassicActorContext<'_>, slot: &mut Option<T>) -> Result<(), ActorError> {
    UnstashError::unwrapping(|| self.interpret_message(classic, slot))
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
    self.next(classic, next, || {
      Some(slot.take().map_or_else(CarriedMessage::<T>::empty, CarriedMessage::new).into_message())
    })
  }

  fn handle_any_message(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Box<dyn Any + Send>,
  ) -> Result<(), ActorError> {
    UnstashError::unwrapping(|| self.interpret_any_message(classic, message))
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
        self.next(classic, next, || Some(CarriedMessage::<T>::empty().into_message()))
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
        self.next(classic, Behavior::unhandled(), || Some(envelope))
      },
    }
  }

  fn handle_type_mismatch(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    UnstashError::unwrapping(|| self.interpret_type_mismatch(classic, message))
  }

  fn interpret_type_mismatch(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    let mismatch = TypeMismatchMessage::new(message.clone());
    let interpreted = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_any_message_partial(&mut context, Box::new(mismatch))?
    };
    match interpreted {
      | PartialAnyReceive::Handled(next) => self.next(classic, next, || Some(message)),
      | PartialAnyReceive::Unhandled(_) => self.next(classic, Behavior::unhandled(), || Some(message)),
    }
  }

  fn adapt_and_handle(&mut self, classic: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(carried) = message.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>() {
      let Some(payload) = carried.take() else {
        Self::report_kept(classic, carried, &message);
        return Ok(());
      };
      let message_type = (*payload).type_id();
      let adapter = self
        .state
        .message_adapters
        .iter()
        .find(|(ty, _)| *ty == message_type)
        .or_else(|| self.state.message_adapters.iter().find(|(ty, _)| *ty == TypeId::of::<Box<dyn Any + Send>>()))
        .map(|(_, f)| Arc::clone(f));
      if let Some(adapt) = adapter {
        self.with_safely_adapted(classic, move || adapt(payload), Self::interpret_any_message)?;
      } else {
        classic.unhandled(CarriedMessage::new(payload).into_message());
      }
      return Ok(());
    }
    let mut pending = Some(message);
    for (ty, f) in &self.state.message_adapters {
      let Some((_, extract)) = self.state.message_adapter_extractors.iter().find(|(ety, _)| ety == ty) else {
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
      | Err(failure) if adapted => Err(UnstashError::unwrap_caught(failure)),
      | Err(failure) => self.adaption_failed(classic, failure.into_error()),
    }
  }

  fn adaption_failed(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    exception: ActorError,
  ) -> Result<(), ActorError> {
    self.handle_signal(classic, &Signal::MessageAdaptionFailure(MessageAdaptionFailure::new(exception)))
  }

  fn handle_signal(&mut self, classic: &mut ClassicActorContext<'_>, signal: &Signal) -> Result<(), ActorError> {
    UnstashError::unwrapping(|| self.interpret_signal(classic, signal))
  }

  fn interpret_signal(&mut self, classic: &mut ClassicActorContext<'_>, signal: &Signal) -> Result<(), ActorError> {
    let next = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_signal(&mut context, signal)?
    };
    self.next(classic, next, || None)
  }

  fn handle_supervisor_signal(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    signal: SupervisorSignal,
  ) -> Result<(), ActorError> {
    UnstashError::unwrapping(|| self.interpret_supervisor_signal(classic, signal))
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
    self.next(classic, next, || None)
  }

  /// Moves on to `next`, the behavior the current behavior returned for an
  /// input, and builds the message envelope only when the
  /// behavior left it unhandled.
  ///
  /// The envelope holds the message a behavior gave back, and is empty when
  /// the behavior took the message by value. A signal has none.
  ///
  /// Mirrors `ActorAdapter.next` with `Behavior.canonicalize`: `same` and
  /// `unhandled` keep the current behavior as it is, without resolving it
  /// again.
  fn next(
    &mut self,
    classic: &mut ClassicActorContext<'_>,
    next: Behavior<T>,
    unhandled: impl FnOnce() -> Option<Message>,
  ) -> Result<(), ActorError> {
    match NextBehaviorStep::of(next.tag()) {
      | NextBehaviorStep::KeepCurrent => {},
      | NextBehaviorStep::Unhandled => {
        self.clear_behavior_on_failure();
        if let Some(message) = unhandled() {
          classic.unhandled(message);
        }
        return Ok(());
      },
      | NextBehaviorStep::Fail => {
        if let Some(cause) = next.failed_cause() {
          if self.rethrow_typed_failure {
            let cause = UnstashError::unwrap(cause);
            let described = classic.system().describe_failure(cause).unwrap_or_else(|| cause.clone());
            return Err(ActorError::from(TypedActorFailedError::new(described)));
          }
          // The actor stops instead of failing, so the behavior a failed
          // unstash left behind is installed now, as a restart or a stop after
          // a failure installs it, and is sent `PostStop`.
          self.install_behavior_on_failure();
        }
        classic.stop(&classic.self_ref());
      },
      | NextBehaviorStep::Stop => {
        let stop_callback = next.post_stop_callback();
        let last_behavior = self.behavior.clone();
        self.behavior =
          Behavior::from_extensible(Arc::new(ComposedStoppingBehavior::new(last_behavior, stop_callback)));
        classic.stop(&classic.self_ref());
      },
      | NextBehaviorStep::Resolve => {
        let resolved = {
          let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
          next.canonicalize(&self.behavior, &mut context)?
        };
        self.behavior = resolved;
      },
      | NextBehaviorStep::Replace => self.behavior = next,
    }
    self.clear_behavior_on_failure();
    Ok(())
  }

  /// Cancels every timer of the actor.
  ///
  /// Mirrors `ctx.cancelAllTimers()` in `ActorAdapter.preRestart` and
  /// `ActorAdapter.postStop`.
  fn cancel_timers(&self) {
    if let Some(timers) = &self.state.timers {
      timers.cancel_every_timer();
    }
  }

  /// Forgets the behaviors a failed unstash left behind. Nearly every input finds
  /// none, so it asks first instead of dropping what is not there.
  #[inline]
  fn clear_behavior_on_failure(&mut self) {
    if self.state.on_failure.is_some() {
      self.state.on_failure = None;
    }
    if !self.state.nested_on_failure.is_empty() {
      self.state.nested_on_failure.clear();
    }
  }

  /// Moves on to the behavior a failed unstash left behind.
  ///
  /// Mirrors `ActorAdapter.handleUnstashException`.
  fn install_behavior_on_failure(&mut self) {
    self.state.nested_on_failure.clear();
    if let Some(failed) = self.state.on_failure.take() {
      self.behavior = failed;
    }
  }

  /// Returns whether `message` is a [`PoisonPill`], also one carried in a
  /// `Box<dyn Any + Send>` protocol.
  fn is_poison_pill(message: &T) -> bool {
    let message: &dyn Any = message;
    message.is::<PoisonPill>()
      || message.downcast_ref::<Box<dyn Any + Send>>().is_some_and(|inner| inner.is::<PoisonPill>())
  }

  fn terminated(&self, terminated: &ClassicTerminated) -> Signal {
    let actor_ref: ActorRef<Infallible> = ActorRef::new(Arc::new(ClassicRef::new(terminated.target().clone())));
    let cause = {
      let mut failures = self.state.child_failures.lock();
      failures.iter().position(|(child, _)| child == terminated.target()).map(|idx| failures.swap_remove(idx).1)
    };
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
      let signal = self.terminated(terminated);
      self.handle_signal(classic, &signal)?;
    } else if let Some(signal) = message.downcast_ref::<SupervisorSignal>() {
      self.handle_supervisor_signal(classic, *signal)?;
    } else if let Some(timer) = message.downcast_ref::<TimerMsg>() {
      // Mirrors `ActorAdapter.handleMessage` (`ActorAdapter.scala:136`), which
      // asks the timers with `ctx.log` before the behavior sees a `TimerMsg`
      // and drops one they no longer stand for.
      let log = self.state.logger.get_or_init(|| KernelActorLogger::from_classic(classic));
      let payload = match self.state.timers.as_ref() {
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
      if let Some(payload) = self.state.receive_timeout_message.clone() {
        self.handle_any_message(classic, payload.into_boxed())?;
      }
    } else if let Some(adapt) = message.downcast_ref::<AdaptMessage<T>>() {
      if let Some(run) = adapt.take() {
        self.with_safely_adapted(classic, run, |actor, classic, message| {
          actor.interpret_message(classic, &mut Some(message))
        })?;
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
      if carried.take().is_some() {
        self.handle_signal(classic, &Signal::PoisonPill)?;
      }
    } else if let Some(carried) = message.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>() {
      if let Some(payload) = carried.take() {
        if payload.is::<PoisonPill>() {
          self.handle_signal(classic, &Signal::PoisonPill)?;
        } else {
          self.handle_any_message(classic, payload)?;
        }
      } else {
        Self::report_kept(classic, carried, &message);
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
      match message.try_into_inner::<T>() {
        | Ok(message) => self.handle_message(classic, &mut Some(message))?,
        | Err(message) => {
          if let Some(message) = self.classic_message.and_then(|read| read(&message)) {
            self.handle_message(classic, &mut Some(message))?;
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
      self.behavior = started.validate_as_initial();
      self.clear_behavior_on_failure();
    }
    if !self.behavior.is_alive() {
      // Unlike `next`, a start does not hand a failed behavior's cause to the
      // parent (`ActorAdapter.scala:303-311`): the parent sees `Terminated`.
      if let Some(callback) = self.behavior.post_stop_callback() {
        // Runs once, after `forget`, instead of when `PostStop` is interpreted.
        self.post_stop_callback = Some(callback);
        self.behavior = Behaviors::stopped();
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
  fn receive(&mut self, classic: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(carried) = message.downcast_ref::<CarriedMessage<T>>() {
      let mut slot = carried.take();
      if slot.is_none() {
        Self::report_kept(classic, carried, &message);
      }
      return self.handle_carried(classic, &mut slot);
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
    self.install_behavior_on_failure();
    let result = {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_signal(&mut context, &Signal::PreRestart)
    };
    self.behavior = Behaviors::stopped();
    result.map(|_| ())
  }

  fn post_stop_with_context(&mut self, classic: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    self.cancel_timers();
    self.install_behavior_on_failure();
    let result = if !self.behavior.is_deferred() {
      let mut context = ActorContextAdapter::new(classic, &self.behavior, &mut self.state);
      self.behavior.interpret_signal(&mut context, &Signal::PostStop)
    } else {
      Ok(Behaviors::stopped())
    };
    self.behavior = Behaviors::stopped();
    // `ComposedStoppingBehavior` runs the callback only after a successful `PostStop`.
    if let (Ok(_), Some(callback)) = (&result, self.post_stop_callback.take()) {
      callback();
    }
    result.map(|_| ())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.state.supervisor_strategy()
  }
}
