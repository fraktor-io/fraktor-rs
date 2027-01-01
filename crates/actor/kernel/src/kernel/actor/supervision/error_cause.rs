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

//! The concrete value a failure threw, kept for the event it becomes.

use alloc::{boxed::Box, string::String};
use core::{
  any::{Any, TypeId},
  error::Error,
  fmt,
};

use fraktor_actor_domain::event::CausePayload;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::{
  actor::error::{ActorInitializationError, ActorKilledError, StashError, StashOverflowError},
  actor::supervision::{ActorError, CauseReadBusy, DeathPactError, FailureCause},
  execution_host::DropBoth,
  pattern::{circuit_breaker::error::CircuitBreakerOpenError, ErrorMessage, StatusAskError},
  quiet_drop::QuietDrop,
  routing::AskTimeoutError,
  serialization::{SerializationError, SerializationErrorKind},
  sync::{Arc, LockCell, SpinLockFactory},
};

/// The boxed panic payload the catcher hands over.
use core::mem;
type Payload = Box<dyn Any + Send>;

/// The value a failure threw.
///
/// Pekko keeps the `Throwable` a failing actor raised on the `Error` event it
/// publishes, so a subscriber reads the value itself and the runtime class of
/// the cause. The port keeps the panic payload here instead. A `&'static str`
/// and a `String` are `Sync` and are shared as they are, the same way the
/// logger shares a cause; any other payload only promises `Send`, so it lives
/// in a single slot that one reader takes it out of and puts it back into.
/// That keeps the event `Send + Sync` and lets a type query answer even while
/// the value is lent out.
///
/// The actor that fails, its parent, the restart and the event share the value, and the last one of
/// them drops it in the middle of its work. So the value keeps the panic of that drop inside.
#[derive(Clone)]
pub(crate) enum ErrorCause {
  /// A payload that is `Send + Sync`, shared the way the logger shares a cause.
  Shared {
    /// The value.
    value: QuietDrop<Arc<dyn Any + Send + Sync>>,
    /// Whether the value was declared a
    /// [`NoStackTrace`](crate::kernel::actor::supervision::NoStackTrace).
    no_stack_trace: bool,
  },
  /// A payload that is only known to be `Send`, in a slot a reader lends it out
  /// of.
  Captured {
    /// The concrete type, read once when the payload is captured so that
    /// [`is`](Self::is) and [`type_id`](Self::type_id) never need the slot.
    type_id: TypeId,
    /// The slot the payload is kept in. It is empty only while one reader
    /// holds the value.
    slot: QuietDrop<Arc<LockCell<Option<Payload>>>>,
  },
  /// A value that was raised around another failure.
  ///
  /// It holds the value itself, which is not a `Caused` one, and the failure below it. Both are
  /// there until the drop.
  Caused(DropBoth<Arc<ErrorCause>, FailureCause>),
}

impl ErrorCause {
  /// Keeps `value` in [`Self::Shared`], without the mark of a
  /// [`NoStackTrace`](crate::kernel::actor::supervision::NoStackTrace).
  pub(crate) const fn shared_value(value: Arc<dyn Any + Send + Sync>) -> Self {
    Self::Shared { value: QuietDrop::new(value), no_stack_trace: false }
  }

  /// Keeps `error` in [`Self::Shared`] directly without allocating or locking.
  pub(crate) fn from_actor_error(error: ActorError) -> Self {
    error.into_error_cause()
  }

  /// Keeps `cause` in [`Self::Shared`].
  #[cfg(target_has_atomic = "ptr")]
  pub(crate) fn from_shared_arc<C: Send + Sync + 'static>(cause: Arc<C>) -> Self {
    Self::shared_value(cause as Arc<dyn Any + Send + Sync>)
  }

  /// Keeps `cause` in [`Self::Shared`] on targets without pointer-width atomics.
  #[cfg(not(target_has_atomic = "ptr"))]
  pub(crate) fn from_shared_arc<C: Send + Sync + 'static>(cause: Arc<C>) -> Self {
    let raw: *const C = Arc::into_raw(cause);
    let raw: *const (dyn Any + Send + Sync) = raw;
    // SAFETY: `raw` comes from `Arc::into_raw` on `Arc<C>` and carries `C`'s
    // vtable (preserving the exact size and alignment of `C`), while
    // `portable_atomic_util::Arc` stores `ArcInner<T>` as `#[repr(C)]` and
    // recovers the header via `align_of_val(&*raw)`. Ownership transfers once.
    Self::shared_value(unsafe { Arc::from_raw(raw) })
  }

  /// Keeps `payload`, sharing it when its concrete type is one the logger can
  /// share and giving it a slot otherwise. A raised [`ActorError`] gives the
  /// failure it carries, as when a hook returns it.
  pub(crate) fn from_payload(payload: Payload) -> Self {
    let payload = match payload.downcast::<ActorError>() {
      | Ok(error) => return Self::from_actor_error(*error),
      | Err(other) => other,
    };
    if let Some(text) = payload.downcast_ref::<&'static str>().copied() {
      return Self::shared_value(Arc::from(Box::new(text) as Box<dyn Any + Send + Sync>));
    }
    match payload.downcast::<String>() {
      | Ok(text) => Self::shared_value(Arc::from(Box::new(*text) as Box<dyn Any + Send + Sync>)),
      | Err(payload) => {
        let type_id = payload.as_ref().type_id();
        let below = Self::own_cause(payload.as_ref()).cloned().map(FailureCause::from_actor_error);
        let captured = Self::Captured {
          type_id,
          slot: QuietDrop::new(Arc::new(LockCell::new(SpinLockFactory.new_lock(), "ErrorCause::slot", Some(payload)))),
        };
        captured.with_below(below)
      },
    }
  }

  /// Returns the cause that `value` has of its own, which is the `getCause` of an
  /// `ActorInitializationException` (`Actor.scala:198-199`), of an
  /// `AskTimeoutException` (`AskSupport.scala:39-42`), or of the failure that an
  /// [`ActorError`] is.
  pub(crate) fn own_cause(value: &dyn Any) -> Option<&ActorError> {
    if let Some(error) = value.downcast_ref::<ActorError>() {
      return error.cause();
    }
    match value.downcast_ref::<ActorInitializationError>() {
      | Some(error) => error.cause(),
      | None => value.downcast_ref::<AskTimeoutError>()?.cause(),
    }
  }

  /// Returns this value raised around `below`, or as it is without one.
  pub(crate) fn with_below(self, below: Option<FailureCause>) -> Self {
    if below.is_none() {
      return self;
    }
    let thrown = match &self {
      | Self::Caused(values) => values.first().cloned(),
      | Self::Shared { .. } | Self::Captured { .. } => Some(Arc::new(self)),
    };
    Self::Caused(DropBoth::new(thrown, below))
  }

  /// Returns the `TypeId` of the value, whatever kind of payload it is.
  ///
  /// A captured payload answers from the type read when it was captured, so
  /// this never takes the slot and may be called while the value is lent out.
  pub(crate) fn type_id(&self) -> TypeId {
    match self {
      | Self::Shared { value, .. } => {
        let value: &(dyn Any + Send + Sync) = value.as_ref();
        value.type_id()
      },
      | Self::Captured { type_id, .. } => *type_id,
      // `Arc` has a `type_id` of its own, which would name the `Arc`.
      | Self::Caused(values) => values.first().map_or(TypeId::of::<Self>(), |thrown| thrown.as_ref().type_id()),
    }
  }

  /// Returns whether the value has the concrete type `T`.
  pub(crate) fn is<T: 'static>(&self) -> bool {
    self.type_id() == TypeId::of::<T>()
  }

  /// Returns which of the kernel's own exceptions the value is, or whether it was
  /// declared a `NoStackTrace` of an application, without taking the slot.
  pub(crate) fn payload(&self) -> CausePayload {
    if self.is::<ActorKilledError>() {
      CausePayload::ActorKilled
    } else if self.is::<DeathPactError>() {
      CausePayload::DeathPact
    } else if self.is::<AskTimeoutError>() {
      CausePayload::AskTimeout
    } else if self.is_marked_no_stack_trace() {
      CausePayload::ApplicationNoStackTrace
    } else {
      CausePayload::Other
    }
  }

  /// Returns whether the kernel gave `value` to an actor as one of the exceptions
  /// that Pekko raises with `NoStackTrace`.
  ///
  /// An actor passes such an error on with `?`, which does not see a mark. These are
  /// `CircuitBreakerOpenException` (`CircuitBreaker.scala:1084-1088`),
  /// `StashOverflowException` (`Stash.scala:282-284`), `JavaSerializationException`
  /// (`Serializer.scala:425`) and `StatusReply.ErrorMessage`
  /// (`StatusReply.scala:182-184`), the last one also behind the shared pointer that a
  /// failed reply gives. The other failures of `stash` and of a serializer have a
  /// stack trace.
  pub(crate) fn is_passed_on_no_stack_trace(value: &dyn Any) -> bool {
    if let Some(error) = value.downcast_ref::<StashError>() {
      return matches!(error, StashError::Overflow(_));
    }
    if let Some(error) = value.downcast_ref::<SerializationError>() {
      return error.kind() == SerializationErrorKind::JavaSerializationDisabled;
    }
    let reply = match value.downcast_ref::<StatusAskError>() {
      | Some(StatusAskError::Reply(error)) => Some(error),
      | _ => value.downcast_ref::<Arc<dyn Error + Send + Sync>>(),
    };
    reply.is_some_and(|error| error.is::<ErrorMessage>())
      || value.is::<ErrorMessage>()
      || value.is::<StashOverflowError>()
      || value.is::<CircuitBreakerOpenError>()
  }

  /// Returns whether the value was declared a
  /// [`NoStackTrace`](crate::kernel::actor::supervision::NoStackTrace) when its
  /// [`ActorError`] was made, or is one that the kernel gave to the actor.
  fn is_marked_no_stack_trace(&self) -> bool {
    match self {
      | Self::Shared { value, no_stack_trace } => {
        let value: &(dyn Any + Send + Sync) = value.as_ref();
        *no_stack_trace || Self::is_passed_on_no_stack_trace(value)
      },
      | Self::Captured { .. } => false,
      | Self::Caused(values) => values.first().is_some_and(|thrown| thrown.is_marked_no_stack_trace()),
    }
  }

  /// Borrows the value as `&T` when it has the concrete type `T`.
  ///
  /// A shared value is read without a lock. A captured value is taken out of
  /// its slot inside the lock, `f` runs outside the lock, and the value is put
  /// back when this returns. A value of another type answers `Ok(None)`, and a
  /// value of the requested type that another call holds answers
  /// [`CauseReadBusy`].
  pub(crate) fn with_ref<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    match self {
      | Self::Shared { value, .. } => Ok(value.as_ref().downcast_ref::<T>().map(f)),
      | Self::Captured { type_id, slot } => {
        if *type_id != TypeId::of::<T>() {
          return Ok(None);
        }
        let Some(payload) = slot.with(Option::take) else {
          return Err(CauseReadBusy);
        };
        let loan = CauseLoan { slot, payload: Some(payload) };
        let Some(target) = loan.value::<T>() else {
          return Ok(None);
        };
        let result = f(target);
        drop(loan);
        Ok(Some(result))
      },
      | Self::Caused(values) => values.first().map_or(Ok(None), |thrown| thrown.with_ref(f)),
    }
  }

  /// Lends the value to `f`, whatever its concrete type, the way
  /// [`with_ref`](Self::with_ref) lends a value of a known type.
  pub(crate) fn with_any<R>(&self, f: impl FnOnce(&(dyn Any + Send)) -> R) -> Result<R, CauseReadBusy> {
    match self {
      | Self::Shared { value, .. } => Ok(f(value.as_ref())),
      | Self::Captured { slot, .. } => {
        let Some(payload) = slot.with(Option::take) else {
          return Err(CauseReadBusy);
        };
        let loan = CauseLoan { slot, payload: Some(payload) };
        let result = loan.payload.as_deref().map(f);
        drop(loan);
        result.ok_or(CauseReadBusy)
      },
      | Self::Caused(values) => values.first().map_or(Err(CauseReadBusy), |thrown| thrown.with_any(f)),
    }
  }

  /// Returns whether both hold the same value, not merely equal ones.
  pub(crate) fn same_value(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Shared { value: left, .. }, Self::Shared { value: right, .. }) => Arc::ptr_eq(left, right),
      | (Self::Captured { slot: left, .. }, Self::Captured { slot: right, .. }) => Arc::ptr_eq(left, right),
      | (Self::Caused(left), Self::Caused(right)) => {
        left.first().zip(right.first()).is_some_and(|(left, right)| left.same_value(right))
      },
      | _ => false,
    }
  }

  /// Returns the value as the shared pointer the logger takes, when it can be
  /// shared.
  pub(crate) fn shared(&self) -> Option<Arc<dyn Any + Send + Sync>> {
    match self {
      | Self::Shared { value, .. } => Some(Arc::clone(value)),
      | Self::Captured { .. } => None,
      | Self::Caused(values) => values.first()?.shared(),
    }
  }

  /// Returns the value without the failure that it was raised around.
  pub(crate) fn thrown(&self) -> Self {
    let thrown = match self {
      | Self::Caused(values) => values.first().map(Arc::as_ref),
      | Self::Shared { .. } | Self::Captured { .. } => None,
    };
    thrown.unwrap_or(self).clone()
  }

  /// Shares the value itself, without the failure that it was raised around.
  pub(crate) fn hold(&self) -> Option<HeldValue> {
    match self {
      | Self::Shared { value, .. } => Some(HeldValue::Shared(Arc::clone(value))),
      | Self::Captured { slot, .. } => Some(HeldValue::Captured(Arc::clone(slot))),
      | Self::Caused(values) => values.first()?.hold(),
    }
  }

  /// Returns the failure that the value was raised around.
  pub(crate) fn below(&self) -> Option<&FailureCause> {
    match self {
      | Self::Caused(values) => values.second(),
      | Self::Shared { .. } | Self::Captured { .. } => None,
    }
  }

  /// Extracts a boxed payload for [`RunOutcome::Failed`] when bridging
  /// [`HookOutcome`](crate::kernel::actor::supervision::HookOutcome) to
  /// `WeakActorSystem::receive_directly`.
  #[cfg(feature = "test-support")]
  pub(crate) fn into_payload(self) -> Option<Payload> {
    match self {
      | Self::Shared { value: cause, .. } => {
        if let Some(text) = cause.downcast_ref::<&'static str>() {
          Some(Box::new(*text))
        } else if let Some(text) = cause.downcast_ref::<String>() {
          Some(Box::new(text.clone()))
        } else {
          Some(Box::new(Arc::clone(&cause)))
        }
      },
      | Self::Captured { slot, .. } => slot.with(Option::take),
      | Self::Caused(values) => values.first()?.as_ref().clone().into_payload(),
    }
  }
}

/// The value of an [`ErrorCause`], held by someone who lets its panic out.
///
/// An [`ErrorCause`] does not know whether it is the last one, so it keeps the panic of the drop
/// inside. Whoever wants to hear of that panic holds this too, and drops it behind every
/// [`ErrorCause`] of its own (#3907).
#[derive(Clone)]
#[expect(dead_code, reason = "a held value is only dropped")]
pub(crate) enum HeldValue {
  Shared(Arc<dyn Any + Send + Sync>),
  Captured(Arc<LockCell<Option<Payload>>>),
}

/// A payload a reader has taken out of its slot.
///
/// The slot is empty for as long as this lives, and the payload goes back when
/// it drops, including when `f` unwinds. The caller runs its callback and
/// drops the callback's captures, its result, and any final `Arc` outside the
/// slot's lock.
struct CauseLoan<'a> {
  slot: &'a LockCell<Option<Payload>>,
  payload: Option<Payload>,
}

impl CauseLoan<'_> {
  fn value<T: 'static>(&self) -> Option<&T> {
    self.payload.as_deref()?.downcast_ref::<T>()
  }
}

impl Drop for CauseLoan<'_> {
  fn drop(&mut self) {
    // The slot holds nothing while the loan lives, so the swap puts the
    // payload back and leaves this field empty. The swap never drops an
    // external value under the lock.
    self.slot.with(|slot| mem::swap(slot, &mut self.payload));
  }
}

impl fmt::Debug for ErrorCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("ErrorCause(..)")
  }
}
