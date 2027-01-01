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

//! The typed, `no_std`-compatible failure value returned by actor hooks.

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  any::{self, Any},
  error::Error,
  fmt, iter,
};

use fraktor_actor_port::PanicPayload;

use crate::kernel::{
  actor::supervision::{ErrorCause, FailureCause, FailureDescriptions, HeldValue, NoStackTrace},
  execution_host::{catch_unwind, DropBoth},
  quiet_drop::QuietDrop,
  sync::Arc,
  user_value::UserValue,
};

#[cfg(test)]
#[path = "actor_error_test.rs"]
mod tests;

/// Static dispatch table for one concrete error type stored in [`ActorError`].
struct ErrorVTable {
  cause_type: fn() -> &'static str,
  display: fn(&(dyn Any + Send + Sync), &mut fmt::Formatter<'_>) -> fmt::Result,
  debug: fn(&(dyn Any + Send + Sync), &mut fmt::Formatter<'_>) -> fmt::Result,
  as_error: fn(&(dyn Any + Send + Sync)) -> Option<&(dyn Error + Send + Sync + 'static)>,
  /// Whether the type was declared a [`NoStackTrace`] when the failure was made.
  no_stack_trace: bool,
}

/// Internal `core::error::Error` wrapper for ad-hoc text errors created via
/// [`ActorError::message`].
#[derive(Debug)]
struct MessageError(String);

impl fmt::Display for MessageError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl Error for MessageError {}

/// Internal holder for non-`Sync` panic payloads bridged from `std::panic::catch_unwind`,
/// with the type name and the text a system's `FailureDescriptions` gave the
/// payload, once one has.
struct PanicPayloadHolder {
  cause: ErrorCause,
  /// The cause that the payload has of its own, read before the payload is kept.
  own_cause: Option<ActorError>,
  /// The payload itself. It goes last, and its panic reaches the owner of the error, which `cause`
  /// keeps inside.
  payload: Option<HeldValue>,
  description: Option<(&'static str, String)>,
}

impl PanicPayloadHolder {
  /// The table of every panic payload: a described payload shows its
  /// description, any other `<panic>`.
  const VTABLE: &ErrorVTable = &ErrorVTable {
    cause_type: any::type_name::<Box<dyn Any + Send>>,
    display: |any, formatter| formatter.write_str(Self::text(any)),
    debug: |any, formatter| formatter.write_str(Self::text(any)),
    as_error: |_| None,
    no_stack_trace: false,
  };

  fn text(any: &(dyn Any + Send + Sync)) -> &str {
    match any.downcast_ref::<Self>().and_then(|holder| holder.description.as_ref()) {
      | Some((_, text)) => text,
      | None => "<panic>",
    }
  }
}

/// The value of an [`ActorError`] that was given a cause. As an [`Error`] it is that
/// failure, whose source is the cause.
#[derive(Clone)]
struct CausedValue {
  vtable: &'static ErrorVTable,
  /// The cause in `values`, as the parent of the failed actor reads it. It keeps every panic
  /// inside, so it goes first, and takes no value along.
  below: FailureCause,
  /// The value, and the cause that it has of its own, if any, with the given one after it.
  values: DropBoth<Arc<dyn Any + Send + Sync>, ActorError>,
}

impl fmt::Display for CausedValue {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.values.first().map_or(Ok(()), |value| (self.vtable.display)(value.as_ref(), formatter))
  }
}

impl fmt::Debug for CausedValue {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.values.first().map_or(Ok(()), |value| (self.vtable.debug)(value.as_ref(), formatter))
  }
}

impl Error for CausedValue {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.values.second()?.as_source()
  }
}

/// Thin `core::error::Error` adapter returned by [`ActorError::into_boxed_error`].
struct BoxedActorError(ActorError);

impl fmt::Display for BoxedActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, formatter)
  }
}

impl fmt::Debug for BoxedActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.0, formatter)
  }
}

impl Error for BoxedActorError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.0.as_source().and_then(Error::source)
  }
}

/// The failure value returned by a classic or typed actor hook (`Result<_, ActorError>`).
///
/// Mirrors the `Throwable` that a Pekko actor throws to trigger supervision
/// (`ActorCell.scala:569-585`), without requiring `std::panic::catch_unwind`:
///
/// - `ActorError` intentionally does **not** implement `core::error::Error` so that the blanket
///   `impl<E: core::error::Error + Send + Sync + 'static> From<E> for ActorError` compiles without
///   colliding with `core`'s reflexive `From<T> for T` (`E0119`). Any `core::error::Error + Send +
///   Sync + 'static` value converts directly with `?`.
/// - The concrete value is kept in a single `Arc<dyn Any + Send + Sync>` (using
///   `crate::kernel::sync::Arc` for `no_std` and `thumbv6m`/`thumbv7em` portability), so converting
///   into `ErrorCause::Shared` is zero-copy, lock-free, and preserves exact `TypeId`,
///   `type_name::<E>()`, `Arc::ptr_eq` identity, and `core::error::Error::source` traversal.
/// - Callers that need a `core::error::Error` trait object at an external boundary can use
///   [`as_error`](Self::as_error) or [`into_boxed_error`](Self::into_boxed_error).
#[derive(Clone)]
pub struct ActorError {
  value: Arc<dyn Any + Send + Sync>,
  vtable: &'static ErrorVTable,
}

impl PartialEq for ActorError {
  /// Compares as Pekko compares two `Throwable`s: by reference, as
  /// [`same_instance`](Self::same_instance) does.
  fn eq(&self, other: &Self) -> bool {
    self.same_instance(other)
  }
}

impl Eq for ActorError {}

impl ActorError {
  /// Runs `body`, and returns its failure as a payload whether it returned the
  /// error or raised it on a host that catches panics.
  pub(crate) fn catch<R>(body: impl FnOnce() -> Result<R, Self>) -> Result<R, PanicPayload> {
    catch_unwind(body)?.map_err(|error| Box::new(error) as PanicPayload)
  }

  /// Creates an [`ActorError`] carrying a human-readable message.
  pub fn message(message: impl Into<String>) -> Self {
    Self::from(MessageError(message.into()))
  }

  /// Creates an [`ActorError`] carrying an arbitrary concrete value `T` that
  /// does not necessarily implement `core::error::Error`.
  ///
  /// The value `T` is stored directly without an extra wrapper so
  /// [`is::<T>`](Self::is), [`downcast_ref::<T>`](Self::downcast_ref), and
  /// `FailureCause::is::<T>` / `with_ref::<T>` match `T` directly.
  pub fn custom<T: Any + Send + Sync + fmt::Display + fmt::Debug + 'static>(value: T) -> Self {
    Self::from_value(value, const { &Self::custom_vtable::<T, false>() })
  }

  /// Creates an [`ActorError`] carrying `error`, which a logger prints without a
  /// stack trace.
  ///
  /// Mirrors an exception that mixes in `NoStackTrace` (`Logging.scala:1167`). In
  /// everything else the failure is the one that [`From`] makes of `error`.
  pub fn no_stack_trace<E: Error + NoStackTrace + Send + Sync + 'static>(error: E) -> Self {
    Self::marked(error)
  }

  /// Creates what [`no_stack_trace`](Self::no_stack_trace) does for one `error` of a
  /// type that is not always a [`NoStackTrace`].
  pub(crate) fn marked<E: Error + Send + Sync + 'static>(error: E) -> Self {
    Self::from_value(error, const { &Self::error_vtable::<E, true>() })
  }

  /// Creates an [`ActorError`] carrying an arbitrary concrete value `T` that does
  /// not necessarily implement `core::error::Error`, and that a logger prints
  /// without a stack trace.
  ///
  /// Mirrors an exception that mixes in `NoStackTrace` (`Logging.scala:1167`). In
  /// everything else the failure is the one that [`custom`](Self::custom) makes of
  /// `value`.
  pub fn custom_no_stack_trace<T: Any + NoStackTrace + Send + Sync + fmt::Display + fmt::Debug + 'static>(
    value: T,
  ) -> Self {
    Self::from_value(value, const { &Self::custom_vtable::<T, true>() })
  }

  fn from_value<T: Any + Send + Sync>(value: T, vtable: &'static ErrorVTable) -> Self {
    let boxed: Box<dyn Any + Send + Sync> = Box::new(value);
    Self { value: Arc::from(boxed), vtable }
  }

  const fn custom_vtable<T, const NO_STACK_TRACE: bool>() -> ErrorVTable
  where
    T: Any + Send + Sync + fmt::Display + fmt::Debug + 'static,
  {
    ErrorVTable {
      cause_type: any::type_name::<T>,
      display: |any, formatter| match any.downcast_ref::<T>() {
        | Some(concrete) => fmt::Display::fmt(concrete, formatter),
        | None => formatter.write_str(any::type_name::<T>()),
      },
      debug: |any, formatter| match any.downcast_ref::<T>() {
        | Some(concrete) => fmt::Debug::fmt(concrete, formatter),
        | None => formatter.write_str(any::type_name::<T>()),
      },
      as_error: |_| None,
      no_stack_trace: NO_STACK_TRACE,
    }
  }

  const fn error_vtable<E, const NO_STACK_TRACE: bool>() -> ErrorVTable
  where
    E: Error + Send + Sync + 'static,
  {
    ErrorVTable {
      as_error: |any| any.downcast_ref::<E>().map(|concrete| concrete as &(dyn Error + Send + Sync + 'static)),
      ..Self::custom_vtable::<E, NO_STACK_TRACE>()
    }
  }

  /// Converts a boxed panic payload caught by an `ExecutionHost` into an
  /// [`ActorError`], preserving exact `TypeId` matching via [`Self::is`].
  pub fn from_panic_payload(payload: Box<dyn Any + Send>) -> Self {
    if let Some(text) = payload.downcast_ref::<&'static str>().copied() {
      return Self::custom(text);
    }
    let payload = match payload.downcast::<String>() {
      | Ok(text) => return Self::custom(*text),
      | Err(other) => other,
    };
    let payload = match payload.downcast::<Self>() {
      | Ok(error) => return *error,
      | Err(other) => other,
    };
    let own_cause = ErrorCause::own_cause(payload.as_ref()).cloned();
    let cause = ErrorCause::from_payload(payload);
    let payload = cause.hold();
    let holder = PanicPayloadHolder { cause, own_cause, payload, description: None };
    let holder: Box<dyn Any + Send + Sync> = Box::new(holder);
    Self { value: Arc::from(holder), vtable: PanicPayloadHolder::VTABLE }
  }

  /// Converts a panic that a `FailureCatcher` caught, which it named `cause_type`
  /// and gave the text `message`.
  pub(crate) fn from_caught_panic(payload: PanicPayload, cause_type: &'static str, message: Option<&str>) -> Self {
    let error = Self::from_panic_payload(payload);
    match message {
      | Some(message) => error.described(|_| Some((cause_type, String::from(message)))).unwrap_or(error),
      | None => error,
    }
  }

  /// Returns this failure raised around `cause`, which
  /// [`cause`](Self::cause) leads to. Everything else about it stays.
  ///
  /// Mirrors the `cause` that `RuntimeException(message, cause)` takes. A value
  /// that has a cause of its own, as an `AskTimeoutError` can, keeps it, and
  /// `cause` comes after the last failure below it. A failure that is there
  /// already is not added again.
  #[must_use]
  pub fn with_cause(self, cause: Self) -> Self {
    let cause = match self.own_cause() {
      | Some(own) => own.clone().followed_by(cause),
      | None => cause,
    };
    self.raised_around(cause)
  }

  /// Returns this failure with `cause` directly below it.
  fn raised_around(self, cause: Self) -> Self {
    let value = Arc::clone(self.thrown_value());
    let below = FailureCause::from_actor_error(cause.clone());
    let values = DropBoth::new(Some(value), Some(cause));
    let caused: Box<dyn Any + Send + Sync> = Box::new(CausedValue { vtable: self.vtable, below, values });
    Self { value: Arc::from(caused), vtable: self.vtable }
  }

  /// Returns this failure with `last` after the last failure below it, without
  /// the failures at the top of `last` that are in the chain already.
  fn followed_by(self, last: Self) -> Self {
    let links: Vec<Self> = iter::successors(Some(&self), |link| link.cause()).cloned().collect();
    let is_new = |cause: &&Self| !links.iter().any(|link| Arc::ptr_eq(link.thrown_value(), cause.thrown_value()));
    match iter::successors(Some(&last), |cause| cause.cause()).find(is_new) {
      | Some(new) => links.iter().rev().fold(new.clone(), |below, link| link.clone().raised_around(below)),
      | None => self,
    }
  }

  /// Returns the failure below this one, whatever it is: an error that a hook
  /// returned or the payload of a panic.
  ///
  /// Mirrors `Throwable.getCause`. [`Error::source`] of
  /// [`as_error`](Self::as_error) knows nothing of a cause that was given
  /// [`with_cause`](Self::with_cause); [`as_source`](Self::as_source) leads to it.
  pub fn cause(&self) -> Option<&Self> {
    match self.value.as_ref().downcast_ref::<CausedValue>() {
      | Some(caused) => caused.values.second(),
      | None => self.own_cause(),
    }
  }

  /// Returns the cause that the value has of its own.
  fn own_cause(&self) -> Option<&Self> {
    match self.thrown().downcast_ref::<PanicPayloadHolder>() {
      | Some(holder) => holder.own_cause.as_ref(),
      | None => ErrorCause::own_cause(self.thrown()),
    }
  }

  /// The value of this failure, without its cause.
  fn thrown(&self) -> &(dyn Any + Send + Sync) {
    self.thrown_value().as_ref()
  }

  fn thrown_value(&self) -> &Arc<dyn Any + Send + Sync> {
    let caused = self.value.as_ref().downcast_ref::<CausedValue>();
    caused.and_then(|caused| caused.values.first()).unwrap_or(&self.value)
  }

  /// Returns this failure with the type name and the text `descriptions`
  /// give its panic payload, or `None` when it is not an undescribed panic
  /// payload or `descriptions` know nothing of it.
  ///
  /// Pekko's supervisor logs `getMessage` of the `Throwable` it caught
  /// (`Supervision.scala:103-107`); a panic payload has neither text nor
  /// name until the system describes it.
  pub(crate) fn described_by(&self, descriptions: &FailureDescriptions) -> Option<Self> {
    self.described(|cause| cause.with_any(|payload| descriptions.describe(payload)).ok().flatten())
  }

  /// Returns this failure with the type name and the text that `describe` gives
  /// its undescribed panic payload.
  fn described(&self, describe: impl FnOnce(&ErrorCause) -> Option<(&'static str, String)>) -> Option<Self> {
    let holder = self.thrown().downcast_ref::<PanicPayloadHolder>()?;
    if holder.description.is_some() {
      return None;
    }
    let description = describe(&holder.cause)?;
    let described: Box<dyn Any + Send + Sync> = Box::new(PanicPayloadHolder {
      cause: holder.cause.clone(),
      own_cause: holder.own_cause.clone(),
      payload: holder.payload.clone(),
      description: Some(description),
    });
    let described = Self { value: Arc::from(described), vtable: PanicPayloadHolder::VTABLE };
    Some(match self.cause() {
      | Some(cause) => described.raised_around(cause.clone()),
      | None => described,
    })
  }

  /// Returns whether the stored failure value has the concrete type `T`.
  pub fn is<T: Any>(&self) -> bool {
    self.thrown().is::<T>()
      || self.thrown().downcast_ref::<PanicPayloadHolder>().is_some_and(|holder| holder.cause.is::<T>())
  }

  /// Borrows the stored failure value as `&T` when its concrete type is `T`.
  pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
    self.thrown().downcast_ref::<T>()
  }

  /// Returns whether this is a caught panic whose payload no system has
  /// described yet.
  pub(crate) fn is_undescribed_panic(&self) -> bool {
    self.thrown().downcast_ref::<PanicPayloadHolder>().is_some_and(|holder| holder.description.is_none())
  }

  /// Returns the text of this failure, as `Throwable.getMessage`, or `None`
  /// for a panic payload that no system has described.
  pub(crate) fn text(&self) -> Option<String> {
    (!self.is_undescribed_panic()).then(|| self.to_string())
  }

  /// Returns the text, the type name and the value of this failure, as
  /// `TaskExecutor::report_failure_with_cause` takes them.
  ///
  /// The `Display` of the user may panic, as `getMessage` may throw
  /// (`AbstractDispatcher.scala:58-64`). That panic goes on. This failure drops meanwhile, and the
  /// panic of its `Drop` stays inside, because two panics at once end the process (#4148).
  pub(crate) fn into_parts(self) -> (Option<String>, &'static str, PanicPayload) {
    let error = UserValue::new(self);
    let (message, cause_type) = (error.text(), error.cause_type());
    (message, cause_type, Box::new(error.into_inner()))
  }

  /// Returns the Rust type name of the concrete failure value
  /// (`core::any::type_name::<E>()`), mirroring Pekko's `Throwable.getClass`.
  pub fn cause_type(&self) -> &'static str {
    match self.thrown().downcast_ref::<PanicPayloadHolder>().and_then(|holder| holder.description.as_ref()) {
      | Some((name, _)) => name,
      | None => (self.vtable.cause_type)(),
    }
  }

  /// Borrows the stored failure as a `core::error::Error` trait object when it
  /// was created from an `Error` implementation (via `From<E>` or
  /// [`message`](Self::message)), enabling `source()` chain inspection.
  ///
  /// Returns `None` for non-`Error` values created with [`custom`](Self::custom).
  pub fn as_error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
    (self.vtable.as_error)(self.thrown())
  }

  /// Borrows this failure as the [`source`](Error::source) of an error that was
  /// raised around it, so that a walk along the sources reaches every
  /// [`cause`](Self::cause) below it.
  ///
  /// This is the value itself, as [`as_error`](Self::as_error) returns it, unless
  /// the failure was given a cause: then it is a view of value and cause that
  /// [`from_source`](Self::from_source) opens. Returns `None` for a value that is
  /// no [`Error`] and was given no cause.
  pub fn as_source(&self) -> Option<&(dyn Error + 'static)> {
    match self.value.as_ref().downcast_ref::<CausedValue>() {
      | Some(caused) => Some(caused),
      | None => self.as_error().map(|error| error as &(dyn Error + 'static)),
    }
  }

  /// Returns the failure that `source` is a view of, when
  /// [`as_source`](Self::as_source) made it for a failure with a given cause.
  /// Every other source is the concrete error itself.
  pub fn from_source(source: &(dyn Error + 'static)) -> Option<Self> {
    let caused = source.downcast_ref::<CausedValue>()?;
    let value: Box<dyn Any + Send + Sync> = Box::new(caused.clone());
    Some(Self { value: Arc::from(value), vtable: caused.vtable })
  }

  /// Converts this failure into a boxed `core::error::Error + Send + Sync`
  /// for boundaries that require an `Error` trait object.
  pub fn into_boxed_error(self) -> Box<dyn Error + Send + Sync> {
    Box::new(BoxedActorError(self))
  }

  /// Returns whether `self` and `other` share the exact same underlying error
  /// instance (`Arc::ptr_eq`), mirroring Pekko's `Throwable` reference identity.
  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.value, &other.value)
  }

  /// Moves the underlying shared `Arc` directly into [`ErrorCause::Shared`]
  /// without locking. A failure with a cause keeps it.
  pub(crate) fn into_error_cause(self) -> ErrorCause {
    let below = match self.value.as_ref().downcast_ref::<CausedValue>() {
      | Some(caused) => Some(caused.below.clone()),
      | None => self.own_cause().cloned().map(FailureCause::from_actor_error),
    };
    let thrown = match self.thrown().downcast_ref::<PanicPayloadHolder>() {
      | Some(holder) => holder.cause.clone(),
      | None => ErrorCause::Shared {
        value: QuietDrop::new(Arc::clone(self.thrown_value())),
        no_stack_trace: self.vtable.no_stack_trace,
      },
    };
    thrown.with_below(below)
  }
}

impl<E: Error + Send + Sync + 'static> From<E> for ActorError {
  fn from(error: E) -> Self {
    Self::from_value(error, const { &Self::error_vtable::<E, false>() })
  }
}

impl fmt::Display for ActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.vtable.display)(self.thrown(), formatter)
  }
}

impl fmt::Debug for ActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.vtable.debug)(self.thrown(), formatter)
  }
}
