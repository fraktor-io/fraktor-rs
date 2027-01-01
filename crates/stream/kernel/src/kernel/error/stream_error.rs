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

//! Unified stream failure value (`StreamError`, #1884).

use alloc::{boxed::Box, format, string::String};
use core::{
  any::{type_name, Any},
  fmt, mem,
};

use fraktor_actor_kernel::kernel::actor::{
  logging::{LogLevel, LogPublisher},
  supervision::{FailureCause, NoStackTrace},
};
use fraktor_actor_port::execution_host;
use fraktor_stream_domain::{async_slots::MapAsyncParallelismError, port::PortProtocolError};

use super::{MessageStreamError, NullElementError};
use crate::kernel::{io::IllegalArgumentError, sync::Arc};
use core::error;

/// Cloneable, island-crossing stream failure wrapping `core::error::Error + Send + Sync + 'static`.
///
/// Mirrors Pekko's shared `Throwable` failure channel: clones share identity
/// ([`same_instance`](Self::same_instance)) across fan-out branches and island boundaries.
#[derive(Clone)]
pub struct StreamError {
  inner: Arc<dyn error::Error + Send + Sync + 'static>,
  type_name: &'static str,
  /// Whether the error was declared a [`NoStackTrace`] when the failure was made.
  no_stack_trace: bool,
}

impl StreamError {
  /// Wraps any `core::error::Error + Send + Sync + 'static` into a `StreamError`.
  ///
  /// A `StreamError` passed in is returned as is, keeping its identity and its downcast target.
  #[must_use]
  pub fn from_error<E: error::Error + Send + Sync + 'static>(error: E) -> Self {
    if let Some(stream_error) = (&error as &dyn Any).downcast_ref::<Self>() {
      return stream_error.clone();
    }
    let boxed: Box<dyn error::Error + Send + Sync + 'static> = Box::new(error);
    Self { inner: Arc::from(boxed), type_name: type_name::<E>(), no_stack_trace: false }
  }

  /// Wraps `error`, which a logger prints without a stack trace.
  ///
  /// Mirrors an exception that mixes in `NoStackTrace` (`Logging.scala:1167`). In everything else
  /// the failure is the one that [`from_error`](Self::from_error) makes of `error`, so a
  /// `StreamError` passed in is returned as is.
  #[must_use]
  pub fn no_stack_trace<E: error::Error + NoStackTrace + Send + Sync + 'static>(error: E) -> Self {
    let is_failure = (&error as &dyn Any).is::<Self>();
    let failure = Self::from_error(error);
    Self { no_stack_trace: failure.no_stack_trace || !is_failure, ..failure }
  }

  /// Wraps a shared `core::error::Error + Send + Sync + 'static` into a `StreamError`.
  ///
  /// A `StreamError` passed in is returned as is, keeping its identity and its downcast target.
  #[must_use]
  pub fn from_shared(error: Arc<dyn error::Error + Send + Sync + 'static>) -> Self {
    if let Some(stream_error) = error.downcast_ref::<Self>() {
      return stream_error.clone();
    }
    // The concrete type is erased here, so the simple name falls back to `Error`.
    Self { inner: error, type_name: type_name::<dyn error::Error>(), no_stack_trace: false }
  }

  /// Creates a message-backed `StreamError`.
  #[must_use]
  pub fn from_message(message: impl Into<String>) -> Self {
    Self::from_error(MessageStreamError::new(message))
  }

  /// The failure of a `null` element (`ReactiveStreamsCompliance.elementMustNotBeNullException`).
  #[must_use]
  pub(crate) fn element_must_not_be_null() -> Self {
    Self::from_error(NullElementError)
  }

  /// Converts a caught panic payload (`ExecutionHost::catch`) into a `StreamError`.
  ///
  /// A `StreamError` that was thrown is returned as is, keeping its identity and its downcast target:
  /// Pekko fails the stage with the exception that it has caught (`Ops.scala:75-78`). Another payload
  /// keeps its text only.
  #[must_use]
  pub fn from_panic_payload(payload: Box<dyn Any + Send>) -> Self {
    let payload = match payload.downcast::<Self>() {
      | Ok(error) => return *error,
      | Err(other) => other,
    };
    if let Some(text) = payload.downcast_ref::<&'static str>() {
      Self::from_message(*text)
    } else if let Some(text) = payload.downcast_ref::<String>() {
      Self::from_message(text.clone())
    } else {
      // The destructor of the payload may panic as well.
      Self::run_cleanup(move || payload);
      Self::from_message("stream stage panicked")
    }
  }

  /// Runs a user function once, converting a caught panic into a `StreamError`
  /// (`ExecutionHost::catch`, design §2.3).
  ///
  /// On hosts that cannot unwind (`no_std`), a panic is not caught and aborts as usual.
  ///
  /// # Errors
  /// Returns the panic as a stream error if the host catches it, or an error if the host skips the function.
  pub fn catching<R>(body: impl FnOnce() -> R) -> Result<R, Self> {
    let mut body = Some(body);
    let mut result = None;
    let caught = execution_host().catch(&mut || {
      if let Some(f) = body.take() {
        result = Some(f());
      }
    });
    match (caught, result) {
      | (Ok(()), Some(value)) => Ok(value),
      | (Err(payload), _) => Err(Self::from_panic_payload(payload)),
      | (Ok(()), None) => Err(Self::from_message("user function did not run")),
    }
  }

  /// Discards secondary failures while closing a stream. Keep both the result and any
  /// panic payload inside the host's catch so a failing destructor cannot skip later hooks.
  pub(crate) fn run_cleanup<R>(body: impl FnOnce() -> R) {
    let mut body = Some(body);
    let caught = execution_host().catch(&mut || {
      if let Some(run) = body.take() {
        drop(run());
      }
    });
    if let Err(payload) = caught {
      let mut payload = Some(payload);
      if let Err(drop_failure) = execution_host().catch(&mut || drop(payload.take())) {
        mem::forget(drop_failure);
      }
    }
  }

  /// Runs `release` once and keeps its panic in `outcome`, unless an earlier step of the same release failed.
  ///
  /// A destructor of the user may panic. When each value is dropped in a call of its own, such a panic does not
  /// keep the other values, and no second one aborts the process while the first unwinds.
  pub(crate) fn release(outcome: &mut Result<(), Self>, release: impl FnOnce()) {
    Self::keep_first(outcome, Self::catching(release));
  }

  /// Drops each of `values` in a [`release`](Self::release) of its own.
  pub(crate) fn release_each<T>(outcome: &mut Result<(), Self>, values: impl IntoIterator<Item = T>) {
    for value in values {
      Self::release(outcome, || drop(value));
    }
  }

  /// Stores the failure of `next` in `outcome`, or discards it if `outcome` is a failure already.
  pub(crate) fn keep_first(outcome: &mut Result<(), Self>, next: Result<(), Self>) {
    match next {
      | Err(later) if outcome.is_err() => Self::run_cleanup(move || later),
      | Err(first) => *outcome = Err(first),
      | Ok(()) => {},
    }
  }

  /// Goes on with the panic that a release inside a handler kept in `outcome`, once everything is released.
  pub(crate) fn raise(outcome: Result<(), Self>) {
    if let Err(panic) = outcome {
      execution_host().resume(Box::new(panic));
    }
  }

  /// Converts a port protocol violation raised by a stage operation into a `StreamError`.
  #[must_use]
  pub fn from_protocol(error: PortProtocolError) -> Self {
    Self::from_message(format!("port protocol violation: {error:?}"))
  }

  /// Converts an actor [`FailureCause`] into a `StreamError`.
  #[must_use]
  pub fn from_failure_cause(cause: &FailureCause) -> Self {
    if let Some(msg) = cause.message() {
      Self::from_message(msg)
    } else {
      Self::from_message("actor failure")
    }
  }

  /// Returns whether a logger leaves out the stack trace of this failure, because
  /// [`no_stack_trace`](Self::no_stack_trace) made it.
  #[must_use]
  pub const fn is_no_stack_trace(&self) -> bool {
    self.no_stack_trace
  }

  /// Logs at `level`, with this failure as the cause of an error or a warning.
  pub(crate) fn log_to(&self, log: &LogPublisher, level: LogLevel, template: &str, args: &[&str]) {
    match (level, self.no_stack_trace) {
      | (LogLevel::Error, true) => log.error_no_stack_trace(Arc::new(self.clone()), template, args),
      | (LogLevel::Error, false) => log.error(Arc::new(self.clone()), template, args),
      | (LogLevel::Warning, true) => log.warning_no_stack_trace(self.clone(), template, args),
      | (LogLevel::Warning, false) => log.warning_with_cause(self.clone(), template, args),
      | (level, _) => log.log(level, template, args),
    }
  }

  /// Returns `true` if `self` and `other` share the exact same underlying error instance.
  #[must_use]
  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.inner, &other.inner)
  }

  /// Downcasts the underlying error to concrete type `E`.
  #[must_use]
  pub fn downcast_ref<E: error::Error + 'static>(&self) -> Option<&E> {
    self.inner.downcast_ref::<E>()
  }

  /// Returns the unqualified type name of the wrapped error (`Logging.simpleName`).
  ///
  /// An error wrapped from an already type-erased `Arc<dyn Error>` reports `Error`, because its
  /// concrete type is no longer known.
  #[must_use]
  pub fn simple_type_name(&self) -> &'static str {
    let base = self.type_name.split('<').next().unwrap_or(self.type_name);
    base.rsplit("::").next().unwrap_or(base)
  }
}

impl From<MapAsyncParallelismError> for StreamError {
  /// The failed `require(parallelism >= 1, "parallelism must be at least 1")` (`Ops.scala:1357`).
  fn from(error: MapAsyncParallelismError) -> Self {
    match error {
      | MapAsyncParallelismError::MustBeAtLeastOne => {
        Self::from_error(IllegalArgumentError::requirement_failed("parallelism must be at least 1"))
      },
    }
  }
}

impl fmt::Debug for StreamError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("StreamError").field(&self.inner).finish()
  }
}

impl fmt::Display for StreamError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&*self.inner, f)
  }
}

/// A failure passes the mark of its error on to a logger. Only one that
/// [`StreamError::no_stack_trace`] made has it: ask [`StreamError::is_no_stack_trace`] first.
impl NoStackTrace for StreamError {}

impl error::Error for StreamError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    self.inner.source()
  }
}
