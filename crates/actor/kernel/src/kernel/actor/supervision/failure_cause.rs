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

//! The value a failure raised, as a supervisor sees it.

use alloc::{format, string::String, vec::Vec};
use core::any::{self, Any, TypeId};
use core::fmt;
use core::iter::{self, Successors};

use fraktor_actor_domain::event::{CauseClass, CausePayload, StackTraceDecision};
use fraktor_actor_domain::supervision::SupervisionFailureKind;

use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::error::ActorKilledError,
  actor::supervision::{ActorError, CauseReadBusy, DeathPactError, ErrorCause, FailureKind},
  drop_one_by_one::{DropOneByOne, FailureChain},
  execution_host::catch_unwind,
  routing::AskTimeoutError,
  sync::Arc,
};

use alloc::vec;

#[cfg(test)]
#[path = "failure_cause_test.rs"]
mod tests;

/// The value a failure raised, as a parent's decider receives it.
///
/// Mirrors the `Throwable` Pekko hands to a `Decider`
/// (`type Decider = PartialFunction[Throwable, Directive]`). Rust has no
/// exception hierarchy, so the wrappers Pekko throws around an actor's own
/// value are read through [`kind`](Self::kind) and the accessors instead of
/// as types of their own:
///
/// - `ActorInitializationException(actor, message, cause)` is a cause of kind
///   [`FailureKind::Initialization`] with [`actor_path`](Self::actor_path),
///   [`message`](Self::message), and [`cause`](Self::cause), whose value is the
///   [`ActorInitializationError`](crate::kernel::actor::error::ActorInitializationError).
/// - `PostRestartException(actor, cause, originalCause)` is a cause of kind
///   [`FailureKind::PostRestart`] with [`actor_path`](Self::actor_path),
///   [`cause`](Self::cause), and [`original_cause`](Self::original_cause).
/// - `ActorKilledException` and `DeathPactException` are causes of kind
///   [`FailureKind::Killed`] and [`FailureKind::DeathPact`] whose value is the
///   port's [`ActorKilledError`](crate::kernel::actor::error::ActorKilledError)
///   and [`DeathPactError`](super::DeathPactError).
///
/// A clone shares the value, as Pekko passes one `Throwable` along an
/// escalation.
///
/// The causes a chain of failed restarts wraps are kept side by side, one
/// link each, so a chain of any length is built and dropped without
/// recursion. Each link may hold a value of the user.
#[derive(Clone)]
pub struct FailureCause {
  chain: Arc<DropOneByOne<Vec<CauseLink>>>,
  at: usize,
}

/// One cause of a chain: a cause before the last is a failed restart that
/// wraps the next one as its original cause.
///
/// It has a value of its own or a `cause`, and never both.
#[derive(Clone)]
pub(crate) struct CauseLink {
  kind: FailureKind,
  message: Option<String>,
  cause_type: Option<&'static str>,
  value: Option<ErrorCause>,
  actor_path: Option<ActorPath>,
  cause: Option<FailureCause>,
}

impl CauseLink {
  /// Returns the link for a value the actor raised itself.
  pub(crate) fn thrown(kind: FailureKind, message: Option<String>, value: Option<ErrorCause>) -> Self {
    Self { kind, message, cause_type: None, value, actor_path: None, cause: None }
  }

  /// Returns the link for a value the actor raised with a known concrete type name.
  pub(crate) fn thrown_with_type(
    kind: FailureKind,
    message: Option<String>,
    cause_type: Option<&'static str>,
    value: Option<ErrorCause>,
  ) -> Self {
    Self { kind, message, cause_type, value, actor_path: None, cause: None }
  }

  /// Returns the link for an `ActorInitializationException`, which is `value`, with
  /// the actor that it was made with, if any. Its cause is the one of `value`
  /// (`Actor.scala:198-199`).
  pub(crate) fn initialization(message: String, actor_path: Option<ActorPath>, value: Option<ErrorCause>) -> Self {
    let kind = FailureKind::Initialization;
    Self { kind, message: Some(message), cause_type: None, value, actor_path, cause: None }
  }

  /// Returns the link for the wrapper Pekko raises around `cause` for the
  /// actor at `actor_path`.
  pub(crate) fn wrapping(kind: FailureKind, message: String, actor_path: ActorPath, cause: FailureCause) -> Self {
    Self {
      kind,
      message: Some(message),
      cause_type: None,
      value: None,
      actor_path: Some(actor_path),
      cause: Some(cause),
    }
  }

  /// Returns this link with nothing below it: neither the cause that it wraps nor the one that its
  /// value was raised around.
  fn alone(&self) -> Self {
    Self {
      kind: self.kind,
      message: self.message.clone(),
      cause_type: self.cause_type,
      value: self.value.as_ref().map(ErrorCause::thrown),
      actor_path: self.actor_path.clone(),
      cause: None,
    }
  }
}

impl FailureCause {
  /// Builds a [`FailureCause`] directly from an [`ActorError`] without
  /// allocating or locking its shared cause value.
  ///
  /// It asks the value for its `Display` text once. A value that panics there has no
  /// [`message`](Self::message), and keeps its type and itself, as an event of Pekko keeps the
  /// `Throwable` (`Logging.scala:816-823`).
  pub fn from_actor_error(error: ActorError) -> Self {
    let message = catch_unwind(|| error.text()).unwrap_or_else(|panic| {
      drop(DropOneByOne(Some(panic)));
      None
    });
    let cause_type = Some(error.cause_type());
    let value = Some(ErrorCause::from_actor_error(error));
    Self::from_chain(vec![CauseLink::thrown_with_type(FailureKind::MessageHandling, message, cause_type, value)])
  }
  /// Returns the cause for a value the actor raised itself.
  pub(crate) fn thrown(kind: FailureKind, message: Option<String>, value: Option<ErrorCause>) -> Self {
    Self::from_chain(vec![CauseLink::thrown(kind, message, value)])
  }

  /// Returns the first cause of `chain`, each of whose links before the last
  /// wraps the next one as its original cause.
  pub(crate) fn from_chain(chain: Vec<CauseLink>) -> Self {
    assert!(!chain.is_empty(), "a cause chain has at least one link");
    Self { chain: Arc::new(DropOneByOne(chain)), at: 0 }
  }

  /// Returns every failure that this one keeps alive, each of them with nothing below it, in the
  /// order of [`links`](Self::links).
  fn taken_apart(self) -> Vec<Self> {
    self.links().into_iter().map(|link| Self::from_chain(vec![link.alone()])).collect()
  }

  /// Returns the value of every failure that this one keeps alive, in the order of
  /// [`links`](Self::links).
  pub(crate) fn values(&self) -> impl Iterator<Item = &ErrorCause> {
    self.links().into_iter().filter_map(|link| link.value.as_ref())
  }

  /// Returns the link of every failure that this one keeps alive.
  ///
  /// These are the ones of the whole chain, which the failures share, also the ones before this
  /// one, and what each of them wraps or was raised around. A failure comes before the ones below
  /// it, because a value may hold its own cause as well.
  fn links(&self) -> Vec<&CauseLink> {
    let mut links = Vec::new();
    let mut left: Vec<&CauseLink> = self.chain.iter().rev().collect();
    while let Some(link) = left.pop() {
      for below in [link.value.as_ref().and_then(ErrorCause::below), link.cause.as_ref()].into_iter().flatten() {
        left.extend(below.chain.iter().rev());
      }
      links.push(link);
    }
    links
  }

  fn link(&self) -> &CauseLink {
    &self.chain[self.at]
  }

  /// Returns the class of the failure, as `defaultDecider` tells them apart.
  pub fn kind(&self) -> FailureKind {
    self.link().kind
  }

  /// Returns `Throwable.getMessage`: the text of the actor's panic, or the
  /// wrapper's own text, or `None` when the panic carried no text (where
  /// `getMessage` is `null`).
  pub fn message(&self) -> Option<&str> {
    self.link().message.as_deref()
  }

  /// Returns whether the value the actor raised has the concrete type `T`,
  /// as `case _: T` matches a `Throwable` of that class.
  ///
  /// The wrapper of a failed restart has no value of its own; read its
  /// [`cause`](Self::cause).
  pub fn is<T: Any>(&self) -> bool {
    self.link().value.as_ref().is_some_and(ErrorCause::is::<T>)
  }

  /// Borrows the value the actor raised as `&T` and calls `f` with it.
  ///
  /// Returns `Ok(None)` when there is no value or it has another type,
  /// [`CauseReadBusy`] when another reader holds a value of type `T`, and
  /// `Ok(Some(_))` with what `f` returned otherwise. The contract is the one
  /// of the `Error` event's `with_cause_ref`, which shares this value.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] while another reader holds the value.
  pub fn with_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    match &self.link().value {
      | Some(value) => value.with_ref::<T, R>(f),
      | None => Ok(None),
    }
  }

  /// Returns `Throwable.getCause`: the cause that a wrapper was raised around,
  /// or the [`ActorError::cause`] of the value that the actor raised.
  pub fn cause(&self) -> Option<&FailureCause> {
    let link = self.link();
    link.cause.as_ref().or_else(|| link.value.as_ref().and_then(ErrorCause::below))
  }

  /// Returns `PostRestartException.originalCause`: the cause of the restart
  /// that failed. It shares the chain this cause belongs to.
  pub fn original_cause(&self) -> Option<FailureCause> {
    let next = self.at + 1;
    (next < self.chain.len()).then(|| Self { chain: Arc::clone(&self.chain), at: next })
  }

  /// Returns the concrete type name (`core::any::type_name`) recorded on this
  /// cause link, when known.
  pub fn cause_type(&self) -> Option<&'static str> {
    self.link().cause_type
  }

  /// Returns the class of this cause: the type name recorded on it, or else the
  /// class that [`CauseClass::of_failure`] tells from its [`kind`](Self::kind)
  /// and its value.
  ///
  /// The message is no class, so a value whose type is not known answers `None`.
  pub(crate) fn class_name(&self) -> Option<&'static str> {
    self.cause_type().or_else(|| CauseClass::of_failure(self.kind().to_domain(), self.payload()).map(CauseClass::name))
  }

  /// Returns the name a log event gives this cause: the type name recorded on it,
  /// or else its message, or else `Throwable`.
  ///
  /// A `Throwable` of Pekko always has a class. The last name stands for a value
  /// whose thrower told neither its type nor a message, so that an event with a
  /// cause always names one.
  pub fn logged_name(&self) -> &str {
    self.cause_type().or_else(|| self.message()).unwrap_or("Throwable")
  }

  /// Returns the text a log event gives this cause, as `Throwable.toString`
  /// writes it: `<class>: <message>`, or the class alone where the message is
  /// `null`.
  ///
  /// A wrapper of the kernel, such as `ActorInitializationException`, records no
  /// type name, so its [`kind`](Self::kind) gives the class. A value whose type is
  /// not known is written as its [`logged_name`](Self::logged_name).
  pub fn logged_text(&self) -> String {
    match (self.class_name(), self.message()) {
      | (Some(class), Some(message)) => format!("{class}: {message}"),
      | (Some(class), None) => String::from(class),
      | (None, _) => String::from(self.logged_name()),
    }
  }

  /// Returns whether a log event leaves out the stack trace of this cause, as
  /// `Logging.stackTraceFor` does for a `NoStackTrace` (Logging.scala:1165-1174).
  ///
  /// These are the `NoStackTrace` exceptions of Pekko that the kernel raises or
  /// gives to an actor, and the errors that were made with [`ActorError::no_stack_trace`] or
  /// [`ActorError::custom_no_stack_trace`]. A wrapper such as
  /// `ActorInitializationException` has a stack trace whatever it was raised
  /// around.
  pub fn leaves_out_stack_trace(&self) -> bool {
    StackTraceDecision::leaves_out(self.kind().to_domain(), self.payload())
  }

  /// Returns whether a log event leaves out the stack trace of `cause`, a value
  /// that an application logs.
  pub(crate) fn value_leaves_out_stack_trace<C: 'static>(cause: &C) -> bool {
    let value: &dyn Any = cause;
    match value.downcast_ref::<ActorError>() {
      | Some(error) => Self::from_actor_error(error.clone()).leaves_out_stack_trace(),
      | None => {
        ErrorCause::is_passed_on_no_stack_trace(value) || Self::name_leaves_out_stack_trace(any::type_name::<C>())
      },
    }
  }

  /// Returns whether a log event leaves out the stack trace of a cause of the
  /// class `name`, the simple name of an exception of Pekko or the full name of a
  /// Rust type.
  pub(crate) fn name_leaves_out_stack_trace(name: &str) -> bool {
    StackTraceDecision::is_no_stack_trace(name.as_bytes())
      || StackTraceDecision::leaves_out(SupervisionFailureKind::MessageHandling, Self::payload_of_type(name))
  }

  /// Returns what the kernel knows of the class of the value, or of the recorded
  /// type where the value itself was not kept.
  fn payload(&self) -> CausePayload {
    match self.value().map_or(CausePayload::Other, ErrorCause::payload) {
      | CausePayload::Other => self.cause_type().map_or(CausePayload::Other, Self::payload_of_type),
      | payload => payload,
    }
  }

  /// Returns which of the kernel's own exceptions the Rust type `type_name` is.
  ///
  /// The whole path is compared, so a type of an application that only shares
  /// the last segment is another one. A borrowed value is the value behind its
  /// references, so the leading `&` and `&mut` of the name are left out.
  pub(crate) fn payload_of_type(type_name: &str) -> CausePayload {
    let mut type_name = type_name;
    while let Some(referent) = type_name.strip_prefix('&') {
      type_name = referent.strip_prefix("mut ").unwrap_or(referent);
    }
    if type_name == any::type_name::<ActorKilledError>() {
      CausePayload::ActorKilled
    } else if type_name == any::type_name::<DeathPactError>() {
      CausePayload::DeathPact
    } else if type_name == any::type_name::<AskTimeoutError>() {
      CausePayload::AskTimeout
    } else {
      CausePayload::Other
    }
  }

  /// Returns the runtime [`TypeId`] of the underlying concrete cause value,
  /// without locking.
  pub fn type_id(&self) -> Option<TypeId> {
    self.link().value.as_ref().map(ErrorCause::type_id)
  }

  /// Returns the underlying [`ErrorCause`] carried by this link, if any.
  pub(crate) fn value(&self) -> Option<&ErrorCause> {
    self.link().value.as_ref()
  }

  /// Returns the actor a wrapper names (`ActorInitializationException.getActor`),
  /// as its path.
  pub fn actor_path(&self) -> Option<&ActorPath> {
    self.link().actor_path.as_ref()
  }
}

impl From<ActorError> for FailureCause {
  fn from(error: ActorError) -> Self {
    Self::from_actor_error(error)
  }
}

impl IntoIterator for FailureChain<ActorError> {
  type IntoIter = Successors<ActorError, fn(&ActorError) -> Option<ActorError>>;
  type Item = ActorError;

  fn into_iter(self) -> Self::IntoIter {
    iter::successors(self.into_outermost(), |failure| failure.cause().cloned())
  }
}

impl IntoIterator for FailureChain<FailureCause> {
  type IntoIter = vec::IntoIter<FailureCause>;
  type Item = FailureCause;

  /// Hands out each failure with nothing below it: neither a [`cause`](FailureCause::cause) nor an
  /// [`original_cause`](FailureCause::original_cause).
  fn into_iter(self) -> Self::IntoIter {
    self.into_outermost().map_or_else(Vec::new, FailureCause::taken_apart).into_iter()
  }
}

impl PartialEq for FailureCause {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.chain, &other.chain) && self.at == other.at
  }
}

impl Eq for FailureCause {}

impl fmt::Debug for FailureCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let link = self.link();
    formatter
      .debug_struct("FailureCause")
      .field("kind", &link.kind)
      .field("message", &link.message)
      .field("actor_path", &link.actor_path)
      .field("cause", &link.cause)
      .field("original_causes", &(self.chain.len() - self.at - 1))
      .finish_non_exhaustive()
  }
}
