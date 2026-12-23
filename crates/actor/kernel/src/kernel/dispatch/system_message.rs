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

//! The messages between actors that the kernel itself sends.

use alloc::boxed::Box;
use alloc::string::String;
use core::fmt;

use fraktor_actor_kernel_domain::dispatch::mailbox::ClosedSystemMessageKind;

use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::{
  actor::actor_path::ActorPath, actor::actor_ref::ActorRef, actor::supervision::ErrorCause,
  actor::supervision::FailureKind, sync::Arc,
};

/// A failure of one actor, which the `Failed` system message carries to
/// its parent.
///
/// Mirrors `org.apache.pekko.dispatch.sysmsg.Failed`: it keeps what the
/// parent's decision reads of the child. The number of restarts the child
/// has already used and the strategy it was started under live in the
/// parent's table, and the sender of the failed message lives in the
/// child's cell, so neither rides here.
use alloc::vec::Vec;
use core::fmt::Debug;
use core::fmt::Formatter;
use core::fmt::Result;
#[derive(Clone, Debug)]
pub(crate) struct Failure {
  /// The child that failed.
  pub(crate) child: ActorRef,
  /// The actor where the failure began if supervision has changed the child.
  pub(crate) original_actor: Option<ActorPath>,
  /// The kind of the failure.
  pub(crate) kind: FailureKind,
  /// The name of the cause the failure is reported under.
  pub(crate) cause_name: &'static str,
  /// The message of the failure, or `None` when the failure carries no
  /// text (Pekko's `getMessage` is `null`).
  pub(crate) message: Option<String>,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it: where Pekko keeps the class of the
  /// original cause.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, when the work raised one: where Pekko
  /// keeps the `Throwable` itself.
  pub(crate) cause_payload: Option<ErrorCause>,
  /// The original actor's path when the cause is an initialization exception.
  pub(crate) initialization_path: Option<Arc<CauseOrigin>>,
  /// The actor path and cause of a failed restart ([`FailureKind::PostRestart`]).
  /// The path belongs to the actor whose restart failed, even when escalation
  /// changes the child that the next supervisor decides for.
  pub(crate) restart_cause: Option<Box<(ActorPath, RestartCause)>>,
  /// Whether this failure answers for one of the child's own children
  /// (its supervisor decider panicked on a child's `Failed`).
  pub(crate) escalation: bool,
}

/// What a restart was for, which the `Recreate` system message carries to
/// the child it restarts.
///
/// Mirrors the cause `org.apache.pekko.dispatch.sysmsg.Recreate` carries.
#[derive(Clone, Debug)]
pub(crate) struct RestartCause {
  /// The name of the cause the failure was reported under.
  pub(crate) cause_name: &'static str,
  /// The message of the failure.
  pub(crate) message: CauseMessage,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, carried across the restart the way
  /// Pekko's `Recreate` carries the `Throwable` it answered.
  pub(crate) cause_payload: Option<ErrorCause>,
  /// The actor the cause's wrapper names: the original actor of an
  /// initialization exception, or the actor whose restart failed for a
  /// failed restart ([`FailureKind::PostRestart`]).
  pub(crate) actor_path: Option<Arc<CauseOrigin>>,
}

impl Failure {
  /// Returns the original actor of an initialization failure.
  pub(crate) fn initialization_origin(&self) -> Option<&ActorPath> {
    self.initialization_path.as_deref().map(CauseOrigin::path)
  }

  /// Returns the wrapper of an initialization failure.
  pub(crate) fn initialization_wrapper(&self) -> InitializationWrapper {
    self.initialization_path.as_deref().map_or(InitializationWrapper::Creation, CauseOrigin::wrapper)
  }
}

impl RestartCause {
  /// Returns the cause of a restart that answers `failure`.
  ///
  /// A failure of a restart itself keeps the cause that restart
  /// answered at the head of the chain its message carries, with that
  /// cause's own chain after it, so the sequence of failures that led
  /// to this restart stays traceable from the latest cause.
  /// Returns the actor the cause's wrapper names, if it names one.
  pub(crate) fn origin_path(&self) -> Option<&ActorPath> {
    self.actor_path.as_deref().map(CauseOrigin::path)
  }

  /// Returns the wrapper of an initialization cause.
  pub(crate) fn initialization_wrapper(&self) -> InitializationWrapper {
    self.actor_path.as_deref().map_or(InitializationWrapper::Creation, CauseOrigin::wrapper)
  }

  pub(crate) fn of(failure: &Failure) -> Self {
    let mut caused_by = Vec::new();
    if let Some((_, original)) = failure.restart_cause.as_deref() {
      caused_by.push(Self {
        cause_name: original.cause_name,
        message: CauseMessage::new(original.message.text().map(String::from)),
        cause_type: original.cause_type,
        cause_payload: original.cause_payload.clone(),
        actor_path: original.actor_path.clone(),
      });
      caused_by.extend(original.message.caused_by.iter().cloned());
    }
    Self {
      cause_name: failure.cause_name,
      message: CauseMessage { text: failure.message.clone(), caused_by },
      cause_type: failure.cause_type,
      cause_payload: failure.cause_payload.clone(),
      actor_path: match failure.restart_cause.as_deref() {
        | Some((path, _)) => Some(Arc::new(CauseOrigin::new(path.clone(), InitializationWrapper::Creation))),
        | None => failure.initialization_path.clone(),
      },
    }
  }
}

/// The message of a [`RestartCause`], with the chain of causes the
/// failure it reports wraps.
///
/// Mirrors the cause chain of the `Throwable` a Pekko `Recreate`
/// carries: the text is the failure's own message, and the chain holds
/// the causes that failure itself answered, nearest first, each with
/// its own name, type and message, so a failure of a restart keeps the
/// failures before it traceable in order. A cause that answers no
/// earlier failure carries an empty chain, and its `Debug` text is the
/// message alone, as a plain message prints.
#[derive(Clone)]
pub(crate) struct CauseMessage {
  /// The failure's own message, or `None` when it has none.
  text: Option<String>,
  /// The causes the reported failure wraps, nearest first.
  caused_by: Vec<RestartCause>,
}

impl CauseMessage {
  /// Returns a message with no chain.
  pub(crate) fn new(text: Option<String>) -> Self {
    Self { text, caused_by: Vec::new() }
  }

  /// Returns the failure's own message, or `None` when it has none.
  pub(crate) fn text(&self) -> Option<&str> {
    self.text.as_deref()
  }

  /// Returns the causes the reported failure wraps, nearest first.
  pub(crate) fn caused_by(&self) -> &[RestartCause] {
    &self.caused_by
  }
}

impl From<&str> for CauseMessage {
  fn from(text: &str) -> Self {
    Self::new(Some(text.into()))
  }
}

impl From<String> for CauseMessage {
  fn from(text: String) -> Self {
    Self::new(Some(text))
  }
}

impl PartialEq<&str> for CauseMessage {
  fn eq(&self, other: &&str) -> bool {
    self.text.as_deref() == Some(*other)
  }
}

impl Debug for CauseMessage {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    match &self.text {
      | Some(text) => write!(f, "{text:?}")?,
      | None => f.write_str("null")?,
    }
    if !self.caused_by.is_empty() {
      write!(f, " (caused by {:?})", self.caused_by)?;
    }
    Ok(())
  }
}

/// The marker whose type name stands for Pekko's
/// `ActorInitializationException` as the original cause of a restart.
///
/// Pekko's `create` wraps a failure of the start in an
/// `ActorInitializationException`, so that class is the original cause a
/// `PreRestartException` names for a restart that answers a failed start.
/// The port keeps no value of this type; only its name travels, as the
/// `cause_type` of the failure of a start.
pub(crate) struct ActorInitializationException;

/// A message that drives the life of an actor rather than its behaviour.
///
/// Mirrors `org.apache.pekko.dispatch.sysmsg.SystemMessage`. A mailbox
/// keeps these in a queue of their own, and a run handles all that are
/// waiting before each normal message. A system message left in a
/// mailbox that closes, or sent to a closed one, goes to dead letters under
/// the dead letter rules: a suppressed kind as a `SuppressedDeadLetter`, and
/// every other kind as a `DeadLetter`.
#[derive(Clone, Debug)]
pub(crate) enum SystemMessage {
  /// Start the actor (Pekko's `Create`).
  Create,
  /// Suspend the actor, and pass the suspend on to its children (Pekko's
  /// `Suspend`).
  Suspend,
  /// Undo one suspend of the mailbox (Pekko's `Resume`).
  Resume {
    /// The cause of the failure this resume answers, when it answers
    /// one: the child that failure names as its perpetrator is resumed
    /// with the same cause, and a fatally failed child restarts for
    /// it. A resume that answers no failure carries none.
    cause: Option<RestartCause>,
  },
  /// Restart the actor for the cause the message carries (Pekko's
  /// `Recreate`).
  Recreate {
    /// What the restart was for.
    cause: RestartCause,
  },
  /// A child has failed (Pekko's `Failed`).
  ///
  /// The failure is boxed because the message is a value a mailbox returns
  /// when it is closed, and the failure itself is much larger than the other
  /// kinds (a child, a message, and the cause it carries).
  Failed(Box<Failure>),
  /// Stop the actor (Pekko's `Terminate`).
  Terminate,
  /// Ask the parent to take on a child (Pekko's `Supervise`): to point one
  /// that still needs it (`async = true`), and to log the child when lifecycle
  /// debugging is on. A child that needs neither is announced only to a parent
  /// that has stopped, where the message becomes a dead letter.
  Supervise {
    /// The child the parent takes on.
    child: ActorRef,
  },
  /// Register `watcher` as a watcher of `watchee` (Pekko's `Watch`).
  Watch {
    /// The actor to watch.
    watchee: ActorRef,
    /// The actor that watches it.
    watcher: ActorRef,
  },
  /// Remove `watcher` from the watchers of `watchee` (Pekko's `Unwatch`).
  Unwatch {
    /// The watched actor.
    watchee: ActorRef,
    /// The actor that stops watching it.
    watcher: ActorRef,
  },
  /// Tell a watcher that the actor it watched has stopped (Pekko's
  /// `DeathWatchNotification`). The same message frees a parent's name for
  /// the child that stopped, so a parent that also watches the child sees the
  /// `Terminated` after the name is free.
  DeathWatchNotification {
    /// The actor that stopped.
    actor: ActorRef,
    /// Whether the actor was known to be running when the watch was made.
    existence_confirmed: bool,
    /// Whether the whole address the actor lived at is gone.
    address_terminated: bool,
  },
}

impl SystemMessage {
  /// Classifies this system message for closed-mailbox routing decisions.
  pub(crate) const fn closed_kind(&self) -> ClosedSystemMessageKind {
    match self {
      | Self::Create => ClosedSystemMessageKind::Create,
      | Self::Suspend => ClosedSystemMessageKind::Suspend,
      | Self::Resume { .. } => ClosedSystemMessageKind::Resume,
      | Self::Recreate { .. } => ClosedSystemMessageKind::Recreate,
      | Self::Failed(_) => ClosedSystemMessageKind::Failed,
      | Self::Terminate => ClosedSystemMessageKind::Terminate,
      | Self::Supervise { .. } => ClosedSystemMessageKind::Supervise,
      | Self::Watch { .. } => ClosedSystemMessageKind::Watch,
      | Self::Unwatch { .. } => ClosedSystemMessageKind::Unwatch,
      | Self::DeathWatchNotification { .. } => ClosedSystemMessageKind::DeathWatchNotification,
    }
  }

  /// Returns the name of this message's kind, in the port's own namespace:
  /// the path of this module, as `core::any::type_name` gives it for the
  /// enum, and the kind's name. The path follows the crate that defines the
  /// enum, as a type name does.
  ///
  /// Mirrors the `getClass.getName` a dead letter listener reads for a
  /// system message in Pekko: the port wraps the enum in a `Message`, whose
  /// type name is the enum's for every kind, so the listener reads this
  /// name instead and the kind survives into the log line.
  pub(crate) fn class_name(&self) -> &'static str {
    match self {
      | Self::Create => concat!(module_path!(), "::Create"),
      | Self::Suspend => concat!(module_path!(), "::Suspend"),
      | Self::Resume { .. } => concat!(module_path!(), "::Resume"),
      | Self::Recreate { .. } => concat!(module_path!(), "::Recreate"),
      | Self::Failed(_) => concat!(module_path!(), "::Failed"),
      | Self::Terminate => concat!(module_path!(), "::Terminate"),
      | Self::Supervise { .. } => concat!(module_path!(), "::Supervise"),
      | Self::Watch { .. } => concat!(module_path!(), "::Watch"),
      | Self::Unwatch { .. } => concat!(module_path!(), "::Unwatch"),
      | Self::DeathWatchNotification { .. } => {
        concat!(module_path!(), "::DeathWatchNotification")
      },
    }
  }
}

impl fmt::Display for SystemMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Create => formatter.write_str("Create(None)"),
      | Self::Suspend => formatter.write_str("Suspend()"),
      | Self::Resume { cause: None } => formatter.write_str("Resume(null)"),
      | Self::Resume { cause: Some(cause) } => write!(formatter, "Resume({cause})"),
      | Self::Recreate { cause } => write!(formatter, "Recreate({cause})"),
      | Self::Failed(failure) => {
        write!(formatter, "Failed({},", failure.child)?;
        fmt_cause(formatter, failure.cause_name, failure.message.as_deref())?;
        write!(formatter, ",{})", failure.child.uid())
      },
      | Self::Terminate => formatter.write_str("Terminate()"),
      | Self::Supervise { child } => write!(formatter, "Supervise({child},true)"),
      | Self::Watch { watchee, watcher } => write!(formatter, "Watch({watchee},{watcher})"),
      | Self::Unwatch { watchee, watcher } => write!(formatter, "Unwatch({watchee},{watcher})"),
      | Self::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        write!(formatter, "DeathWatchNotification({actor},{existence_confirmed},{address_terminated})")
      },
    }
  }
}

impl fmt::Display for RestartCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt_cause(formatter, self.cause_name, self.message.text())
  }
}

/// Writes a cause as Java's `Throwable.toString` does: the name alone when
/// the message is `null`, and `name: message` otherwise.
fn fmt_cause(formatter: &mut fmt::Formatter<'_>, name: &str, message: Option<&str>) -> fmt::Result {
  match message {
    | Some(message) => write!(formatter, "{name}: {message}"),
    | None => formatter.write_str(name),
  }
}
