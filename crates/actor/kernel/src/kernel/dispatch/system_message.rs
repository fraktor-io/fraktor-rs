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
use core::{any, fmt};

use fraktor_actor_domain::dispatch::mailbox::ClosedSystemMessageKind;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ActorInitializationError;

use super::{Failure, RestartCause};

/// A message that drives the life of an actor rather than its behaviour.
///
/// Mirrors `org.apache.pekko.dispatch.sysmsg.SystemMessage`. A mailbox
/// keeps these in a queue of their own, and a run handles all that are
/// waiting before each normal message. A system message left in a
/// mailbox that closes, or sent to a closed one, goes to dead letters under
/// the dead letter rules: a suppressed kind as a `SuppressedDeadLetter`, and
/// every other kind as a `DeadLetter`.
#[derive(Clone, Debug)]
pub enum SystemMessage {
  /// Start the actor (Pekko's `Create`).
  Create {
    /// What the start fails with in place of making the actor, when its cell
    /// could not be made (`dungeon/Dispatch.scala:90-125`).
    failure: Option<ActorInitializationError>,
  },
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
  Failed {
    /// What the parent decides on: the child and the cause.
    failure: Box<Failure>,
    /// The uid of the child that failed. The parent drops the failure of
    /// another incarnation (`dungeon/FaultHandling.scala:313-320`).
    uid: i32,
  },
  /// Stop the actor (Pekko's `Terminate`).
  Terminate,
  /// Ask the parent to take on a child (Pekko's `Supervise`): to point one
  /// that still needs it (`async = true`), and to log the child when lifecycle
  /// debugging is on. A child that needs neither is announced only to a parent
  /// that has stopped, where the message becomes a dead letter.
  Supervise {
    /// The child the parent takes on.
    child: ActorRef,
    /// Whether the parent has to point the child
    /// (`RepointableActorRef.scala:100`, `ActorCell.scala:730-733`).
    is_async: bool,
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
  /// Returns the message that tells a parent of `failure`, for the present
  /// incarnation of its child (`dungeon/FaultHandling.scala:233`).
  pub fn failed(failure: Box<Failure>) -> Self {
    let uid = failure.child().uid();
    Self::Failed { failure, uid }
  }

  /// Classifies this system message for the decisions of the domain.
  pub(crate) const fn closed_kind(&self) -> ClosedSystemMessageKind {
    match self {
      | Self::Create { .. } => ClosedSystemMessageKind::Create,
      | Self::Suspend => ClosedSystemMessageKind::Suspend,
      | Self::Resume { .. } => ClosedSystemMessageKind::Resume,
      | Self::Recreate { .. } => ClosedSystemMessageKind::Recreate,
      | Self::Failed { .. } => ClosedSystemMessageKind::Failed,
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
  /// name instead and the kind survives into the log line. Remoting names a
  /// system message by it too.
  #[doc(hidden)]
  pub fn class_name(&self) -> &'static str {
    match self {
      | Self::Create { .. } => concat!(module_path!(), "::Create"),
      | Self::Suspend => concat!(module_path!(), "::Suspend"),
      | Self::Resume { .. } => concat!(module_path!(), "::Resume"),
      | Self::Recreate { .. } => concat!(module_path!(), "::Recreate"),
      | Self::Failed { .. } => concat!(module_path!(), "::Failed"),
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
      | Self::Create { failure: None } => formatter.write_str("Create(None)"),
      | Self::Create { failure: Some(failure) } => {
        write!(formatter, "Create(Some({}: {failure}))", any::type_name_of_val(failure))
      },
      | Self::Suspend => formatter.write_str("Suspend()"),
      | Self::Resume { cause: None } => formatter.write_str("Resume(null)"),
      | Self::Resume { cause: Some(cause) } => write!(formatter, "Resume({cause})"),
      | Self::Recreate { cause } => write!(formatter, "Recreate({cause})"),
      | Self::Failed { failure, uid } => {
        write!(formatter, "Failed({},", failure.child)?;
        fmt_cause(formatter, failure.cause_name, failure.message.as_deref())?;
        write!(formatter, ",{uid})")
      },
      | Self::Terminate => formatter.write_str("Terminate()"),
      | Self::Supervise { child, is_async } => write!(formatter, "Supervise({child},{is_async})"),
      | Self::Watch { watchee, watcher } => write!(formatter, "Watch({watchee},{watcher})"),
      | Self::Unwatch { watchee, watcher } => write!(formatter, "Unwatch({watchee},{watcher})"),
      | Self::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        write!(formatter, "DeathWatchNotification({actor},{existence_confirmed},{address_terminated})")
      },
    }
  }
}

/// Writes a cause as Java's `Throwable.toString` does: the name alone when
/// the message is `null`, and `name: message` otherwise.
pub(super) fn fmt_cause(formatter: &mut fmt::Formatter<'_>, name: &str, message: Option<&str>) -> fmt::Result {
  match message {
    | Some(message) => write!(formatter, "{name}: {message}"),
    | None => formatter.write_str(name),
  }
}
