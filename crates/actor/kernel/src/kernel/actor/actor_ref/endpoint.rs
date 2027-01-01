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

//! Where a handle sends its messages.

use crate::kernel::actor::actor_ref::{ActorRef, RemoteRefEndpoint, WeakActorRef};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
use crate::kernel::dispatch::{mailbox::Mailbox, pool::SecondRefusal, SystemMessage};
use crate::kernel::executor::function_ref::FunctionRefState;
use crate::kernel::executor::ActorCell;
use crate::kernel::executor::BoundaryGate;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::executor::SharedTables;
use crate::kernel::routing::routed_endpoint::RoutedEndpoint;
use crate::kernel::sync::{Arc, Weak};

/// System-message handler attached to a handle with a function of its own
/// (function reference or temporary ask replier).
pub(crate) type SystemRoute = Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>;

/// The function of a handle paired with a system-message route (function
/// references and temporary ask repliers). The guardians have a cell and a
/// mailbox, as in Pekko (`ActorRefProvider.scala:541-606`).
pub(crate) struct RoutedBoundary {
  pub(crate) function: Arc<FunctionBoundary>,
  pub(crate) system_route: SystemRoute,
  /// The tables of the system that created the handle, when it is a function
  /// reference of that system.
  pub(crate) owner: Option<Weak<SharedTables>>,
  /// The key of the actor that created the handle, when it is a function
  /// reference created under that actor.
  pub(crate) parent_key: Option<(u64, u32)>,
  /// Weak handle to the parent actor or guardian (`None` for the root guardian
  /// or temporary repliers).
  pub(crate) parent: Option<WeakActorRef>,
  /// Per-`FunctionRef` watch and liveness state, present on function references.
  pub(crate) function_ref: Option<Arc<FunctionRefState>>,
}

/// The dead letters of a system. Its function publishes what the handle is sent.
pub(crate) struct DeadLettersEndpoint {
  pub(crate) function: Arc<FunctionBoundary>,
  pub(crate) owner: Arc<spin::Once<Weak<SharedTables>>>,
}

/// The way to an actor of another system, and the system that the handle was made in.
pub(crate) struct RemoteEndpoint {
  pub(crate) endpoint: Arc<dyn RemoteRefEndpoint>,
  /// The system whose provider made the handle. Its dead letters, its scheduler and its `/temp` serve an ask,
  /// as the provider of a `RemoteActorRef` is that of its own system (`RemoteActorRefProvider.scala:815`).
  pub(crate) owner: Weak<SharedTables>,
}

/// Where the messages of one handle go.
pub(crate) enum Endpoint {
  /// The mailbox of an actor with a cell: a message goes straight onto its
  /// queue, as in Pekko, where an `ActorRef` reaches its `ActorCell`'s
  /// mailbox.
  Mailbox(Arc<Mailbox<ActorCell>>),
  /// A function without a system-message route, such as that of a no-op handle.
  Boundary(Arc<FunctionBoundary>),
  /// The gate of the system: the endpoint of a path that resolved to no actor.
  /// What it is sent goes to the dead letter rules of the system on the
  /// sender's thread, as for a stopped actor (see [`ActorRef::tell`] for the
  /// thread that publishes).
  GatedBoundary(Arc<BoundaryGate>),
  /// A function with a system-message route: a function reference or a
  /// temporary ask replier.
  RoutedBoundary(Arc<RoutedBoundary>),
  /// The dead letters, with a weak link to their system's deadlines.
  DeadLetters(Arc<DeadLettersEndpoint>),
  /// A pool router endpoint: management messages go to the head mailbox and
  /// normal messages route directly to routees.
  Routed(Arc<RoutedEndpoint>),
  /// The transport to the system of an actor that lives elsewhere.
  Remote(Arc<RemoteEndpoint>),
}

impl Endpoint {
  /// Returns how many messages a router holds while it starts, which count as those of
  /// its mailbox (`RepointableActorRef.scala:309-317`).
  pub(super) fn held_count(&self) -> usize {
    match self {
      | Self::Routed(routed) => routed.held_count(),
      | _ => 0,
    }
  }

  /// Sends a system message to `mailbox`, which is the one of this endpoint
  /// ([`Mailbox::system_send`]).
  ///
  /// # Errors
  ///
  /// Hands the message back when the mailbox is closed.
  pub(crate) fn system_send(
    &self,
    mailbox: &Arc<Mailbox<ActorCell>>,
    message: SystemMessage,
  ) -> Result<Option<SecondRefusal>, SystemMessage> {
    match self {
      | Self::Routed(routed) => routed.system_send(mailbox, message),
      | _ => Mailbox::system_send(mailbox, message),
    }
  }

  /// Returns the function that takes the messages, when this endpoint has one.
  pub(crate) fn function(&self) -> Option<&Arc<FunctionBoundary>> {
    match self {
      | Self::Boundary(function) => Some(function),
      | Self::RoutedBoundary(routed) => Some(&routed.function),
      | Self::DeadLetters(dead_letters) => Some(&dead_letters.function),
      | Self::GatedBoundary(_) | Self::Mailbox(_) | Self::Routed(_) | Self::Remote(_) => None,
    }
  }

  /// Returns the address that tells the place a message goes to from any other:
  /// the mailbox, the router, the transport, or the function. Every path of a
  /// system that names no actor leads to the one gate of that system.
  pub(crate) fn place(&self) -> usize {
    match self {
      | Self::Mailbox(mailbox) => Arc::as_ptr(mailbox) as usize,
      | Self::Boundary(function) => Arc::as_ptr(function) as usize,
      | Self::GatedBoundary(gate) => gate.key(),
      | Self::RoutedBoundary(routed) => Arc::as_ptr(&routed.function) as usize,
      | Self::DeadLetters(dead_letters) => Arc::as_ptr(&dead_letters.function) as usize,
      | Self::Routed(routed) => Arc::as_ptr(routed) as usize,
      | Self::Remote(remote) => Arc::as_ptr(remote) as usize,
    }
  }

  /// Returns whether `self` and `other` send to the same place.
  pub(crate) fn same_as(&self, other: &Self) -> bool {
    self.place() == other.place()
  }

  /// Returns the dead letters of the system this endpoint sends into.
  pub(crate) fn provider_dead_letters(&self, self_ref: &ActorRef) -> Option<ActorRef> {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor().and_then(|executor| executor.dead_letters()),
      | Self::Routed(routed) => routed.head_mailbox().executor().and_then(|executor| executor.dead_letters()),
      | Self::DeadLetters(_) => Some(self_ref.clone()),
      | Self::GatedBoundary(gate) => gate.dead_letters(),
      | Self::Remote(remote) => remote.owner.upgrade().map(|tables| tables.dead_letters()),
      | Self::Boundary(_) | Self::RoutedBoundary(_) => None,
    }
  }

  /// Returns the tables of the system this endpoint sends into, while it exists.
  pub(crate) fn system_tables(&self) -> Option<Arc<SharedTables>> {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor()?.system_tables(),
      | Self::GatedBoundary(gate) => gate.system_tables(),
      | Self::RoutedBoundary(routed) => routed.owner.as_ref()?.upgrade(),
      | Self::DeadLetters(dead_letters) => dead_letters.owner.get()?.upgrade(),
      | Self::Routed(routed) => routed.head_mailbox().executor()?.system_tables(),
      | Self::Remote(remote) => remote.owner.upgrade(),
      | Self::Boundary(_) => None,
    }
  }

  /// Returns the blocking wait drivers of the system this endpoint sends into.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Option<Arc<WaitDrivers>> {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor().and_then(|executor| executor.wait_drivers()),
      | Self::GatedBoundary(gate) => gate.wait_drivers(),
      | Self::DeadLetters(dead_letters) => {
        dead_letters.owner.get().and_then(Weak::upgrade).map(|tables| tables.wait_drivers())
      },
      | Self::Routed(routed) => routed.head_mailbox().executor().and_then(|executor| executor.wait_drivers()),
      | Self::Remote(remote) => remote.owner.upgrade().map(|tables| tables.wait_drivers()),
      | Self::Boundary(_) | Self::RoutedBoundary(_) => None,
    }
  }

  /// Returns the shard key of the system this endpoint sends into. A function
  /// belongs to no system by itself, so it answers with its own address.
  pub(crate) fn system_key(&self) -> usize {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor().map_or(0, |executor| executor.key()),
      | Self::Routed(routed) => routed.head_mailbox().executor().map_or(0, |executor| executor.key()),
      | Self::Boundary(_)
      | Self::GatedBoundary(_)
      | Self::RoutedBoundary(_)
      | Self::DeadLetters(_)
      | Self::Remote(_) => self.place(),
    }
  }
}

// Written by hand, one line for each kind of endpoint, so that
// scripts/condition_one_coverage.py counts the clones of each kind.
impl Clone for Endpoint {
  fn clone(&self) -> Self {
    match self {
      | Self::Mailbox(mailbox) => Self::Mailbox(Arc::clone(mailbox)),
      | Self::Boundary(function) => Self::Boundary(Arc::clone(function)),
      | Self::GatedBoundary(gate) => Self::GatedBoundary(Arc::clone(gate)),
      | Self::RoutedBoundary(routed) => Self::RoutedBoundary(Arc::clone(routed)),
      | Self::DeadLetters(dead_letters) => Self::DeadLetters(Arc::clone(dead_letters)),
      | Self::Routed(routed) => Self::Routed(Arc::clone(routed)),
      | Self::Remote(remote) => Self::Remote(Arc::clone(remote)),
    }
  }
}
