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
use crate::kernel::dispatch::{mailbox::Mailbox, SystemMessage};
use crate::kernel::executor::function_ref::FunctionRefState;
use crate::kernel::executor::ActorCell;
use crate::kernel::executor::BoundaryGate;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Envelope;
use crate::kernel::routing::routed_endpoint::RoutedEndpoint;
use crate::kernel::sync::{Arc, Weak};

/// System-message handler attached to a boundary-backed handle (function
/// reference, guardian, or temporary ask replier).
pub(crate) type SystemRoute = Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>;

/// A shard boundary paired with a system-message route (function references,
/// guardians, and temporary ask repliers).
pub(crate) struct RoutedBoundary {
  pub(crate) boundary: Arc<dyn ShardBoundary>,
  pub(crate) system_route: SystemRoute,
  /// The system's gate, when the boundary is the one the system was created
  /// with (a guardian).
  pub(crate) gate: Option<BoundaryGate>,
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

impl RoutedBoundary {
  /// Posts `envelope` to the boundary, through the system's gate when the
  /// handle has one.
  pub(crate) fn post(&self, envelope: Envelope) {
    match &self.gate {
      | Some(gate) => gate.post(&*self.boundary, envelope),
      | None => self.boundary.post(envelope),
    }
  }
}

/// The gate of a system: the endpoint of a path that resolved to no actor.
/// What it is sent goes to the dead letter rules of the system on the
/// sender's thread, as for a stopped actor (see [`ActorRef::tell`] for the
/// thread that publishes), and never to the boundary, which only identifies
/// the system here.
pub(crate) struct GatedBoundary {
  pub(crate) boundary: Arc<dyn ShardBoundary>,
  pub(crate) gate: BoundaryGate,
}

pub(crate) struct DeadLettersEndpoint {
  pub(crate) boundary: Arc<dyn ShardBoundary>,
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
  /// A shard boundary without a system-message route: a no-op handle or a
  /// path that resolved to no actor.
  Boundary(Arc<dyn ShardBoundary>),
  /// The gate of the system without a system-message route: a path that
  /// resolved to no actor.
  GatedBoundary(Arc<GatedBoundary>),
  /// A shard boundary with a system-message route: a function reference, a
  /// guardian, or a temporary ask replier.
  RoutedBoundary(Arc<RoutedBoundary>),
  /// The dead letters boundary, with a weak link to its system's deadlines.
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

  /// Returns the underlying shard boundary when this endpoint posts to one.
  pub(crate) fn boundary_ref(&self) -> Option<&Arc<dyn ShardBoundary>> {
    match self {
      | Self::Boundary(boundary) => Some(boundary),
      | Self::GatedBoundary(gated) => Some(&gated.boundary),
      | Self::RoutedBoundary(routed) => Some(&routed.boundary),
      | Self::DeadLetters(dead_letters) => Some(&dead_letters.boundary),
      | Self::Mailbox(_) | Self::Routed(_) | Self::Remote(_) => None,
    }
  }

  /// Returns the system's gate this endpoint posts through, when it has one.
  pub(crate) fn gate(&self) -> Option<&BoundaryGate> {
    match self {
      | Self::GatedBoundary(gated) => Some(&gated.gate),
      | Self::RoutedBoundary(routed) => routed.gate.as_ref(),
      | Self::Mailbox(_) | Self::Boundary(_) | Self::DeadLetters(_) | Self::Routed(_) | Self::Remote(_) => None,
    }
  }

  /// Returns whether `self` and `other` send to the same place.
  pub(crate) fn same_as(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Mailbox(mine), Self::Mailbox(theirs)) => Arc::ptr_eq(mine, theirs),
      | (Self::Routed(mine), Self::Routed(theirs)) => Arc::ptr_eq(mine, theirs),
      | (Self::Remote(mine), Self::Remote(theirs)) => Arc::ptr_eq(mine, theirs),
      | _ => match (self.boundary_ref(), other.boundary_ref()) {
        | (Some(mine), Some(theirs)) => Arc::ptr_eq(mine, theirs),
        | _ => false,
      },
    }
  }

  /// Returns the dead letters of the system this endpoint sends into.
  pub(crate) fn provider_dead_letters(&self, self_ref: &ActorRef) -> Option<ActorRef> {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor().and_then(|executor| executor.dead_letters()),
      | Self::Routed(routed) => routed.head_mailbox().executor().and_then(|executor| executor.dead_letters()),
      | Self::DeadLetters(_) => Some(self_ref.clone()),
      | Self::GatedBoundary(gated) => gated.gate.dead_letters(),
      | Self::RoutedBoundary(routed) => routed.gate.as_ref().and_then(BoundaryGate::dead_letters),
      | Self::Remote(remote) => remote.owner.upgrade().map(|tables| tables.dead_letters()),
      | Self::Boundary(_) => None,
    }
  }

  /// Returns the tables of the system this endpoint sends into, while it exists.
  pub(crate) fn system_tables(&self) -> Option<Arc<SharedTables>> {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor()?.system_tables(),
      | Self::GatedBoundary(gated) => gated.gate.system_tables(),
      | Self::RoutedBoundary(routed) => match &routed.gate {
        | Some(gate) => gate.system_tables(),
        | None => routed.owner.as_ref()?.upgrade(),
      },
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
      | Self::GatedBoundary(gated) => gated.gate.wait_drivers(),
      | Self::RoutedBoundary(routed) => routed.gate.as_ref().and_then(BoundaryGate::wait_drivers),
      | Self::DeadLetters(dead_letters) => {
        dead_letters.owner.get().and_then(Weak::upgrade).map(|tables| tables.wait_drivers())
      },
      | Self::Routed(routed) => routed.head_mailbox().executor().and_then(|executor| executor.wait_drivers()),
      | Self::Remote(remote) => remote.owner.upgrade().map(|tables| tables.wait_drivers()),
      | Self::Boundary(_) => None,
    }
  }

  /// Returns the shard key of the system this endpoint sends into.
  pub(crate) fn system_key(&self) -> usize {
    match self {
      | Self::Mailbox(mailbox) => mailbox.executor().map_or(0, |executor| executor.key()),
      | Self::Boundary(boundary) => Arc::as_ptr(boundary) as *const () as usize,
      | Self::GatedBoundary(gated) => Arc::as_ptr(&gated.boundary) as *const () as usize,
      | Self::RoutedBoundary(routed) => Arc::as_ptr(&routed.boundary) as *const () as usize,
      | Self::DeadLetters(dead_letters) => Arc::as_ptr(&dead_letters.boundary) as *const () as usize,
      | Self::Routed(routed) => routed.head_mailbox().executor().map_or(0, |executor| executor.key()),
      | Self::Remote(remote) => Arc::as_ptr(remote) as usize,
    }
  }
}

// Written by hand, one line for each kind of endpoint, so that
// scripts/condition_one_coverage.py counts the clones of each kind.
impl Clone for Endpoint {
  fn clone(&self) -> Self {
    match self {
      | Self::Mailbox(mailbox) => Self::Mailbox(Arc::clone(mailbox)),
      | Self::Boundary(boundary) => Self::Boundary(Arc::clone(boundary)),
      | Self::GatedBoundary(gated) => Self::GatedBoundary(Arc::clone(gated)),
      | Self::RoutedBoundary(routed) => Self::RoutedBoundary(Arc::clone(routed)),
      | Self::DeadLetters(dead_letters) => Self::DeadLetters(Arc::clone(dead_letters)),
      | Self::Routed(routed) => Self::Routed(Arc::clone(routed)),
      | Self::Remote(remote) => Self::Remote(Arc::clone(remote)),
    }
  }
}
