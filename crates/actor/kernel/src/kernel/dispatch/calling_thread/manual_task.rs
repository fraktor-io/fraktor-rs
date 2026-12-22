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

//! One piece of work that waits for the dispatcher a test drives by hand.

use alloc::boxed::Box;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::mailbox::MailboxRun;
use crate::kernel::dispatch::Failure;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;

/// What waits in a [`ManualExecutor`](super::ManualExecutor).
use crate::kernel::actor::actor_ref;
use crate::kernel::executor::PendingUnsubscriberDebug;
pub(crate) enum ManualTask<C> {
  /// A run of a mailbox that won its scheduled bit.
  Run(MailboxRun<C>),
  /// An envelope the executor delivers itself: one that came across the
  /// shard boundary, or one a closed or full mailbox with no refused route
  /// installed turned away, which goes to dead letters when the executor
  /// reaches it.
  /// A mailbox of a spawned actor has a refused route, so its refused
  /// envelopes go to dead letters on the sender's thread instead (issue
  /// #286).
  Envelope(Envelope),
  /// A top-level child's Failed message, eligible after its run returns the cell.
  UserGuardianFailure { failure: Box<Failure>, table_parent: Option<ActorRef>, after_run: Arc<AtomicBool> },
  /// A top-level child's `Supervise`, which the user guardian handles in its
  /// turn by starting the child (Pekko's `handleSupervise`).
  UserGuardianSupervise(ActorRef),
  /// A child's `Supervise` that the system guardian handles in its turn by
  /// starting the child, as `systemActorOf` attaches it.
  SystemGuardianSupervise(ActorRef),
  /// The completion of an unsubscriber debug publication whose driver
  /// could not finish it under a fresh borrow: the next driver applies
  /// the publication's watch change and releases the subscription
  /// notices that waited behind it.
  CompleteDebug(actor_ref::ActorRef),
  /// The unsent rest of an unsubscriber debug publication that a
  /// subscriber's panic interrupted: the next driver sends it to the
  /// recipients that remain and then completes it.
  ResumeDebug(PendingUnsubscriberDebug),
  /// The held `Terminated` notices of an unsubscriber whose release a
  /// handler's panic interrupted: the next driver hands over the rest.
  ReleaseDeaths(actor_ref::ActorRef),
}

impl<C> ManualTask<C> {
  pub(super) fn is_user_turn(&self, guardian: Option<(u64, u32)>) -> bool {
    match self {
      | Self::UserGuardianFailure { .. } | Self::UserGuardianSupervise(_) => true,
      | Self::Envelope(envelope) => envelope.recipient().is_some_and(|recipient| Some(recipient.key()) == guardian),
      | _ => false,
    }
  }

  pub(super) fn is_user_envelope(&self, guardian: Option<(u64, u32)>) -> bool {
    matches!(self, Self::Envelope(_)) && self.is_user_turn(guardian)
  }

  /// Returns whether the task is a normal message for `guardian`.
  pub(super) fn is_envelope_for(&self, guardian: (u64, u32)) -> bool {
    matches!(self, Self::Envelope(envelope) if envelope.recipient().is_some_and(|recipient| recipient.key() == guardian))
  }

  pub(super) fn is_ready(&self) -> bool {
    match self {
      | Self::UserGuardianFailure { after_run, .. } => after_run.load(Ordering::Relaxed),
      | _ => true,
    }
  }
}
