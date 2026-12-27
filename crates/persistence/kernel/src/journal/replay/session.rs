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

//! One replay in batches.

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, sync::Arc};
use fraktor_persistence_domain::journal::ReplaySession;

use crate::{extension::termination_drain::AcceptedCallGuard, journal::protocol::ReplayMessages};

/// A replay in batches that has not ended (`AsyncWriteJournal.scala:541-551`).
pub(super) struct Session {
  pub(super) request: ReplayMessages,
  /// The filter, or the relay without one.
  pub(super) reply_to: ActorRef,
  pub(super) relay: ActorRef,
  /// 0 until the journal has read it.
  pub(super) highest_sequence_nr: u64,
  /// The events to come. `None` until the journal has read the highest sequence number.
  pub(super) events: Option<ReplaySession>,
  /// The one admission of the whole replay, also between two batches. It never leaves the
  /// journal in a message, so nobody who keeps a dead letter can keep it.
  pub(super) guard: Arc<AcceptedCallGuard>,
}

impl Session {
  pub(super) const fn new(
    request: ReplayMessages,
    reply_to: ActorRef,
    relay: ActorRef,
    guard: Arc<AcceptedCallGuard>,
  ) -> Self {
    Self { request, reply_to, relay, highest_sequence_nr: 0, events: None, guard }
  }
}
