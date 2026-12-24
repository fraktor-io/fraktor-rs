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

//! The request to replay events.

use alloc::string::String;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Asks a journal to replay events to `persistent_actor`
/// (`JournalProtocol.scala:209-215`).
#[derive(Clone)]
pub struct ReplayMessages {
  /// The first sequence number to replay.
  pub from_sequence_nr: u64,
  /// The last sequence number to replay.
  pub to_sequence_nr: u64,
  /// The number of events to replay at most.
  pub max: u64,
  /// Whose events to replay.
  pub persistence_id: String,
  /// Who gets the events.
  pub persistent_actor: ActorRef,
}
