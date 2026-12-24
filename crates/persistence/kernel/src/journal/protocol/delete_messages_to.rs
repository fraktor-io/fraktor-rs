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

//! The request to delete events.

use alloc::string::String;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Asks a journal to delete the events of `persistence_id` up to
/// `to_sequence_nr`, that one included. `u64::MAX` deletes all of them
/// (`JournalProtocol.scala:37-42`).
#[derive(Clone)]
pub struct DeleteMessagesTo {
  /// Whose events to delete.
  pub persistence_id: String,
  /// The last sequence number to delete.
  pub to_sequence_nr: u64,
  /// Who gets the response.
  pub persistent_actor: ActorRef,
}
