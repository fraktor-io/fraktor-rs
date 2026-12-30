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

//! The request for a replay with metadata.

use alloc::string::String;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Asks the journal for a [`MessageWithMeta`](super::MessageWithMeta) for each event between two
/// numbers, and then for the highest number (`InmemJournal.scala:54-60`).
#[derive(Clone, Debug)]
pub struct ReplayWithMeta {
  /// The first number.
  pub from_sequence_nr: u64,
  /// The last number.
  pub to_sequence_nr: u64,
  /// The most events to send.
  pub max: u64,
  /// The persistent actor that the events belong to.
  pub persistence_id: String,
  /// Who gets the events.
  pub reply_to: ActorRef,
}
