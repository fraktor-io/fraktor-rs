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

//! The request to write.

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, drop_one_by_one::DropOneByOne};

use super::PersistentEnvelope;

/// Asks a journal to write `messages` (`JournalProtocol.scala:62-133`).
#[derive(Clone)]
pub struct WriteMessages {
  /// What to write, and what only to pass back.
  pub messages: Vec<PersistentEnvelope>,
  /// Who gets the responses.
  pub persistent_actor: ActorRef,
  /// The incarnation of that actor, which the responses repeat.
  pub actor_instance_id: i32,
  /// Whether the write goes past the circuit breaker, because failures are
  /// expected, for example when it may write duplicates.
  pub bypass_circuit_breaker: bool,
}

impl WriteMessages {
  /// Creates a request that the circuit breaker of the journal protects.
  #[must_use]
  pub const fn new(messages: Vec<PersistentEnvelope>, persistent_actor: ActorRef, actor_instance_id: i32) -> Self {
    Self { messages, persistent_actor, actor_instance_id, bypass_circuit_breaker: false }
  }

  /// Sets whether the write goes past the circuit breaker.
  #[must_use]
  pub const fn with_bypass_circuit_breaker(mut self, bypass: bool) -> Self {
    self.bypass_circuit_breaker = bypass;
    self
  }
}

impl Drop for WriteMessages {
  /// Drops one part at a time and keeps the panic of each deferred message inside.
  fn drop(&mut self) {
    drop(DropOneByOne(mem::take(&mut self.messages)));
  }
}
