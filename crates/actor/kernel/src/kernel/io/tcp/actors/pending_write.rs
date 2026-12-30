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

//! The write that a connection has not finished.

use alloc::vec::IntoIter;
use core::ops::Range;

use super::shared::Shared;
use crate::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorContext},
  bytes::byte_string::ByteString,
  io::{
    tcp::protocol::{Write, WriteAck, WriteCommand},
    BufferLease,
  },
};

/// The write that a connection has not finished: one element with bytes, and what comes after it.
///
/// Mirrors `PendingBufferWrite`. [`WriteState`](fraktor_actor_domain::io::tcp::WriteState) counts the bytes
/// of the element.
pub(super) struct PendingWrite {
  pub(super) commander: ActorRef,
  /// What is not in the buffer yet.
  rest: ByteString,
  ack: WriteAck,
  buffer: BufferLease,
  /// What is in the buffer and not at the host yet.
  filled: Range<usize>,
  tail: IntoIter<Write>,
}

impl PendingWrite {
  /// Starts `command` of `commander`. `None` when it has no bytes.
  pub(super) fn start(
    context: &mut ActorContext<'_>,
    shared: &Shared,
    commander: ActorRef,
    command: &WriteCommand,
  ) -> Result<Option<Self>, ActorError> {
    Self::create(context, shared, commander, command.elements().to_vec().into_iter())
  }

  /// Acknowledges the element, whose bytes are all at the host, and goes on to the next one with bytes.
  pub(super) fn finish(self, context: &mut ActorContext<'_>, shared: &Shared) -> Result<Option<Self>, ActorError> {
    let Self { commander, ack, buffer, tail, .. } = self;
    acknowledge(context, &commander, &ack);
    drop(buffer);
    Self::create(context, shared, commander, tail)
  }

  /// Mirrors `TcpConnection.PendingWrite`: an element without bytes is acknowledged on the way.
  fn create(
    context: &mut ActorContext<'_>,
    shared: &Shared,
    commander: ActorRef,
    mut tail: IntoIter<Write>,
  ) -> Result<Option<Self>, ActorError> {
    for write in tail.by_ref() {
      if write.data().is_empty() {
        acknowledge(context, &commander, write.ack());
        continue;
      }
      let buffer = shared.buffers.acquire().map_err(ActorError::from)?;
      let (rest, ack) = (write.data().clone(), write.ack().clone());
      let mut pending = Self { commander, rest, ack, buffer, filled: 0..0, tail };
      pending.fill();
      return Ok(Some(pending));
    }
    Ok(None)
  }

  /// How many bytes the host has not taken.
  pub(super) fn left(&self) -> usize {
    self.filled.len() + self.rest.len()
  }

  /// The bytes to write next.
  pub(super) fn chunk(&self) -> &[u8] {
    &self.buffer[self.filled.clone()]
  }

  /// Notes that the host took `taken` bytes, and answers whether to go on at once. A host that left some of
  /// the buffer takes no more now.
  pub(super) fn advance(&mut self, taken: usize) -> bool {
    self.filled.start += taken;
    if !self.filled.is_empty() || self.rest.is_empty() {
      return false;
    }
    self.fill();
    true
  }

  fn fill(&mut self) {
    let copied = self.rest.copy_to_buffer(&mut self.buffer);
    self.rest = self.rest.drop(copied);
    self.filled = 0..copied;
  }
}

fn acknowledge(context: &mut ActorContext<'_>, writer: &ActorRef, ack: &WriteAck) {
  if let WriteAck::Ack(ack) = ack {
    context.tell(writer, ack.clone());
  }
}
