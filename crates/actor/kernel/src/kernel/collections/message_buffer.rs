// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! FIFO buffers for messages that cannot be delivered yet, and a map of
//! them by id.
//!
//! Mirrors `org.apache.pekko.util.MessageBuffer` and
//! `org.apache.pekko.util.MessageBufferMap`.

mod message_buffer_map;

pub use message_buffer_map::MessageBufferMap;

use alloc::{collections::VecDeque, vec::Vec};
use core::fmt;

use crate::kernel::user_value::UserValue;

/// A first-in-first-out buffer of `(message, sender)` pairs.
///
/// Mirrors the public class `org.apache.pekko.util.MessageBuffer`, the buffer Pekko's stash and dead-letter code hold undeliverable
/// mail in. The original buffers `(Any, ActorRef)` pairs behind a hand-rolled
/// linked list; the port is generic over the message and the sender and sits
/// on a `VecDeque`, so the original's manual link keeping has no counterpart
/// here. [`head`](Self::head) returns an `Option` where the original returns
/// `(null, null)` for an empty buffer.
pub struct MessageBuffer<M, S> {
  // An entry holds two values of the user side by side, so each keeps the panic of its drop inside.
  entries: VecDeque<(UserValue<M>, UserValue<S>)>,
}

impl<M: Clone, S: Clone> Clone for MessageBuffer<M, S> {
  fn clone(&self) -> Self {
    let copies = self.entries.iter().map(|(message, sender)| {
      let message = UserValue::new(M::clone(message));
      (message, UserValue::new(S::clone(sender)))
    });
    Self { entries: copies.collect() }
  }
}

impl<M: fmt::Debug, S: fmt::Debug> fmt::Debug for MessageBuffer<M, S> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let entries: Vec<(&M, &S)> = self.entries.iter().map(|(message, sender)| (&**message, &**sender)).collect();
    formatter.debug_struct("MessageBuffer").field("entries", &entries).finish()
  }
}

impl<M, S> Default for MessageBuffer<M, S> {
  fn default() -> Self {
    Self::empty()
  }
}

impl<M, S> MessageBuffer<M, S> {
  /// Creates an empty buffer.
  #[must_use]
  pub fn empty() -> Self {
    Self { entries: VecDeque::new() }
  }

  /// Returns whether the buffer holds no entry.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Returns the number of entries in the buffer.
  #[must_use]
  pub fn size(&self) -> usize {
    self.entries.len()
  }

  /// Appends `(message, sender)` at the tail and returns the buffer, so
  /// calls can be chained as in the original.
  pub fn append(&mut self, message: M, sender: S) -> &mut Self {
    self.entries.push_back((UserValue::new(message), UserValue::new(sender)));
    self
  }

  /// Drops the head entry. Dropping the head of an empty buffer does
  /// nothing, as in the original.
  pub fn drop_head(&mut self) {
    self.entries.pop_front();
  }

  /// Returns the head entry without dropping it, or `None` when the buffer
  /// is empty.
  #[must_use]
  pub fn head(&self) -> Option<(&M, &S)> {
    self.entries.front().map(|(message, sender)| (&**message, &**sender))
  }

  /// Calls `f` once for every entry, in the order they were appended.
  pub fn for_each<F>(&self, mut f: F)
  where
    F: FnMut(&M, &S),
  {
    for (message, sender) in &self.entries {
      f(message, sender);
    }
  }

  /// Drops every entry for which `f` returns `true`, keeping the order of
  /// the rest.
  pub fn filter_not<F>(&mut self, mut f: F)
  where
    F: FnMut(&M, &S) -> bool,
  {
    self.entries.retain(|(message, sender)| !f(message, sender));
  }
}
