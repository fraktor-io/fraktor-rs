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

//! The messages that a behavior of a synchronous test left unhandled.

use std::{any::Any, iter};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// The unhandled messages of an actor whose message type is `T`.
///
/// Mirrors `StubbedActorContext.unhandled`, one list for the messages of every type. A test reads the
/// messages of the type `T` as a slice, so those of another type are kept apart, each with its place.
pub(crate) struct UnhandledMessages<T> {
  typed: DropOneByOne<Vec<T>>,
  /// Each with the number of typed messages that were left unhandled before it.
  others: DropOneByOne<Vec<(usize, Box<dyn Any + Send>)>>,
}

impl<T> Default for UnhandledMessages<T> {
  fn default() -> Self {
    Self { typed: DropOneByOne::default(), others: DropOneByOne::default() }
  }
}

impl<T: Send + 'static> UnhandledMessages<T> {
  pub(crate) fn push(&mut self, message: T) {
    self.typed.push(message);
  }

  /// Adds a message that may be of the type `T` or of another one.
  pub(crate) fn push_any(&mut self, message: Box<dyn Any + Send>) {
    match message.downcast::<T>() {
      | Ok(message) => self.push(*message),
      | Err(other) => self.others.push((self.typed.len(), other)),
    }
  }

  /// Returns the messages of the type `T`, oldest first.
  pub(crate) fn typed(&self) -> &[T] {
    &self.typed
  }

  /// Returns the messages of every type, oldest first.
  pub(crate) fn iter(&self) -> impl Iterator<Item = &(dyn Any + Send)> {
    let mut others = self.others.iter().peekable();
    let mut typed = self.typed.iter().enumerate().peekable();
    iter::from_fn(move || {
      let next_typed = typed.peek().map_or(self.typed.len(), |(index, _)| *index);
      match others.next_if(|(before, _)| *before <= next_typed) {
        | Some((_, other)) => Some(&**other),
        | None => typed.next().map(|(_, message)| message as &(dyn Any + Send)),
      }
    })
  }

  pub(crate) fn clear(&mut self) {
    self.typed.clear();
    self.others.clear();
  }
}

impl UnhandledMessages<Box<dyn Any + Send>> {
  /// Returns the messages of a child, whose message type `U` is known from now on, in the same order.
  pub(crate) fn into_typed<U: Send + 'static>(self) -> UnhandledMessages<U> {
    let Self { typed, others } = self;
    let mut messages = UnhandledMessages::default();
    let mut others = others.into_iter().peekable();
    for (index, message) in typed.into_iter().enumerate() {
      while let Some((_, other)) = others.next_if(|(before, _)| *before <= index) {
        messages.push_any(other);
      }
      messages.push_any(message);
    }
    others.for_each(|(_, other)| messages.push_any(other));
    messages
  }
}
