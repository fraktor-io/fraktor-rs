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

//! What the slot of a mailbox parks: the actor and the consumer of its own queue.

use alloc::boxed::Box;
use core::ops::{Deref, DerefMut};

use super::OwnConsumer;

/// The actor of a mailbox, as its slot parks it while no run has it, and the consumer of
/// the queue if the mailbox has one of its own.
///
/// Whoever takes the seat out of the slot has both alone, and puts the same box back.
/// When the mailbox has closed meanwhile, `Mailbox::release_cell` takes the consumer out,
/// so that nobody drops a buffer that holds envelopes.
pub(crate) struct Seat<C> {
  cell: C,
  /// Boxed, because a run lends it to the mailbox while it handles system messages.
  pub(super) consumer: Option<Box<OwnConsumer>>,
}

impl<C> Seat<C> {
  pub(crate) fn new(cell: C, consumer: Option<OwnConsumer>) -> Self {
    Self { cell, consumer: consumer.map(Box::new) }
  }

  /// Returns the consumer, for whoever has the actor.
  pub(crate) fn consumer_mut(&mut self) -> Option<&mut Box<OwnConsumer>> {
    self.consumer.as_mut()
  }

  pub(crate) fn take_consumer(&mut self) -> Option<Box<OwnConsumer>> {
    self.consumer.take()
  }

  pub(crate) fn put_consumer(&mut self, consumer: Box<OwnConsumer>) {
    self.consumer = Some(consumer);
  }
}

impl<C> Deref for Seat<C> {
  type Target = C;

  fn deref(&self) -> &C {
    &self.cell
  }
}

impl<C> DerefMut for Seat<C> {
  fn deref_mut(&mut self) -> &mut C {
    &mut self.cell
  }
}
