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

//! What the slot of a mailbox parks: the actor.

use core::ops::{Deref, DerefMut};

/// The actor of a mailbox, as its slot parks it while no run has it.
///
/// Whoever takes the seat out of the slot has the actor alone, and puts the
/// same box back.
pub(crate) struct Seat<C> {
  cell: C,
}

impl<C> Seat<C> {
  pub(crate) fn new(cell: C) -> Self {
    Self { cell }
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
