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

//! Consecutive elements of one type, without their type.

use alloc::boxed::Box;
use core::any::Any;

use super::{element_cell::ElementCell, element_payload::ElementPayload};

/// A queue of elements that lie side by side in memory, so that they need no box each.
pub(crate) trait ElementRun: Send {
  /// Returns the run as `Any`, so that an element can look for a run of its own type.
  fn as_any_mut(&mut self) -> &mut dyn Any;

  /// Returns the number of elements.
  fn len(&self) -> usize;

  /// Moves the first element into `spare` if that is a cell for its type, or into a new cell.
  fn pop(&mut self, spare: &mut Option<Box<dyn ElementCell>>) -> Option<ElementPayload>;

  /// Moves the first element to the end of `other`, as [`ElementCell::append_to`] does.
  fn move_first(&mut self, other: &mut Option<Box<dyn ElementRun>>, capacity: usize) -> bool;
}
