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

//! The one slot of a [`Connection`](super::connection::Connection), which holds element after element.

use alloc::boxed::Box;
use core::any::Any;

use super::element_run::ElementRun;

/// A cell for elements of one type, whose type the connection does not know.
///
/// Every method takes the element out of the cell before anything else happens to it. An element
/// whose `Drop` panics therefore leaves an empty cell behind.
pub(crate) trait ElementCell: Send {
  /// Returns the cell as `Any`, so that a push or a grab can look for its own type.
  fn as_any_mut(&mut self) -> &mut dyn Any;

  /// Moves the element into a box of its own.
  fn take_erased(&mut self) -> Option<Box<dyn Any + Send>>;

  /// Moves the element to the end of `run`, or into a new run with room for `capacity` elements if
  /// `run` is empty and not one for this type. Returns `false`, and keeps the element, if `run` holds
  /// elements of another type.
  fn append_to(&mut self, run: &mut Option<Box<dyn ElementRun>>, capacity: usize) -> bool;

  /// Drops the element without allocating.
  fn clear(&mut self);
}
