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

//! How a [`Connection`](super::connection::Connection) holds an element.

use alloc::boxed::Box;
use core::any::Any;

use super::element_cell::ElementCell;

/// An element in one of the two slots of a connection. A `Cell` in a slot is never empty.
pub(crate) enum ElementPayload {
  /// In the box in which a stage pushed it, or in a box of its own because of its size.
  Boxed(Box<dyn Any + Send>),
  /// In the cell that the connection uses again for the next element.
  Cell(Box<dyn ElementCell>),
}
