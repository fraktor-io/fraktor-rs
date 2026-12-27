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

//! Pure decision for which elements a connection keeps a cell.

/// The largest element, in bytes, that a connection keeps a cell for.
const MAX_ELEMENT_SIZE: usize = 64;

/// Whether a connection uses the memory of one element again for the next.
pub struct CellReuse;

impl CellReuse {
  /// Returns whether a connection keeps a cell for elements of `element_size` bytes. Mirrors `isReused` in
  /// `crates/stream/kernel/specs/impl/connection_cell_impl.qnt`.
  ///
  /// A larger element would leave its memory with a connection that is idle, and an element without
  /// a size needs no memory at all. The alignment does not count: a cell has the layout of its
  /// element type, and the size of a type is a multiple of its alignment.
  #[must_use]
  pub const fn is_reused(element_size: usize) -> bool {
    element_size > 0 && element_size <= MAX_ELEMENT_SIZE
  }
}
