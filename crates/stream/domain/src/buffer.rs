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

//! Pure buffer selection, modulo wrap-around rebase, and multi-reader ring-buffer bounds (#1888) and
//! reader counts.

mod buffer_allocation_kind;
mod buffer_selection;
mod modulo_rebase;
mod oldest_readers;
mod readers_at_read_ix;
mod ring_buffer_bounds;

#[cfg(test)]
#[path = "buffer_test.rs"]
mod tests;

pub use buffer_allocation_kind::BufferAllocationKind;
pub use buffer_selection::BufferSelection;
pub use modulo_rebase::ModuloRebase;
pub use oldest_readers::OldestReaders;
pub use readers_at_read_ix::ReadersAtReadIx;
pub use ring_buffer_bounds::RingBufferBounds;
