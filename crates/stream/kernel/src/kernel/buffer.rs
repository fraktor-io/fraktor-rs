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

//! Fixed-size, bounded, and resizable multi-reader ring buffers (#1888).

mod bounded_buffer;
mod buffer_error;
mod buffer_factory;
mod element_buffer;
mod element_release;
mod fixed_size_buffer;
mod resizable_multi_reader_ring_buffer;
mod ring_cursor;
mod ring_cursors;
mod stream_buffer;

pub use bounded_buffer::BoundedBuffer;
pub use buffer_error::BufferError;
pub use buffer_factory::BufferFactory;
pub(crate) use element_buffer::ElementBuffer;
pub(crate) use element_release::{release, release_each};
pub use fixed_size_buffer::FixedSizeBuffer;
pub use resizable_multi_reader_ring_buffer::ResizableMultiReaderRingBuffer;
pub use ring_cursor::RingCursor;
pub use ring_cursors::RingCursors;
pub use stream_buffer::StreamBuffer;
