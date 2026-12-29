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

//! Byte buffers, immutable byte sequences and byte iterators.
//!
//! Groups the byte-oriented modules ported from `org.apache.pekko.util`.

mod byte_buffer;
mod byte_buffer_error;
pub mod byte_iterator;
pub mod byte_string;
mod swar;

pub use byte_buffer::ByteBuffer;
pub use byte_buffer_error::ByteBufferError;
