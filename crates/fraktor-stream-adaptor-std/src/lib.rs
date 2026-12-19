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

//! The standard-library implementations of the stream IO ports (#1900): files with `std::fs`,
//! blocking byte streams with `std::io::{Read, Write}`.

#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

mod io_error_conversion;
mod std_blocking_byte_sink;
mod std_blocking_byte_source;
mod std_blocking_wait;
mod std_file_channel;
mod std_file_channel_opener;
mod thread_unparker;

pub use std_blocking_byte_sink::StdBlockingByteSink;
pub use std_blocking_byte_source::StdBlockingByteSource;
pub use std_blocking_wait::StdBlockingWait;
pub use std_file_channel::StdFileChannel;
pub use std_file_channel_opener::StdFileChannelOpener;
