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

//! The deflate codec of the gzip and deflate operators, on the pure-Rust `miniz_oxide`
//! (#1900, `docs/design/stream-stage10-verification-design.md` §3).
//!
//! It implements the codec ports of `fraktor-stream-port` and builds without `std`.

#![no_std]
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

extern crate alloc;

mod miniz_deflate_codec_factory;
mod miniz_deflater;
mod miniz_inflater;

pub use miniz_deflate_codec_factory::MinizDeflateCodecFactory;
pub use miniz_deflater::MinizDeflater;
pub use miniz_inflater::MinizInflater;
