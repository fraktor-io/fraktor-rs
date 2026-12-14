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

//! The zstd codec of the zstd operators, on libzstd through the `zstd` crate
//! (#1900, `docs/design/stream-stage10-verification-design.md` §3).
//!
//! It implements the zstd ports of `fraktor-stream-port`.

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

mod closed_context_error;
mod zstd_codec_factory;
mod zstd_compress_context;
mod zstd_decompress_context;
mod zstd_dict_compress;
mod zstd_error_conversion;

use closed_context_error::closed_context_error;
pub use zstd_codec_factory::ZstdCodecFactory;
pub use zstd_compress_context::ZstdCompressContext;
pub use zstd_decompress_context::ZstdDecompressContext;
pub use zstd_dict_compress::ZstdDictCompress;
use zstd_error_conversion::zstd_error;
