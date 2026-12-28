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

//! Pure judgments of the compression stages (`stream/impl/io/compression`, `ZstdCompressionSettings.scala`,
//! `ZstdDecompressionSettings.scala`, `io_compression.qnt`, #1900).

mod compressed_output;
mod crc32;
mod dictionary_shape;
mod dictionary_slice;
mod gzip_flags;
mod gzip_header_decision;
mod gzip_trailer_decision;
mod zstd_finish_decision;
mod zstd_parameter_bounds;

pub use compressed_output::CompressedOutput;
pub use crc32::Crc32;
pub use dictionary_shape::DictionaryShape;
pub use dictionary_slice::DictionarySlice;
pub use gzip_flags::GzipFlags;
pub use gzip_header_decision::GzipHeaderDecision;
pub use gzip_trailer_decision::GzipTrailerDecision;
pub use zstd_finish_decision::ZstdFinishDecision;
pub use zstd_parameter_bounds::ZstdParameterBounds;
