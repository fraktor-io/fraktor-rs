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

//! Zstandard compression (`ZstdCompressor.scala`, `ZstdDecompressor.scala`,
//! `ZstdCompressionSettings.scala`, `ZstdDecompressionSettings.scala`, `ZstdDictionary.scala`): the
//! compressor, the decompressor stage, their settings, the dictionary, and the codec error.

mod compression_settings;
mod compressor;
mod decompression_settings;
mod decompressor_stage;
mod dictionary;
mod dictionary_bytes;
mod error;

pub use compression_settings::ZstdCompressionSettings;
pub use compressor::ZstdCompressor;
pub use decompression_settings::ZstdDecompressionSettings;
pub use decompressor_stage::ZstdDecompressorStage;
pub use dictionary::ZstdDictionary;
use dictionary_bytes::{dictionary_bytes, dictionary_shape};
pub use error::ZstdError;
