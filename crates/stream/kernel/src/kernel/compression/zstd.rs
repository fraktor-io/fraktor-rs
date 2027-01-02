// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Zstandard compression
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdCompressor.scala`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdDecompressor.scala`,
//! `stream/src/main/scala/org/apache/pekko/stream/ZstdCompressionSettings.scala`,
//! `stream/src/main/scala/org/apache/pekko/stream/ZstdDecompressionSettings.scala`,
//! `stream/src/main/scala/org/apache/pekko/stream/scaladsl/compression/ZstdDictionary.scala`): the
//! compressor, the decompressor stage, their settings, the dictionary, and the codec error.

mod dictionary_bytes;
pub mod stages;
mod zstd_compression_settings;
mod zstd_decompression_settings;
mod zstd_dictionary;
mod zstd_error;

use dictionary_bytes::{dictionary_bytes, dictionary_shape};

pub use zstd_compression_settings::ZstdCompressionSettings;
pub use zstd_decompression_settings::ZstdDecompressionSettings;
pub use zstd_dictionary::ZstdDictionary;
pub use zstd_error::ZstdError;
