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

//! `ZstdDecompressionSettings`
//! (`stream/src/main/scala/org/apache/pekko/stream/ZstdDecompressionSettings.scala:27-112`).

use alloc::format;

use fraktor_stream_domain::compression::ZstdParameterBounds;

use crate::kernel::{compression::zstd::ZstdDictionary, error::StreamError, io::IllegalArgumentError};

/// Settings of the zstd decompression operator; every `with_*` validates and returns a new value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZstdDecompressionSettings {
  max_bytes_per_chunk: i32,
  window_log_max: i32,
  dictionary: Option<ZstdDictionary>,
}

impl ZstdDecompressionSettings {
  /// The defaults: chunks of at most one zstd block, the libzstd window limit, no dictionary.
  #[must_use]
  pub const fn new() -> Self {
    Self { max_bytes_per_chunk: ZstdParameterBounds::MAX_BLOCK_SIZE, window_log_max: 0, dictionary: None }
  }

  /// The largest element the operator emits.
  #[must_use]
  pub const fn max_bytes_per_chunk(&self) -> i32 {
    self.max_bytes_per_chunk
  }

  /// The log2 of the largest accepted window, 0 for the libzstd default.
  #[must_use]
  pub const fn window_log_max(&self) -> i32 {
    self.window_log_max
  }

  /// The dictionary.
  #[must_use]
  pub const fn dictionary(&self) -> Option<&ZstdDictionary> {
    self.dictionary.as_ref()
  }

  /// Sets the chunk limit (`withMaxBytesPerChunk`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a value of 0 or less.
  pub fn with_max_bytes_per_chunk(&self, max_bytes_per_chunk: i32) -> Result<Self, StreamError> {
    if !ZstdParameterBounds::decompression_valid(max_bytes_per_chunk, self.window_log_max) {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
        "maxBytesPerChunk must be greater than 0, was {max_bytes_per_chunk}"
      ))));
    }
    Ok(Self { max_bytes_per_chunk, ..self.clone() })
  }

  /// Sets the window limit (`withWindowLogMax`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a value other than 0 outside the zstd range.
  pub fn with_window_log_max(&self, window_log_max: i32) -> Result<Self, StreamError> {
    if !ZstdParameterBounds::decompression_valid(self.max_bytes_per_chunk, window_log_max) {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
        "windowLogMax must be 0 or between {} and {}, was {window_log_max}",
        ZstdParameterBounds::MIN_WINDOW_LOG,
        ZstdParameterBounds::MAX_WINDOW_LOG
      ))));
    }
    Ok(Self { window_log_max, ..self.clone() })
  }

  /// Sets the dictionary (`withDictionary`).
  #[must_use]
  pub fn with_dictionary(&self, dictionary: ZstdDictionary) -> Self {
    Self { dictionary: Some(dictionary), ..self.clone() }
  }

  /// Removes the dictionary (`withoutDictionary`).
  #[must_use]
  pub fn without_dictionary(&self) -> Self {
    Self { dictionary: None, ..self.clone() }
  }
}

impl Default for ZstdDecompressionSettings {
  fn default() -> Self {
    Self::new()
  }
}
