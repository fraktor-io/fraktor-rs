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

//! `ZstdCompressionSettings`
//! (`stream/src/main/scala/org/apache/pekko/stream/ZstdCompressionSettings.scala:27-121`).

use alloc::format;

use fraktor_stream_domain::compression::ZstdParameterBounds;

use crate::kernel::{compression::zstd::ZstdDictionary, error::StreamError, io::IllegalArgumentError};

/// Settings of the zstd compression operator; every `with_*` validates and returns a new value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZstdCompressionSettings {
  level: i32,
  auto_flush: bool,
  window_log: i32,
  dictionary: Option<ZstdDictionary>,
}

impl ZstdCompressionSettings {
  /// The defaults: level 3, auto flush, the window of the level, no dictionary.
  #[must_use]
  pub const fn new() -> Self {
    Self { level: ZstdParameterBounds::DEFAULT_LEVEL, auto_flush: true, window_log: 0, dictionary: None }
  }

  /// The compression level.
  #[must_use]
  pub const fn level(&self) -> i32 {
    self.level
  }

  /// Whether each element is flushed.
  #[must_use]
  pub const fn auto_flush(&self) -> bool {
    self.auto_flush
  }

  /// The log2 of the window size, 0 for the default of the level.
  #[must_use]
  pub const fn window_log(&self) -> i32 {
    self.window_log
  }

  /// The dictionary.
  #[must_use]
  pub const fn dictionary(&self) -> Option<&ZstdDictionary> {
    self.dictionary.as_ref()
  }

  /// Sets the level (`withLevel`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a level outside the zstd range.
  pub fn with_level(&self, level: i32) -> Result<Self, StreamError> {
    if !ZstdParameterBounds::level_valid(level) {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
        "level must be between {} and {}, was {level}",
        ZstdParameterBounds::MIN_LEVEL,
        ZstdParameterBounds::MAX_LEVEL
      ))));
    }
    Ok(Self { level, ..self.clone() })
  }

  /// Sets whether each element is flushed (`withAutoFlush`).
  #[must_use]
  pub fn with_auto_flush(&self, auto_flush: bool) -> Self {
    Self { auto_flush, ..self.clone() }
  }

  /// Sets the window log (`withWindowLog`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a value other than 0 outside the zstd range.
  pub fn with_window_log(&self, window_log: i32) -> Result<Self, StreamError> {
    if !ZstdParameterBounds::window_log_valid(window_log) {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
        "windowLog must be 0 or between {} and {}, was {window_log}",
        ZstdParameterBounds::MIN_WINDOW_LOG,
        ZstdParameterBounds::MAX_WINDOW_LOG
      ))));
    }
    Ok(Self { window_log, ..self.clone() })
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

impl Default for ZstdCompressionSettings {
  fn default() -> Self {
    Self::new()
  }
}
