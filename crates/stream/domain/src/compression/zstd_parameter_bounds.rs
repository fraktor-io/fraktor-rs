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

//! The ranges of the zstd parameters (`Compression.scala` zstd constants,
//! `ZstdCompressionSettings.scala:37-44`, `ZstdDecompressionSettings.scala:33-38`,
//! `io_compression.qnt` `zstdSettingsValid` and `zstdDecompressionSettingsValid`).

/// The libzstd limits the zstd settings are validated against.
pub struct ZstdParameterBounds;

impl ZstdParameterBounds {
  /// `ZSTD_minCLevel()`, which is `-ZSTD_TARGETLENGTH_MAX`.
  pub const MIN_LEVEL: i32 = -(1 << 17);
  /// `ZSTD_maxCLevel()`.
  pub const MAX_LEVEL: i32 = 22;
  /// `ZSTD_defaultCLevel()`.
  pub const DEFAULT_LEVEL: i32 = 3;
  /// `ZSTD_WINDOWLOG_MIN`.
  pub const MIN_WINDOW_LOG: i32 = 10;
  /// `ZSTD_WINDOWLOG_MAX_64`.
  pub const MAX_WINDOW_LOG: i32 = 31;
  /// `ZSTD_BLOCKSIZE_MAX`.
  pub const MAX_BLOCK_SIZE: i32 = 1 << 17;

  /// Returns `true` when `level` is a zstd compression level.
  #[must_use]
  pub const fn level_valid(level: i32) -> bool {
    level >= Self::MIN_LEVEL && level <= Self::MAX_LEVEL
  }

  /// Returns `true` when `window_log` is 0 (the default) or a zstd window log.
  #[must_use]
  pub const fn window_log_valid(window_log: i32) -> bool {
    window_log == 0 || (window_log >= Self::MIN_WINDOW_LOG && window_log <= Self::MAX_WINDOW_LOG)
  }

  /// Returns `true` when compression settings with `level` and `window_log` are valid.
  #[must_use]
  pub const fn compression_valid(level: i32, window_log: i32) -> bool {
    Self::level_valid(level) && Self::window_log_valid(window_log)
  }

  /// Returns `true` when decompression settings with `max_bytes_per_chunk` and `window_log_max`
  /// are valid.
  #[must_use]
  pub const fn decompression_valid(max_bytes_per_chunk: i32, window_log_max: i32) -> bool {
    max_bytes_per_chunk > 0 && Self::window_log_valid(window_log_max)
  }
}
