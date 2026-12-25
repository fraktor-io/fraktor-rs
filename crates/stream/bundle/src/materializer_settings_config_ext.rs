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

//! Reads the stream materializer settings from a configuration (`pekko.stream.materializer.*`,
//! `reference.conf:57-60`).

use fraktor_config_kernel::{Config, ConfigError};
use fraktor_stream_kernel::kernel::{error::StreamError, materializer::MaterializerSettings};

/// Maps a parsed [`Config`] to [`MaterializerSettings`].
///
/// Put the result into the `ActorSystemSetup`: the kernel itself never sees a [`Config`].
pub trait MaterializerSettingsConfigExt: Sized {
  /// Reads `pekko.stream.materializer.stage-errors-default-log-level`. A missing key gives the
  /// default (`Attributes.scala:719-733`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when the value is no string or names no log level.
  fn from_config(config: &Config) -> Result<Self, StreamError>;
}

impl MaterializerSettingsConfigExt for MaterializerSettings {
  fn from_config(config: &Config) -> Result<Self, StreamError> {
    match config.get_string(Self::STAGE_ERRORS_DEFAULT_LOG_LEVEL_PATH) {
      | Ok(level) => Self::defaults().with_stage_errors_default_log_level_str(&level),
      | Err(ConfigError::Missing { .. }) => Ok(Self::defaults()),
      | Err(error) => Err(StreamError::from_message(error.to_string())),
    }
  }
}
