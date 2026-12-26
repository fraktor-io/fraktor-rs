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
//! `reference.conf:57-60,148`).

use fraktor_config_kernel::{Config, ConfigError};
use fraktor_stream_kernel::kernel::{error::StreamError, materializer::MaterializerSettings};

/// Maps a parsed [`Config`] to [`MaterializerSettings`].
///
/// Put the result into the `ActorSystemSetup`: the kernel itself never sees a [`Config`].
pub trait MaterializerSettingsConfigExt: Sized {
  /// Reads `pekko.stream.materializer.stage-errors-default-log-level`
  /// (`Attributes.scala:719-733`) and `pekko.stream.materializer.creation-timeout`
  /// (`SystemMaterializer.scala:61-62`). A missing key gives the default.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when the level is no string or names no log level, or when the timeout
  /// is no duration.
  fn from_config(config: &Config) -> Result<Self, StreamError>;
}

impl MaterializerSettingsConfigExt for MaterializerSettings {
  fn from_config(config: &Config) -> Result<Self, StreamError> {
    let settings = match config.get_string(Self::STAGE_ERRORS_DEFAULT_LOG_LEVEL_PATH) {
      | Ok(level) => Self::defaults().with_stage_errors_default_log_level_str(&level)?,
      | Err(ConfigError::Missing { .. }) => Self::defaults(),
      | Err(error) => return Err(StreamError::from_message(error.to_string())),
    };
    match config.get_duration(Self::CREATION_TIMEOUT_PATH) {
      | Ok(timeout) => Ok(settings.with_creation_timeout(timeout)),
      | Err(ConfigError::Missing { .. }) => Ok(settings),
      | Err(error) => Err(StreamError::from_message(error.to_string())),
    }
  }
}
