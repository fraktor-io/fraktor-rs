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

//! Stream materializer configuration registered in `ActorSystemSetup`
//! (`pekko.stream.materializer.*`, `reference.conf:57-60,148`, `Attributes.scala:719-733`,
//! `SystemMaterializer.scala:61-62`).

use alloc::format;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::Setup};

use crate::kernel::error::StreamError;

/// System-level stream materializer settings registered in `ActorSystemSetup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaterializerSettings {
  stage_errors_default_log_level: LogLevel,
  creation_timeout: Duration,
}

impl Default for MaterializerSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl MaterializerSettings {
  /// Configuration key for the default stage error log level (`reference.conf:57-60`).
  pub const STAGE_ERRORS_DEFAULT_LOG_LEVEL_PATH: &str = "pekko.stream.materializer.stage-errors-default-log-level";
  /// Configuration key for the wait for a system materializer (`reference.conf:148`).
  pub const CREATION_TIMEOUT_PATH: &str = "pekko.stream.materializer.creation-timeout";

  /// Returns Pekko v2.0.0 defaults (`stage-errors-default-log-level = error`,
  /// `creation-timeout = 20 seconds`, `reference.conf:57-60,148`).
  #[must_use]
  pub const fn defaults() -> Self {
    Self { stage_errors_default_log_level: LogLevel::Error, creation_timeout: Duration::from_secs(20) }
  }

  /// Sets `pekko.stream.materializer.stage-errors-default-log-level`.
  #[must_use]
  pub const fn with_stage_errors_default_log_level(mut self, level: LogLevel) -> Self {
    self.stage_errors_default_log_level = level;
    self
  }

  /// Parses and sets `pekko.stream.materializer.stage-errors-default-log-level` from a
  /// configuration string (`"off"`, `"error"`, `"warning"`, `"info"`, `"debug"`, case-insensitive;
  /// `Attributes.scala:725-733`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when `level` is not one of the five recognized log level names.
  pub fn with_stage_errors_default_log_level_str(self, level: &str) -> Result<Self, StreamError> {
    let parsed = match level.to_ascii_lowercase().as_str() {
      | "off" => LogLevel::Off,
      | "error" => LogLevel::Error,
      | "warning" => LogLevel::Warning,
      | "info" => LogLevel::Info,
      | "debug" => LogLevel::Debug,
      | _ => {
        return Err(StreamError::from_message(format!(
          "invalid pekko.stream.materializer.stage-errors-default-log-level: {level}"
        )));
      },
    };
    Ok(self.with_stage_errors_default_log_level(parsed))
  }

  /// Returns `pekko.stream.materializer.stage-errors-default-log-level`.
  #[must_use]
  pub const fn stage_errors_default_log_level(&self) -> LogLevel {
    self.stage_errors_default_log_level
  }

  /// Sets `pekko.stream.materializer.creation-timeout`, the longest wait of a caller for
  /// `/system/Materializers` to start a materializer (`SystemMaterializer.scala:61-62`).
  #[must_use]
  pub const fn with_creation_timeout(mut self, timeout: Duration) -> Self {
    self.creation_timeout = timeout;
    self
  }

  /// Returns `pekko.stream.materializer.creation-timeout`.
  #[must_use]
  pub const fn creation_timeout(&self) -> Duration {
    self.creation_timeout
  }
}

impl Setup for MaterializerSettings {}
