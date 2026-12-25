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
//! (`pekko.stream.materializer.*`, `reference.conf:57-60`, `Attributes.scala:719-733`).

use alloc::format;

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::Setup};

use crate::kernel::error::StreamError;

/// System-level stream materializer settings registered in `ActorSystemSetup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaterializerSettings {
  stage_errors_default_log_level: LogLevel,
}

impl Default for MaterializerSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl MaterializerSettings {
  /// Configuration key for the default stage error log level (`reference.conf:57-60`).
  pub const STAGE_ERRORS_DEFAULT_LOG_LEVEL_PATH: &str = "pekko.stream.materializer.stage-errors-default-log-level";

  /// Returns Pekko v2.0.0 defaults (`stage-errors-default-log-level = error`,
  /// `reference.conf:57-60`).
  #[must_use]
  pub const fn defaults() -> Self {
    Self { stage_errors_default_log_level: LogLevel::Error }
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
}

impl Setup for MaterializerSettings {}
