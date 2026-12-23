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

//! The logs of what goes wrong in a stage (`GraphInterpreter.scala:369`, `:454-471` and `:866`).

use alloc::string::ToString;
use core::fmt::Display;

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};

use crate::kernel::{error::StreamError, stage_actor::StreamSupervisor, sync::Arc};

/// The event that the failing code of a stage handled.
#[derive(Clone, Copy, Debug)]
pub(super) enum StageMoment {
  /// `preStart`.
  Starting,
  /// A port event (`onPush`, `onPull` and the terminations).
  Running,
  /// `postStop`.
  Stopping,
}

impl StageMoment {
  const fn template(self) -> &'static str {
    match self {
      | Self::Starting => "Error during preStart in [{}]: {}",
      | Self::Running => "Error in stage [{}]: {}",
      | Self::Stopping => "Error during postStop in [{}]: {}",
    }
  }
}

/// Publishes to the event stream of the actor system that runs the interpreter. An interpreter
/// without a supervisor has no actor system and logs nothing.
#[derive(Default)]
pub(super) struct StageErrorLog(Option<LogPublisher>);

impl StageErrorLog {
  pub(super) fn of(supervisor: &StreamSupervisor, source: impl Display) -> Self {
    Self(Some(LogPublisher::new(supervisor.event_stream(), &source.to_string(), LogClass::new(0))))
  }

  /// Logs `error` of the stage named `stage` at `level`; an error and a warning carry `error` as their cause.
  ///
  /// `Display` of a user's error may panic. The panic ends this log only, so the stage still fails.
  pub(super) fn report(&self, moment: StageMoment, stage: &str, level: LogLevel, error: &StreamError) {
    let Some(log) = self.0.as_ref().filter(|log| log.is_enabled(level)) else { return };
    drop(StreamError::catching(|| {
      let message = error.to_string();
      let args = [stage, message.as_str()];
      match level {
        | LogLevel::Error => log.error(Arc::new(error.clone()), moment.template(), &args),
        | LogLevel::Warning => log.warning_with_cause(error.clone(), moment.template(), &args),
        | _ => log.log(level, moment.template(), &args),
      }
    }));
  }
}
