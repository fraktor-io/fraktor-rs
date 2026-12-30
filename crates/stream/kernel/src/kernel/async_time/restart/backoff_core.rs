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

//! State of a restart operator (`RestartWithBackoffLogic`, `RestartFlow.scala:148-332`).

use alloc::format;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_domain::async_time::{BackoffDelay, RestartConditions, RestartWindow, WrappedStreamEnd};

use super::{BackoffLog, RestartSettings};
use crate::kernel::{
  async_time::{JitterDraw, SharedClock, StageTimers, TimerKey},
  error::{NoMoreElementsNeededError, StreamError},
  substream::{sink::SubSinkInlet, source::SubSourceOutlet},
};

/// The ports towards the wrapped stream that runs now, and what decides about the next one.
pub(crate) struct BackoffCore<In, Out> {
  settings: RestartSettings,
  only_on_failures: bool,
  timers: StageTimers,
  log: BackoffLog,
  jitter: JitterDraw,
  window: RestartWindow,
  /// The input or the output of the operator has ended, so the wrapped stream is the last one.
  finishing: bool,
  /// `None` during the wait before a restart.
  running: Option<(SubSourceOutlet<In>, SubSinkInlet<Out>)>,
}

impl<In: Send + 'static, Out: Send + 'static> BackoffCore<In, Out> {
  pub(crate) fn new(settings: RestartSettings, only_on_failures: bool, timers: StageTimers, log: BackoffLog) -> Self {
    let now = timers.now_nanos();
    let window = RestartWindow::new(now, SharedClock::nanos_of(settings.max_restarts_within()));
    let jitter = JitterDraw::new(now.unsigned_abs());
    Self { settings, only_on_failures, timers, log, jitter, window, finishing: false, running: None }
  }

  pub(crate) const fn running(&self) -> Option<&(SubSourceOutlet<In>, SubSinkInlet<Out>)> {
    self.running.as_ref()
  }

  pub(crate) const fn finish(&mut self) {
    self.finishing = true;
  }

  pub(crate) fn started(&mut self, ports: (SubSourceOutlet<In>, SubSinkInlet<Out>)) {
    self.running = Some(ports);
  }

  /// The wrapped stream runs again, so its time counts from now (`onTimer`).
  pub(crate) fn restarted(&mut self) {
    let within = SharedClock::nanos_of(self.settings.max_restarts_within());
    self.window = self.window.on_restart(self.timers.now_nanos(), within);
  }

  /// The output of the wrapped stream has ended. Returns whether the operator ends with it.
  pub(crate) fn ends_with_output(&mut self, error: Option<&StreamError>) -> Result<bool, StreamError> {
    let end = if error.is_some() { WrappedStreamEnd::Failed } else { WrappedStreamEnd::Completed };
    if !self.restarts_after(end, error) {
      return Ok(true);
    }
    let count = self.window.restart_count();
    let number = count.wrapping_add(1);
    match error {
      | None => self.log.restart(self.settings.log_settings().level_for(count, LogLevel::Info), None, || {
        format!("Restarting stream due to completion [{number}]")
      }),
      | Some(error) => {
        self.log.restart(self.settings.log_settings().level_for(count, LogLevel::Error), Some(error), || {
          format!("Restarting stream due to failure [{number}]: {error}")
        });
      },
    }
    self.back_off()?;
    Ok(false)
  }

  /// The wrapped stream has cancelled its input. Returns whether the operator does so too.
  pub(crate) fn ends_with_input(&mut self, cause: Option<&StreamError>) -> Result<bool, StreamError> {
    let restarts = self.restarts_after(WrappedStreamEnd::Cancelled, cause);
    if restarts {
      self.back_off()?;
    }
    Ok(!restarts)
  }

  /// Collects what [`RestartConditions`] judges. As in Pekko, a finishing operator does not touch the
  /// window, and the predicate runs only when its answer decides.
  fn restarts_after(&mut self, end: WrappedStreamEnd, error: Option<&StreamError>) -> bool {
    let limit_reached = !self.finishing && self.limit_reached();
    let conditions = RestartConditions::new(end, self.finishing, limit_reached, self.only_on_failures);
    let accepted = conditions.asks_predicate()
      && match error {
        | Some(error) => self.settings.restarts_on(error),
        | None => self.settings.restarts_on(&StreamError::from_error(NoMoreElementsNeededError)),
      };
    conditions.restarts(accepted)
  }

  /// `maxRestartsReached`.
  fn limit_reached(&mut self) -> bool {
    let now = self.timers.now_nanos();
    if self.window.is_overdue(now) {
      let within = self.settings.max_restarts_within();
      self.log.debug(|| format!("Last restart attempt was more than {within:?} ago, resetting restart count"));
    }
    let (window, reached) = self.window.max_restarts_reached(now, self.settings.max_restarts());
    self.window = window;
    reached
  }

  /// `scheduleRestartTimer` and `backoff`: books the restart, and closes what is still open of the
  /// wrapped stream, so that nothing is heard of it any more.
  fn back_off(&mut self) -> Result<(), StreamError> {
    let delay = Duration::from_nanos(BackoffDelay::calculate(
      u32::try_from(self.window.restart_count()).unwrap_or(0),
      SharedClock::nanos_of(self.settings.min_backoff()).unsigned_abs(),
      SharedClock::nanos_of(self.settings.max_backoff()).unsigned_abs(),
      JitterDraw::factor_ppm(self.settings.random_factor()),
      self.jitter.next_ppm(),
    ));
    self.log.debug(|| format!("Restarting graph in {delay:?}"));
    self.timers.schedule_once(TimerKey::STAGE, delay).map_err(StreamError::from_error)?;
    self.window = self.window.schedule_restart();
    if let Some((input, output)) = self.running.take() {
      if !input.is_closed() {
        input.complete();
      }
      if !output.is_closed() {
        output.cancel(None);
      }
    }
    Ok(())
  }
}
