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

//! Reusable `log` operator (`Ops.scala:1639-1752`).

use alloc::{boxed::Box, format, string::String, vec};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogPublisher};
use fraktor_stream_kernel_domain::{
  actor_interop::{LogEventKind, LogLevelsPolicy},
  supervision::SupervisionOutcome,
};

use super::{FlowStage, SharedCore, TypedFlowStage};
use crate::kernel::{
  attributes::{Attributes, LogLevelsAttribute},
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type BoxedExtractFn<T> = Box<dyn Fn(&T) -> Result<String, StreamError> + Send + Sync>;
type ExtractFn<T> = Arc<dyn Fn(&T) -> Result<String, StreamError> + Send + Sync>;

const DEFAULT_LOGGER_NAME: &str = "org.apache.pekko.stream.Log";
const DEFAULT_CANCEL_CAUSE_NAME: &str = "SubscriptionWithCancelException$NoMoreElementsNeeded";

/// Reusable stream operator that logs elements, completion, failure, and cancellation
/// (`Flow.log`, `Source.log`, `Ops.scala:1639-1752`).
pub struct LogStage<T> {
  name: String,
  extract: ExtractFn<T>,
  log_adapter: Option<LogPublisher>,
  attributes: Attributes,
}

impl<T> Clone for LogStage<T> {
  fn clone(&self) -> Self {
    Self {
      name: self.name.clone(),
      extract: self.extract.clone(),
      log_adapter: self.log_adapter.clone(),
      attributes: self.attributes.clone(),
    }
  }
}

impl<T: Send + 'static> LogStage<T> {
  /// Creates a reusable `log` operator logging each element via [`fmt::Display`].
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self
  where
    T: fmt::Display,
  {
    Self::with_extract(name, |elem: &T| format!("{elem}"))
  }

  /// Creates a reusable `log` operator using `extract` to format the logged value.
  ///
  /// Panics in `extract` are caught via `StreamError::catching` and routed through the
  /// inherited [`SupervisionDecider`].
  #[must_use]
  pub fn with_extract<U: fmt::Display>(
    name: impl Into<String>,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedExtractFn<T> = Box::new(move |elem| StreamError::catching(|| format!("{}", extract(elem))));
    Self { name: name.into(), extract: Arc::from(boxed), log_adapter: None, attributes: Attributes::none() }
  }

  /// Creates a reusable `log` operator whose `Err` from `extract` is supervised like a panic.
  #[must_use]
  pub fn try_with_extract<U: fmt::Display, E: Error + Send + Sync + 'static>(
    name: impl Into<String>,
    extract: impl Fn(&T) -> Result<U, E> + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedExtractFn<T> = Box::new(move |elem| match StreamError::catching(|| extract(elem)) {
      | Ok(Ok(value)) => Ok(format!("{value}")),
      | Ok(Err(error)) => Err(StreamError::from_error(error)),
      | Err(panic) => Err(panic),
    });
    Self { name: name.into(), extract: Arc::from(boxed), log_adapter: None, attributes: Attributes::none() }
  }

  /// Overrides the default materializer logger with a custom [`LogPublisher`].
  #[must_use]
  pub fn with_adapter(mut self, adapter: LogPublisher) -> Self {
    self.log_adapter = Some(adapter);
    self
  }

  /// Combines `attributes` (such as [`Attributes::log_levels`] or supervision) onto this stage.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct LogCore<T> {
  name: String,
  extract: ExtractFn<T>,
  policy: LogLevelsPolicy,
  decider: SupervisionDecider,
  logger: Option<LogPublisher>,
  terminated: bool,
}

impl<T: Send + 'static> LogCore<T> {
  fn emit(&self, kind: LogEventKind, message: impl FnOnce() -> String) {
    let level_kind = self.policy.level_for(kind);
    if LogLevelsPolicy::is_enabled(level_kind) {
      if let Some(logger) = &self.logger {
        let text = message();
        logger.log(LogLevelsAttribute::kind_to_level(level_kind), "{}", &[text.as_str()]);
      }
    }
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    if self.policy.should_evaluate_extract() {
      match (self.extract)(&elem) {
        | Ok(extracted) => self.emit(LogEventKind::Element, || format!("[{}] Element: {extracted}", self.name)),
        | Err(error) => match self.decider.resolve_outcome(&error) {
          | SupervisionOutcome::FailStage => {
            self.terminated = true;
            cx.fail_stage(error);
            return Ok(());
          },
          | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
            return cx.pull(InletId::new(0)).map_err(StreamError::from_protocol);
          },
        },
      }
    }
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) {
    if !self.terminated {
      self.terminated = true;
      self.emit(LogEventKind::UpstreamFinished, || format!("[{}] Upstream finished.", self.name));
    }
    cx.complete_stage();
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    if !self.terminated {
      self.terminated = true;
      let level_kind = self.policy.level_for(LogEventKind::UpstreamFailed);
      if LogLevelsPolicy::is_enabled(level_kind) {
        if let Some(logger) = &self.logger {
          if LogLevelsPolicy::attaches_cause_object(level_kind) {
            let msg = format!("[{}] Upstream failed.", self.name);
            logger.error(Arc::new(error.clone()), "{}", &[msg.as_str()]);
          } else {
            let msg = format!("[{}] Upstream failed, cause: {}: {}", self.name, error.simple_type_name(), error);
            logger.log(LogLevelsAttribute::kind_to_level(level_kind), "{}", &[msg.as_str()]);
          }
        }
      }
    }
    cx.fail_stage(error);
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) {
    if !self.terminated {
      self.terminated = true;
      self.emit(LogEventKind::DownstreamFinished, || match &cause {
        | Some(err) => format!("[{}] Downstream finished, cause: {}: {}", self.name, err.simple_type_name(), err),
        | None => format!("[{}] Downstream finished, cause: {}: null", self.name, DEFAULT_CANCEL_CAUSE_NAME),
      });
    }
    cx.cancel_stage(cause);
  }
}

struct LogInHandler<T>(SharedCore<LogCore<T>>);
struct LogOutHandler<T>(SharedCore<LogCore<T>>);

impl<T: Send + 'static> InHandler for LogInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.on_push(cx))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.on_upstream_finish(cx);
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.on_upstream_failure(cx, error);
      Ok(())
    })
  }
}

impl<T: Send + 'static> OutHandler for LogOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.on_downstream_finish(cx, cause);
      Ok(())
    })
  }
}

impl<T: Send + 'static> TypedFlowStage for LogStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for LogStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let policy = effective.effective_log_levels().to_policy();
    let decider = effective.supervision_decider();
    let logger = match &self.log_adapter {
      | Some(adapter) => Some(adapter.clone()),
      | None => cx.env().supervisor().map(|supervisor| {
        let source = format!("{DEFAULT_LOGGER_NAME}({})", supervisor.actor_ref().path());
        LogPublisher::new(supervisor.event_stream(), &source, LogClass::new(0))
      }),
    };
    let core = SharedCore::new(
      LogCore {
        name: self.name.clone(),
        extract: self.extract.clone(),
        policy,
        decider: decider.clone(),
        logger,
        terminated: false,
      },
      "LogStage",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("log");
    logic.set_supervision_decider(decider);
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(LogInHandler(core.clone())));
    logic.set_out_handler(0, Box::new(LogOutHandler(core)));
    Ok((logic, NotUsed))
  }
}
