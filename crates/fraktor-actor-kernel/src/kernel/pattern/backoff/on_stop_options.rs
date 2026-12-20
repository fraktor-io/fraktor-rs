// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Builder options for a backoff supervisor that restarts a child when it stops.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{RestartLimit, SupervisorStrategy};
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::pattern::backoff::HandlingWhileStopped;
use crate::kernel::pattern::backoff::{BackoffCore, BackoffOnStopSupervisor, BackoffResetPolicy, FinalStopPredicate};
use crate::kernel::sync::Arc;

/// Configuration for a backoff supervisor created with
/// [`BackoffOpts::on_stop`](super::BackoffOpts::on_stop).
///
/// Mirrors `org.apache.pekko.pattern.BackoffOnStopOptions`.
#[derive(Clone)]
pub struct BackoffOnStopOptions {
  child_props: Props,
  child_name: String,
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
  reset: Option<BackoffResetPolicy>,
  supervisor_strategy: SupervisorStrategy,
  handling_while_stopped: HandlingWhileStopped,
  final_stop_message: Option<Arc<FinalStopPredicate>>,
}

impl BackoffOnStopOptions {
  pub(crate) fn new(
    child_props: Props,
    child_name: String,
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
  ) -> Self {
    Self {
      child_props,
      child_name,
      min_backoff,
      max_backoff,
      random_factor,
      reset: None,
      supervisor_strategy: SupervisorStrategy::default_strategy(),
      handling_while_stopped: HandlingWhileStopped::ForwardDeadLetters,
      final_stop_message: None,
    }
  }

  /// Configures automatic backoff reset if the child does not stop within
  /// `reset_backoff`.
  pub fn with_auto_reset(mut self, reset_backoff: Duration) -> Self {
    self.reset = Some(BackoffResetPolicy::Auto(reset_backoff));
    self
  }

  /// Configures manual backoff reset via [`Reset`](crate::kernel::pattern::backoff::Reset).
  pub fn with_manual_reset(mut self) -> Self {
    self.reset = Some(BackoffResetPolicy::Manual);
    self
  }

  /// Sets the supervision strategy for the child actor.
  pub fn with_supervisor_strategy(mut self, supervisor_strategy: SupervisorStrategy) -> Self {
    self.supervisor_strategy = supervisor_strategy;
    self
  }

  /// Sets the maximum number of child restarts. A negative value allows
  /// unlimited restarts.
  pub fn with_max_nr_of_retries(mut self, max_nr_of_retries: i32) -> Self {
    let limit =
      if max_nr_of_retries < 0 { RestartLimit::unlimited() } else { RestartLimit::new(max_nr_of_retries as u32) };
    self.supervisor_strategy = self.supervisor_strategy.with_max_nr_of_retries(limit);
    self
  }

  /// Sets a constant reply sent to callers while the child is stopped.
  pub fn with_reply_while_stopped<M: Any + Send + Sync>(mut self, reply_while_stopped: M) -> Self {
    self.handling_while_stopped = HandlingWhileStopped::ReplyWith(Message::new(reply_while_stopped));
    self
  }

  /// Sets a custom handler actor to forward messages to while the child is
  /// stopped.
  pub fn with_handler_while_stopped(mut self, handler: ActorRef) -> Self {
    self.handling_while_stopped = HandlingWhileStopped::ForwardTo(handler);
    self
  }

  /// Uses `SupervisorStrategy::stopping_strategy` while preserving the
  /// configured retry limit.
  pub fn with_default_stopping_strategy(mut self) -> Self {
    let limit = match self.supervisor_strategy.max_nr_of_retries() {
      | Some(max) => RestartLimit::new(max),
      | None => RestartLimit::unlimited(),
    };
    self.supervisor_strategy = SupervisorStrategy::stopping_strategy().with_max_nr_of_retries(limit);
    self
  }

  /// Sets a predicate identifying a final stop message.
  pub fn with_final_stop_message<F>(mut self, is_final_stop_message: F) -> Self
  where
    F: Fn(&Message) -> bool + Send + Sync + 'static,
  {
    self.final_stop_message =
      Some(Arc::from(Box::new(is_final_stop_message) as Box<dyn Fn(&Message) -> bool + Send + Sync>));
    self
  }

  /// Builds [`Props`] for the configured [`BackoffOnStopSupervisor`].
  ///
  /// # Panics
  ///
  /// Panics if `min_backoff == 0`, `max_backoff < min_backoff`,
  /// `random_factor` is outside `[0.0, 1.0]`, or an auto-reset duration is
  /// outside `[min_backoff, max_backoff]`.
  pub(crate) fn props(self) -> Props {
    assert!(!self.min_backoff.is_zero(), "minBackoff must be > 0");
    assert!(self.max_backoff >= self.min_backoff, "maxBackoff must be >= minBackoff");
    assert!((0.0..=1.0).contains(&self.random_factor), "randomFactor must be between 0.0 and 1.0");
    let reset = self.reset.unwrap_or(BackoffResetPolicy::Auto(self.min_backoff));
    if let BackoffResetPolicy::Auto(reset_backoff) = reset {
      assert!(
        self.min_backoff <= reset_backoff && reset_backoff <= self.max_backoff,
        "resetBackoff must be between minBackoff and maxBackoff"
      );
    }

    let child_props = self.child_props;
    let child_name = self.child_name;
    let min_backoff = self.min_backoff;
    let max_backoff = self.max_backoff;
    let random_factor = self.random_factor;
    let strategy = self.supervisor_strategy;
    let handling_while_stopped = self.handling_while_stopped;
    let final_stop_message = self.final_stop_message;

    Props::new(move || {
      let core = BackoffCore::new(
        child_props.clone(),
        child_name.clone(),
        min_backoff,
        max_backoff,
        reset,
        random_factor,
        handling_while_stopped.clone(),
      );
      BackoffOnStopSupervisor::new(core, strategy.clone(), final_stop_message.clone())
    })
  }
}
