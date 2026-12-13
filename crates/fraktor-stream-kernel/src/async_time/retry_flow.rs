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

//! Reusable retrying flow (`RetryFlow.withBackoff`, `RetryFlow.withBackoffAndContext`,
//! `RetryFlow.scala`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::time::Duration;

use super::{FlowWithContext, RetryFlowCoordinator, StageTimerRegistry};
use crate::kernel::{interpreter::Connection, stage::StageLogic, sync::Arc};

type BoxedInnerBuilder = Box<dyn Fn(usize, usize, usize, &StageTimerRegistry) -> StageLogic>;
type InnerBuilder = Arc<dyn Fn(usize, usize, usize, &StageTimerRegistry) -> StageLogic>;

/// A reusable retry coordinator joined with the inner flow it retries (`RetryFlow`).
///
/// The segment has two stages: the coordinator, then the inner flow, wired by two internal
/// connections (`internalOut -> inner -> internalIn`). It enters at the coordinator's
/// external inlet and leaves from its external outlet.
pub struct RetryFlow<In, Out> {
  coordinator: RetryFlowCoordinator<In, Out>,
  inner: InnerBuilder,
}

impl<In, Out> Clone for RetryFlow<In, Out> {
  fn clone(&self) -> Self {
    Self { coordinator: self.coordinator.clone(), inner: self.inner.clone() }
  }
}

impl<In: Clone + Send + 'static, Out: Send + 'static> RetryFlow<In, Out> {
  /// Retries elements of the inner flow `inner(stage_id, in_conn, out_conn, registry)`,
  /// which must emit exactly one element per element (`RetryFlow.withBackoff`).
  #[must_use]
  pub fn with_backoff(
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
    max_retries: i32,
    inner: impl Fn(usize, usize, usize, &StageTimerRegistry) -> StageLogic + 'static,
    decide_retry: impl Fn(&In, &Out) -> Option<In> + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedInnerBuilder = Box::new(inner);
    Self {
      coordinator: RetryFlowCoordinator::new(min_backoff, max_backoff, random_factor, max_retries, decide_retry),
      inner: Arc::from(boxed),
    }
  }

  /// Seeds the jitter of the backoff.
  #[must_use]
  pub fn with_jitter_seed(mut self, seed: u64) -> Self {
    self.coordinator = self.coordinator.with_jitter_seed(seed);
    self
  }

  /// Builds the segment: the coordinator at `first_stage_id` reads `in_conn`; its internal
  /// connections take ids `first_free_conn` and `first_free_conn + 1`, and its external
  /// outlet writes `first_free_conn + 2`. Returns the stages, the internal connections and
  /// the `(stage_id, outlet)` the next stage reads from.
  #[must_use]
  pub fn build_segment(
    &self,
    first_stage_id: usize,
    in_conn: usize,
    first_free_conn: usize,
    registry: &StageTimerRegistry,
  ) -> (Vec<StageLogic>, Vec<Connection>, (usize, usize)) {
    let coordinator_id = first_stage_id;
    let inner_id = first_stage_id + 1;
    let to_inner = first_free_conn;
    let from_inner = first_free_conn + 1;
    let external_out = first_free_conn + 2;
    let coordinator =
      self.coordinator.build_stage_logic(coordinator_id, [in_conn, from_inner], [to_inner, external_out], registry);
    let inner = (self.inner)(inner_id, to_inner, from_inner, registry);
    let connections = vec![
      Connection::new(Some((coordinator_id, 0)), Some((inner_id, 0))),
      Connection::new(Some((inner_id, 0)), Some((coordinator_id, 1))),
    ];
    (vec![coordinator, inner], connections, (coordinator_id, 1))
  }
}

impl<In: Clone + Send + 'static, Ctx: Clone + Send + 'static, Out: Send + 'static> RetryFlow<(In, Ctx), (Out, Ctx)> {
  /// Retries elements of the context flow `flow`, which must emit exactly one pair per pair
  /// (`RetryFlow.withBackoffAndContext`).
  #[must_use]
  pub fn with_backoff_and_context(
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
    max_retries: i32,
    flow: FlowWithContext<(In, Ctx), Out, Ctx>,
    decide_retry: impl Fn(&(In, Ctx), &(Out, Ctx)) -> Option<(In, Ctx)> + Send + Sync + 'static,
  ) -> Self {
    Self::with_backoff(
      min_backoff,
      max_backoff,
      random_factor,
      max_retries,
      move |_stage_id, in_conn, out_conn, _registry| flow.build_stage_logic(in_conn, out_conn),
      decide_retry,
    )
  }
}
