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

use super::{
  AsyncCallbackPhase, AsyncInvokeDecision, DirectiveCache, HeadSlot, InFlightBudget, MapAsyncParallelism,
  MapAsyncParallelismError, OrderedEmitDecision,
};
use crate::supervision::SupervisionDirective;

#[test]
fn parallelism_below_one_is_rejected() {
  assert_eq!(MapAsyncParallelism::validate(0), Err(MapAsyncParallelismError::MustBeAtLeastOne));
  assert_eq!(MapAsyncParallelism::validate(-3), Err(MapAsyncParallelismError::MustBeAtLeastOne));
  assert_eq!(MapAsyncParallelism::validate(1).map(MapAsyncParallelism::get), Ok(1));
}

#[test]
fn callback_queues_before_start_dispatches_while_running_and_rejects_after_stop() {
  let phase = AsyncCallbackPhase::PreStart;
  assert_eq!(phase.on_invoke(), AsyncInvokeDecision::Queue);
  let running = phase.on_start();
  assert_eq!(running.on_invoke(), AsyncInvokeDecision::Dispatch);
  let stopped = running.on_stop();
  assert_eq!(stopped.on_invoke(), AsyncInvokeDecision::Reject);
  assert_eq!(stopped.on_start(), AsyncCallbackPhase::Stopped);
  assert!(!stopped.runs_handler());
}

#[test]
fn budget_never_takes_more_than_the_parallelism() {
  let parallelism = MapAsyncParallelism::validate(2).expect("valid");
  let budget = InFlightBudget::new(parallelism);
  let full = budget.take().and_then(InFlightBudget::take).expect("two fit");
  assert!(!full.has_room());
  assert_eq!(full.take(), None);
  assert_eq!(full.release().held(), 1);
  assert_eq!(budget.release(), budget);
}

#[test]
fn pending_head_blocks_the_line() {
  assert_eq!(OrderedEmitDecision::decide(HeadSlot::Pending, true), OrderedEmitDecision::PullIfNeeded);
  assert_eq!(OrderedEmitDecision::decide(HeadSlot::Succeeded, true), OrderedEmitDecision::Emit);
  assert_eq!(OrderedEmitDecision::decide(HeadSlot::Succeeded, false), OrderedEmitDecision::Wait);
  assert_eq!(OrderedEmitDecision::decide(HeadSlot::Failed, true), OrderedEmitDecision::Supervise);
}

#[test]
fn directive_is_cached_after_the_first_answer() {
  let (cache, first) = DirectiveCache::new().resolve(SupervisionDirective::Resume);
  assert_eq!(first, SupervisionDirective::Resume);
  assert!(!cache.needs_evaluation());
  let (_, second) = cache.resolve(SupervisionDirective::Stop);
  assert_eq!(second, SupervisionDirective::Resume);
}
