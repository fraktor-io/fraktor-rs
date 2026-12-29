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

use super::{BoundaryDemand, BoundaryDemandError, InputBufferBudget, InputBufferConfig, InputBufferError};

#[test]
fn demand_accumulates_requests_and_depletes_one_element_at_a_time() {
  let empty = BoundaryDemand::default();
  assert_eq!(empty.remaining(), 0);
  assert_eq!(empty.consume_one(), None);

  let demand = empty.add_saturating(1).unwrap().add_saturating(1).unwrap();
  assert_eq!(demand.remaining(), 2);
  let demand = demand.consume_one().unwrap();
  assert_eq!(demand.remaining(), 1);
  let demand = demand.consume_one().unwrap();
  assert_eq!(demand.remaining(), 0);
  assert_eq!(demand.consume_one(), None);
}

#[test]
fn demand_rejects_zero_and_negative_requests() {
  let demand = BoundaryDemand::zero().add_saturating(1).unwrap();

  for request in [i64::MIN, -1, 0] {
    assert_eq!(demand.add_saturating(request), Err(BoundaryDemandError::NonPositiveRequest), "{request}");
  }
}

#[test]
fn demand_saturates_at_the_signed_maximum_and_can_still_be_consumed() {
  let near_max = BoundaryDemand::zero().add_saturating(i64::MAX - 1).unwrap();
  assert_eq!(near_max.remaining(), i64::MAX - 1);
  assert_eq!(near_max.add_saturating(1).unwrap().remaining(), i64::MAX);
  let saturated = near_max.add_saturating(2).unwrap();
  assert_eq!(saturated.remaining(), i64::MAX);
  assert_eq!(saturated.add_saturating(1).unwrap().remaining(), i64::MAX);
  assert_eq!(saturated.consume_one().unwrap().remaining(), i64::MAX - 1);
}

#[test]
fn input_buffer_config_accepts_positive_initial_sizes_up_to_a_power_of_two_maximum() {
  for (initial, max) in [(1, 1), (3, 4), (1 << 31, 1 << 31)] {
    let config = InputBufferConfig::validate(initial, max).unwrap();
    assert_eq!((config.initial(), config.max()), (initial, max));
  }
}

#[test]
fn input_buffer_config_reports_each_validation_error() {
  for (initial, max, error) in [
    (0, 1, InputBufferError::InitialMustBePositive),
    (1, 0, InputBufferError::MaxMustBePowerOfTwo),
    (1, 3, InputBufferError::MaxMustBePowerOfTwo),
    (1, u32::MAX, InputBufferError::MaxMustBePowerOfTwo),
    (3, 2, InputBufferError::InitialExceedsMax),
  ] {
    assert_eq!(InputBufferConfig::validate(initial, max), Err(error), "initial={initial}, max={max}");
  }
}

#[test]
fn request_batch_is_half_the_capacity_rounded_down_with_a_minimum_of_one() {
  for (capacity, expected) in [(0, 1), (1, 1), (2, 1), (3, 1), (4, 2), (5, 2), (u32::MAX, 2_147_483_647)] {
    assert_eq!(InputBufferConfig::request_batch_size(capacity), expected, "capacity={capacity}");
  }
}

#[test]
fn input_buffer_rejects_unsolicited_elements_and_empty_dequeues() {
  let budget = InputBufferBudget::new(4);

  assert_eq!(budget.on_next(), None);
  assert_eq!(budget.on_dequeue(), None);
}

#[test]
fn one_slot_input_buffer_prefetches_and_replenishes_one_element() {
  let (budget, requested) = InputBufferBudget::new(1).on_subscribe();
  assert_eq!(requested, 1);
  let full = budget.on_next().unwrap();
  assert_eq!((full.buffered, full.in_flight), (1, 0));
  assert_eq!(full.on_next(), None);

  let (budget, requested) = full.on_dequeue().unwrap();
  assert_eq!(requested, 1);
  assert_eq!((budget.buffered, budget.in_flight), (0, 1));
  assert_eq!(budget.on_next(), Some(full));
}

#[test]
fn full_input_buffer_rejects_an_arrival_even_with_an_outstanding_request() {
  let (budget, _) = InputBufferBudget::new(1).on_subscribe();
  let full = InputBufferBudget { buffered: 1, ..budget };

  assert_eq!(full.on_next(), None);
}

#[test]
fn input_buffer_replenishes_after_half_the_capacity_is_dequeued() {
  let (budget, requested) = InputBufferBudget::new(4).on_subscribe();
  assert_eq!(requested, 4);
  let budget = budget.on_next().unwrap().on_next().unwrap().on_next().unwrap();
  assert_eq!((budget.buffered, budget.in_flight), (3, 1));

  let (budget, requested) = budget.on_dequeue().unwrap();
  assert_eq!(requested, 0);
  let (budget, requested) = budget.on_dequeue().unwrap();
  assert_eq!(requested, 2);
  assert_eq!((budget.buffered, budget.in_flight), (1, 3));
  let (budget, requested) = budget.on_dequeue().unwrap();
  assert_eq!(requested, 0);
  assert_eq!((budget.buffered, budget.in_flight), (0, 3));
}

#[test]
fn maximum_input_buffer_capacity_can_be_prefetched_without_overflow() {
  let (budget, requested) = InputBufferBudget::new(u32::MAX).on_subscribe();
  assert_eq!(requested, u32::MAX);
  let budget = budget.on_next().unwrap();
  assert_eq!((budget.buffered, budget.in_flight), (1, u32::MAX - 1));

  let (budget, requested) = budget.on_dequeue().unwrap();
  assert_eq!(requested, 0);
  assert_eq!((budget.buffered, budget.in_flight), (0, u32::MAX - 1));
}

#[test]
fn completed_input_buffer_drains_without_replenishing_or_admitting_more_elements() {
  let (budget, _) = InputBufferBudget::new(4).on_subscribe();
  let mut completed = budget.on_next().unwrap().on_next().unwrap().on_next().unwrap().on_complete();
  assert!(completed.upstream_completed);
  assert_eq!(completed.on_next(), None);

  for remaining in [2, 1, 0] {
    let (next, requested) = completed.on_dequeue().unwrap();
    assert_eq!(requested, 0);
    assert_eq!(next.buffered, remaining);
    completed = next;
  }
  assert_eq!(completed.on_dequeue(), None);
}

#[test]
fn cancelling_input_buffer_discards_buffered_elements_and_rejects_arrivals() {
  let (budget, _) = InputBufferBudget::new(2).on_subscribe();
  let cancelled = budget.on_next().unwrap().on_cancel();

  assert!(cancelled.upstream_completed);
  assert_eq!(cancelled.on_dequeue(), None);
  assert_eq!(cancelled.on_next(), None);
}

#[test]
fn only_an_unbatched_input_receives_each_element_immediately() {
  for (unbatched, batch, immediate) in [(false, true, false), (true, false, true)] {
    assert_eq!(super::OutputBatchPolicy::should_batch(unbatched), batch);
    assert_eq!(super::OutputBatchPolicy::sends_immediately(unbatched), immediate);
  }
}

#[test]
fn only_an_island_subscribes_behind_the_shutdown() {
  for (subscriber, shut_down, subscribes) in [
    (super::BoundarySubscriber::Island, false, true),
    (super::BoundarySubscriber::Island, true, true),
    (super::BoundarySubscriber::Direct, false, true),
    (super::BoundarySubscriber::Direct, true, false),
  ] {
    assert_eq!(subscriber.may_subscribe(shut_down), subscribes, "{subscriber:?}, shut down: {shut_down}");
  }
}
