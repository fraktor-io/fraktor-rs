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

use super::{FilterStep, GroupStep, GroupWeight, HeldBatch, OverflowStrategyKind};

#[test]
fn an_actor_ref_source_refuses_only_the_backpressure_strategy() {
  let verdicts = [
    (OverflowStrategyKind::DropHead, true),
    (OverflowStrategyKind::DropTail, true),
    (OverflowStrategyKind::DropBuffer, true),
    (OverflowStrategyKind::Backpressure, false),
    (OverflowStrategyKind::Fail, true),
  ];
  for (strategy, accepted) in verdicts {
    assert_eq!(strategy.fits_actor_ref_source(), accepted, "{strategy:?}");
  }
}

#[test]
fn a_filter_holds_an_element_only_without_demand() {
  assert_eq!(FilterStep::on_push(true, false), FilterStep::Wait);
  assert_eq!(FilterStep::on_push(true, true), FilterStep::EmitAndPull);
  for demand in [false, true] {
    assert_eq!(FilterStep::on_push(false, demand), FilterStep::Pull);
  }
}

#[test]
fn a_filter_completes_behind_the_held_element() {
  assert_eq!(FilterStep::on_upstream_finish(true), FilterStep::Wait);
  assert_eq!(FilterStep::on_pull(true, true), FilterStep::EmitAndComplete);
  assert_eq!(FilterStep::on_upstream_finish(false), FilterStep::Complete);
  assert_eq!(FilterStep::on_pull(true, false), FilterStep::EmitAndPull);
  for finished in [false, true] {
    assert_eq!(FilterStep::on_pull(false, finished), FilterStep::Wait);
  }
}

#[test]
fn the_element_that_fills_a_batch_is_not_acknowledged() {
  for (size, held) in [(0, [true, true, true]), (1, [true, true, true]), (3, [false, false, true])] {
    let mut batch = HeldBatch::new(size);
    for (added, expected) in (1..).zip(held) {
      batch = batch.add();
      assert_eq!((batch.is_held(), batch.waiting()), (expected, added), "size {size}");
    }
    let batch = batch.store();
    assert_eq!((batch.is_held(), batch.waiting(), batch.stored()), (false, 0, 3));
  }
}

#[test]
fn a_batch_finishes_only_without_a_held_acknowledgement() {
  assert!(!HeldBatch::new(2).add().is_finished());
  assert!(HeldBatch::new(2).add().complete().is_finished());
  let full = HeldBatch::new(2).add().add().complete();
  assert!(!full.is_finished());
  assert!(full.store().is_finished());
}

#[test]
fn a_group_needs_a_positive_minimum_weight() {
  for minimum in [i64::MIN, -1, 0] {
    assert_eq!(GroupWeight::new(minimum), None, "{minimum}");
  }
  for minimum in [1, i64::MAX] {
    assert!(GroupWeight::new(minimum).is_some(), "{minimum}");
  }
}

#[test]
fn a_group_is_emitted_once_it_reaches_its_minimum_weight() {
  let empty = GroupWeight::new(3).expect("a positive minimum");
  let (light, step) = empty.add(2);
  assert_eq!(step, GroupStep::Keep);
  assert_eq!(light.add(0), (light, GroupStep::Keep));
  for weight in [1, 2, i64::MAX] {
    assert_eq!(light.add(weight), (empty, GroupStep::Emit), "{weight}");
  }
  let widest = GroupWeight::new(i64::MAX).expect("a positive minimum");
  assert_eq!(widest.add(i64::MAX - 1).1, GroupStep::Keep);
  assert_eq!(widest.add(i64::MAX), (widest, GroupStep::Emit));
}

#[test]
fn a_negative_weight_is_refused_and_changes_nothing() {
  let light = GroupWeight::new(3).expect("a positive minimum").add(1).0;
  for weight in [-1, i64::MIN] {
    assert_eq!(light.add(weight), (light, GroupStep::Refuse), "{weight}");
  }
}
