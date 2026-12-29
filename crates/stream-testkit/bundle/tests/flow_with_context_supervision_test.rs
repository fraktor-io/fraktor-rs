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

//! Supervision of the callbacks of the `FlowWithContext` operators: each follows the decider that
//! the flow inherits, as the stages that Pekko's `FlowWithContextOps` delegates to do
//! (`Ops.scala:148-268,855-885`, `CollectFirst.scala:48-71`,
//! `CollectWhile.scala:48-69`, `DropRepeated.scala:42-72`, `MapConcat.scala:53-80`).

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{attributes::Attributes, error::StreamError, supervision::SupervisionDecider},
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeProbe, AsyncTimeSignal};

type Pairs = FlowWithContext<(i32, &'static str), i32, &'static str>;

const CONTEXTS: [&str; 4] = ["one", "two", "three", "four"];

fn boom(element: i32) -> i32 {
  assert_ne!(element, 2, "boom");
  element
}

/// The operators whose callback panics on 2 and otherwise lets every element pass.
fn failing_on_two() -> [(&'static str, Pairs); 9] {
  let flow = Pairs::identity;
  [
    ("filter", flow().filter(|x| boom(*x) > 0)),
    ("filterNot", flow().filter_not(|x| boom(*x) < 0)),
    ("collect", flow().collect(|x| Some(boom(x)))),
    ("collectWhile", flow().collect_while(|x| Some(boom(x)))),
    ("takeWhile", flow().take_while(|x| boom(*x) > 0, false)),
    ("takeUntil", flow().take_until(|x| boom(*x) < 0)),
    ("dropRepeated", flow().drop_repeated_with(|_, x| boom(*x) < 0)),
    ("limitWeighted", flow().limit_weighted(10, |x| u64::from(boom(*x) > 0))),
    ("mapConcat", flow().map_concat(|x| [boom(x)])),
  ]
}

/// Sends `elements`, each with its context, through `flow` under `decider`.
fn supervised(
  flow: Pairs,
  decider: SupervisionDecider,
  elements: &[i32],
) -> AsyncTimeProbe<(i32, &'static str), (i32, &'static str)> {
  let flow = flow.as_flow().add_attributes(Attributes::supervision_strategy(decider));
  let pairs = elements.iter().copied().zip(CONTEXTS).map(Ok).collect();
  let mut probe = AsyncTimeProbe::from_elements_via(pairs, &flow);
  probe.request(10);
  probe
}

/// Reads all elements of `probe` until its stream completes.
fn elements_of(mut probe: AsyncTimeProbe<(i32, &'static str), (i32, &'static str)>) -> Vec<(i32, &'static str)> {
  let mut elements = Vec::new();
  loop {
    match probe.next_signal() {
      | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
      | Some(AsyncTimeSignal::Complete) => return elements,
      | other => panic!("expected an element or completion after {elements:?}, got {other:?}"),
    }
  }
}

#[test]
fn resume_and_restart_drop_only_the_failed_element_and_its_context() {
  for decider in [SupervisionDecider::resuming, SupervisionDecider::restarting] {
    for (operator, flow) in failing_on_two() {
      let probe = supervised(flow, decider(), &[1, 2, 3]);
      assert_eq!(elements_of(probe), [(1, "one"), (3, "three")], "{operator}");
    }
  }
}

#[test]
fn stop_fails_the_stream_with_the_panic_of_the_callback() {
  for (operator, flow) in failing_on_two() {
    let mut probe = supervised(flow, SupervisionDecider::stopping(), &[1, 2, 3]);
    let error = probe.expect_next((1, "one")).expect_error();
    assert!(error.to_string().contains("boom"), "{operator}: {error}");
  }
}

#[test]
fn a_failure_on_the_last_element_still_completes_the_stream() {
  for (operator, flow) in failing_on_two() {
    let probe = supervised(flow, SupervisionDecider::resuming(), &[1, 2]);
    assert_eq!(elements_of(probe), [(1, "one")], "{operator}");
  }
}

#[test]
fn collect_first_goes_on_to_the_next_element_after_a_failure() {
  let flow = Pairs::identity().collect_first(|x| Some(boom(x)));
  supervised(flow, SupervisionDecider::resuming(), &[2, 3]).expect_next((3, "two")).expect_complete();
}

#[test]
fn drop_while_goes_on_dropping_after_a_failure() {
  for decider in [SupervisionDecider::resuming, SupervisionDecider::restarting] {
    let flow = Pairs::identity().drop_while(|x| boom(*x) < 3);
    supervised(flow, decider(), &[1, 2, 1, 3]).expect_next((3, "four")).expect_complete();
  }
}

#[test]
fn limit_weighted_forgets_the_spent_budget_only_on_restart() {
  let flow = || Pairs::identity().limit_weighted(1, |x| u64::from(boom(*x) > 0));
  let mut resumed = supervised(flow(), SupervisionDecider::resuming(), &[1, 2, 3]);
  assert_eq!(resumed.expect_next((1, "one")).expect_error().to_string(), "limit of 1 reached");
  supervised(flow(), SupervisionDecider::restarting(), &[1, 2, 3])
    .expect_next_n([(1, "one"), (3, "three")])
    .expect_complete();
}

#[test]
fn the_decider_is_not_asked_about_a_reached_limit() {
  let mut probe = supervised(Pairs::identity().limit(1), SupervisionDecider::resuming(), &[1, 3]);
  assert_eq!(probe.expect_next((1, "one")).expect_error().to_string(), "limit of 1 reached");
}

#[test]
fn drop_repeated_forgets_the_last_element_only_on_restart() {
  let flow = || Pairs::identity().drop_repeated_with(|last, x| *last == boom(*x));
  supervised(flow(), SupervisionDecider::resuming(), &[1, 2, 1]).expect_next((1, "one")).expect_complete();
  supervised(flow(), SupervisionDecider::restarting(), &[1, 2, 1])
    .expect_next_n([(1, "one"), (1, "three")])
    .expect_complete();
}

/// Pekko stores each compared element, a dropped one too (`DropRepeated.scala:47-52`). The predicate is
/// not transitive, so the last emitted element would let the 3 pass.
#[test]
fn drop_repeated_compares_with_the_previous_element_and_not_the_last_emitted_one() {
  for decider in [SupervisionDecider::stopping, SupervisionDecider::resuming] {
    let flow = Pairs::identity().drop_repeated_with(|previous, x| x - previous <= 1);
    assert_eq!(elements_of(supervised(flow, decider(), &[1, 2, 3, 4])), [(1, "one")]);
  }
}

#[test]
fn map_concat_leaves_a_failed_expansion_for_the_next_element() {
  let flow = || Pairs::identity().map_concat(|x| (x..x + 2).map(boom));
  supervised(flow(), SupervisionDecider::resuming(), &[1, 3])
    .expect_next_n([(1, "one"), (3, "two"), (4, "two")])
    .expect_complete();
  // The upstream has completed when the expansion fails on demand.
  supervised(flow(), SupervisionDecider::resuming(), &[1]).expect_next((1, "one")).expect_complete();
  let mut stopped = supervised(flow(), SupervisionDecider::stopping(), &[1]);
  let error: StreamError = stopped.expect_next((1, "one")).expect_error();
  assert!(error.to_string().contains("boom"), "{error}");
}

/// Pekko keeps the failed iterator, so `onUpstreamFinish` finds a value in it and does not complete,
/// and the demand that met the failure has gone to upstream (`MapConcat.scala:70-82`).
#[test]
fn map_concat_does_not_complete_while_the_failed_expansion_has_a_value() {
  for decider in [SupervisionDecider::resuming, SupervisionDecider::restarting] {
    let flow = Pairs::identity().map_concat(|x| (x..x + 3).map(boom)).as_flow();
    let mut probe = AsyncTimeProbe::<(i32, &str), (i32, &str)>::manual_via(
      16,
      &flow.add_attributes(Attributes::supervision_strategy(decider())),
    );
    probe.request(1);
    probe.send_next((1, "one")).expect_next((1, "one"));
    probe.request(1);
    probe.send_complete();
    let signal = probe.next_signal_within(Duration::ZERO);
    assert!(signal.is_none(), "neither an element nor the completion arrives: {signal:?}");
  }
}
