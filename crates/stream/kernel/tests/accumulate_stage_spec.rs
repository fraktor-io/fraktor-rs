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

//! Accumulator ownership, demand, supervision and cleanup on a running graph.

extern crate fraktor_actor;

mod quint_replays {
  mod accumulator_probe;
  mod flow_bench;

  pub(super) use accumulator_probe::{Probe, IN};
}

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, dsl::Flow, error::StreamError, graph_ops::GraphFlow, operators::AccumulateStage,
  stage::CancellationStrategy, supervision::SupervisionDecider,
};
use quint_replays::{Probe, IN};
use std::io;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};
use std::time::Duration;

fn materialize<I: Send + 'static, O: Send + 'static>(
  stage: &AccumulateStage<I, O>,
  decider: SupervisionDecider,
  auto_pull: bool,
) -> Probe<I, O> {
  let operator = Flow::from_graph(GraphFlow::from_flow_stage(stage.clone()))
    .add_attributes(Attributes::supervision_strategy(decider));
  let mut probe = Probe::new(&operator, auto_pull);
  if probe.signals.lock().unwrap().error.is_none() {
    probe.request();
  }
  probe
}

#[test]
fn empty_upstream_waits_for_demand_before_scan_seed_or_fold_result() {
  for stage in [AccumulateStage::scan(0, update), AccumulateStage::fold(0, update)] {
    let mut probe: Probe<i32, i32> = Probe::new(&Flow::from_graph(GraphFlow::from_flow_stage(stage)), true);
    probe.finish();
    assert!(!probe.signals.lock().unwrap().completed);
    assert!(probe.signals.lock().unwrap().values.is_empty());
    probe.request();
    let signals = probe.signals.lock().unwrap();
    assert_eq!(signals.values, [0]);
    assert!(signals.completed);
  }
}

fn update(sum: &mut i32, n: i32) {
  *sum += n;
}

fn tracked_map(closed: Arc<Mutex<Vec<i32>>>) -> AccumulateStage<i32, i32> {
  AccumulateStage::stateful_map(
    || 0,
    |sum, n| {
      assert_ne!(n, -1, "update failed");
      *sum += n;
      *sum
    },
    move |sum| {
      closed.lock().unwrap().push(sum);
      Some(-sum)
    },
  )
}

#[test]
fn simultaneous_materializations_close_independent_states_once_on_cancel_and_finish() {
  let closed = Arc::new(Mutex::new(vec![]));
  let stage = tracked_map(closed.clone());
  let mut first = materialize(&stage, SupervisionDecider::stopping(), true);
  let mut second = materialize(&stage, SupervisionDecider::stopping(), true);
  first.push(2);
  second.push(7);
  first.graph.with_stage_context(first.sink, |cx| cx.cancel(IN, None)).unwrap();
  first.graph.execute(100);
  assert!(first.graph.port_state(0).in_closed);
  assert_eq!(first.signals.lock().unwrap().values, [2]);
  assert_eq!(*closed.lock().unwrap(), [2]);
  second.finish();
  assert_eq!(second.signals.lock().unwrap().values, [7, -7]);
  assert!(second.signals.lock().unwrap().completed);
  drop((first, second));
  assert_eq!(*closed.lock().unwrap(), [2, 7]);
}

#[test]
fn upstream_failure_waits_for_tail_demand_or_discards_tail_on_cancel() {
  for cancel in [false, true] {
    let closed = Arc::new(Mutex::new(vec![]));
    let mut probe = materialize(&tracked_map(closed.clone()), SupervisionDecider::stopping(), false);
    probe.push(2);
    let outer = StreamError::from_message("outer failed");
    probe.fail(outer.clone());
    assert_eq!(*closed.lock().unwrap(), [2]);
    assert!(probe.signals.lock().unwrap().error.is_none());
    assert_eq!(probe.signals.lock().unwrap().values, [2]);
    if cancel {
      probe.graph.with_stage_context(probe.sink, |cx| cx.cancel(IN, None)).unwrap();
    } else {
      probe.request();
    }
    probe.graph.execute(100);
    let signals = probe.signals.lock().unwrap();
    if cancel {
      assert_eq!(signals.values, [2]);
      assert!(!signals.completed && signals.error.is_none());
    } else {
      assert_eq!(signals.values, [2, -2]);
      assert!(signals.failure.as_ref().is_some_and(|error| error.same_instance(&outer)), "{:?}", signals.failure);
    }
    assert_eq!(*closed.lock().unwrap(), [2]);
  }
}

#[test]
fn failed_update_resumes_with_old_state_or_closes_it_before_restart() {
  for restart in [false, true] {
    let closed = Arc::new(Mutex::new(vec![]));
    let decider = if restart { SupervisionDecider::restarting() } else { SupervisionDecider::resuming() };
    let mut probe = materialize(&tracked_map(closed.clone()), decider, true);
    probe.push(2);
    probe.push(-1);
    assert_eq!(closed.lock().unwrap().len(), usize::from(restart));
    assert!(probe.pulled());
    probe.push(3);
    probe.finish();
    let signals = probe.signals.lock().unwrap();
    assert!(signals.completed);
    if restart {
      assert_eq!(signals.values, [2, -2, 3, -3]);
      assert_eq!(*closed.lock().unwrap(), [2, 3]);
    } else {
      assert_eq!(signals.values, [2, 5, -5]);
      assert_eq!(*closed.lock().unwrap(), [5]);
    }
  }
}

#[test]
fn stopping_on_update_failure_emits_tail_and_cancels_input() {
  let closed = Arc::new(Mutex::new(vec![]));
  let mut probe = materialize(&tracked_map(closed.clone()), SupervisionDecider::stopping(), true);
  probe.push(2);
  probe.push(-1);
  assert!(probe.graph.port_state(0).in_closed);
  let signals = probe.signals.lock().unwrap();
  assert!(signals.error.is_some());
  assert_eq!(signals.values, [2, -2]);
  assert_eq!(*closed.lock().unwrap(), [2]);
}

#[test]
fn dropping_a_running_materialization_closes_its_last_state_once() {
  let closed = Arc::new(Mutex::new(vec![]));
  let mut probe = materialize(&tracked_map(closed.clone()), SupervisionDecider::stopping(), false);
  probe.push(2);
  drop(probe.graph);
  assert_eq!(*closed.lock().unwrap(), [2]);
  assert_eq!(probe.signals.lock().unwrap().values, [2]);
}

#[test]
fn restarted_scan_emits_a_new_seed_and_restarted_fold_discards_prior_inputs() {
  let add = |sum: &mut i32, n: i32| {
    assert_ne!(n, -1, "update failed");
    *sum += n;
  };
  for (stage, expected) in [
    (AccumulateStage::scan(10, add), vec![10, 12, 10, 13]),
    (AccumulateStage::fold(10, add), vec![13]),
    (AccumulateStage::reduce(add), vec![3]),
  ] {
    let mut probe = materialize(&stage, SupervisionDecider::restarting(), true);
    for input in [2, -1, 3] {
      probe.push(input);
    }
    probe.finish();
    let signals = probe.signals.lock().unwrap();
    assert_eq!(signals.values, expected);
    assert!(signals.completed);
  }
}

#[derive(Default)]
struct Counted {
  items: Vec<i32>,
  clones: Arc<AtomicUsize>,
}

impl Clone for Counted {
  fn clone(&self) -> Self {
    self.clones.fetch_add(1, Ordering::Relaxed);
    Self { items: self.items.clone(), clones: self.clones.clone() }
  }
}

#[test]
fn folds_clone_only_the_seed() {
  for early in [false, true] {
    let seed = Counted::default();
    let clones = seed.clones.clone();
    let append = |v: &mut Counted, n| v.items.push(n);
    let stage = if early {
      AccumulateStage::fold_while(seed, |v| v.items.len() < 3, append)
    } else {
      AccumulateStage::fold(seed, append)
    };
    let mut p = materialize(&stage, SupervisionDecider::stopping(), true);
    for n in 1..=3 {
      p.push(n);
    }
    if !early {
      p.finish();
    }
    let signals = p.signals.lock().unwrap();
    assert!(signals.completed);
    assert_eq!(signals.values[0].items, [1, 2, 3]);
    assert_eq!(clones.load(Ordering::Relaxed), 1);
  }
}

#[test]
fn scan_clones_each_snapshot_once_including_the_new_seed_on_restart() {
  let seed = Counted::default();
  let clones = seed.clones.clone();
  let stage = AccumulateStage::try_scan(seed, |v, n| {
    v.items.push(n);
    if n == 0 {
      Err(io::Error::other("zero"))
    } else {
      Ok(())
    }
  });
  let mut p = materialize(&stage, SupervisionDecider::restarting(), true);
  assert_eq!(clones.load(Ordering::Relaxed), 2);
  for (n, count) in [(1, 3), (2, 4), (0, 6), (3, 7)] {
    p.push(n);
    assert_eq!(clones.load(Ordering::Relaxed), count);
  }
  p.finish();
  let signals = p.signals.lock().unwrap();
  assert_eq!(
    signals.values.iter().map(|s| s.items.as_slice()).collect::<Vec<_>>(),
    [&[][..], &[1], &[1, 2], &[], &[3]]
  );
}

#[test]
fn reduce_and_stateful_map_need_no_clone() {
  struct Bag(Vec<i32>);
  let reduce = AccumulateStage::reduce(|a: &mut Bag, b: Bag| a.0.extend(b.0));
  let mut p = materialize(&reduce, SupervisionDecider::stopping(), true);
  p.push(Bag(vec![1]));
  p.push(Bag(vec![2]));
  p.finish();
  assert_eq!(p.signals.lock().unwrap().values[0].0, [1, 2]);
  let map = AccumulateStage::stateful_map(
    || Bag(vec![]),
    |a, n| {
      a.0.push(n);
      a.0.len()
    },
    |_| None,
  );
  let mut p = materialize(&map, SupervisionDecider::stopping(), true);
  p.push(1);
  p.push(2);
  p.finish();
  assert_eq!(p.signals.lock().unwrap().values, [1, 2]);
}

fn add_checked(a: &mut i32, n: i32) -> Result<(), io::Error> {
  if n < 0 {
    return Err(io::Error::other("negative"));
  }
  *a += n;
  if n == 9 {
    return Err(io::Error::other("after update"));
  }
  Ok(())
}

#[test]
fn supervised_updates_keep_partial_mutations_only_on_resume() {
  for bad in [-1, 9] {
    let kept = if bad < 0 { 2 } else { 11 };
    for (stage, resumed, restarted, stopped) in [
      (AccumulateStage::try_fold(10, add_checked), vec![13 + kept], vec![13], vec![]),
      (AccumulateStage::try_fold_while(10, |_| Ok(true), add_checked), vec![13 + kept], vec![13], vec![]),
      (AccumulateStage::try_reduce(add_checked), vec![3 + kept], vec![3], vec![]),
      (AccumulateStage::try_scan(10, add_checked), vec![10, 12, 13 + kept], vec![10, 12, 10, 13], vec![10, 12]),
      (
        AccumulateStage::try_stateful_map(
          || Ok(0),
          |a, n| {
            add_checked(a, n)?;
            Ok(*a)
          },
          |a| Ok::<_, io::Error>(Some(-a)),
        ),
        vec![2, 3 + kept, -3 - kept],
        vec![2, -kept, 3, -3],
        vec![2, -kept],
      ),
    ] {
      for (strategy, expected, stop) in [
        (SupervisionDecider::stopping(), stopped, true),
        (SupervisionDecider::resuming(), resumed, false),
        (SupervisionDecider::restarting(), restarted, false),
      ] {
        let mut p = materialize(&stage, strategy, true);
        p.push(2);
        p.push(bad);
        if !stop {
          p.push(3);
          p.finish();
        }
        let signals = p.signals.lock().unwrap();
        assert_eq!(signals.values, expected);
        assert_eq!(signals.completed, !stop);
        assert_eq!(signals.error.is_some(), stop);
      }
    }
  }
}

#[test]
fn restarted_reduce_fails_without_another_seed() {
  let mut p = materialize(&AccumulateStage::try_reduce(add_checked), SupervisionDecider::restarting(), true);
  p.push(1);
  p.push(9);
  p.finish();
  assert!(p.signals.lock().unwrap().error.as_ref().unwrap().contains("reduce over empty stream"));
}

#[test]
fn fold_predicate_sees_the_update_before_its_error_is_supervised() {
  let stage = AccumulateStage::try_fold_while(
    0,
    |a| if *a == 2 { Err(io::Error::other("predicate")) } else { Ok(true) },
    add_checked,
  );
  for (strategy, expected) in [(SupervisionDecider::resuming(), 5), (SupervisionDecider::restarting(), 3)] {
    let mut p = materialize(&stage, strategy, true);
    p.push(2);
    p.push(3);
    p.finish();
    assert_eq!(p.signals.lock().unwrap().values, [expected]);
  }
}

#[test]
fn failed_create_or_close_never_closes_a_state_twice() {
  for (fail_at, restart, reason, count) in
    [(0, true, "create", 0), (1, true, "create", 1), (2, true, "close", 1), (2, false, "close", 1)]
  {
    let created = AtomicUsize::new(0);
    let closed = Arc::new(AtomicUsize::new(0));
    let calls = closed.clone();
    let stage = AccumulateStage::try_stateful_map(
      move || {
        if created.fetch_add(1, Ordering::Relaxed) == fail_at {
          Err(io::Error::other("create"))
        } else {
          Ok(0)
        }
      },
      |a, n| {
        add_checked(a, n)?;
        Ok(*a)
      },
      move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        if fail_at == 2 {
          Err(io::Error::other("close"))
        } else {
          Ok(None)
        }
      },
    );
    let mut p = materialize(
      &stage,
      if restart { SupervisionDecider::restarting() } else { SupervisionDecider::stopping() },
      true,
    );
    if fail_at > 0 {
      p.push(-1);
    }
    assert!(p.signals.lock().unwrap().error.as_ref().unwrap().contains(reason));
    drop(p);
    assert_eq!(closed.load(Ordering::Relaxed), count);
  }
}

#[test]
fn restart_waits_for_fresh_demand_after_emitting_the_scan_seed() {
  let stage = AccumulateStage::try_scan(10, add_checked);
  let mut p = materialize(&stage, SupervisionDecider::restarting(), false);
  assert!(!p.pulled());
  p.request();
  p.push(9);
  assert_eq!(p.signals.lock().unwrap().values, [10, 10]);
  assert!(!p.pulled());
  p.request();
  assert!(p.pulled());
  p.push(2);
  assert_eq!(p.signals.lock().unwrap().values, [10, 10, 12]);
}

#[test]
fn failed_close_on_completion_is_terminal_even_with_resume() {
  let closed = Arc::new(AtomicUsize::new(0));
  let calls = closed.clone();
  let stage = AccumulateStage::try_stateful_map(
    || Ok(0),
    |sum, n| {
      add_checked(sum, n)?;
      Ok(*sum)
    },
    move |_| {
      calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("failed close"))
    },
  );
  let mut p = materialize(&stage, SupervisionDecider::resuming(), true);
  p.push(2);
  p.finish();
  assert_eq!(p.signals.lock().unwrap().values, [2]);
  assert!(p.signals.lock().unwrap().error.as_ref().unwrap().contains("failed close"));
  drop(p);
  assert_eq!(closed.load(Ordering::Relaxed), 1);
}

/// A stage whose states give -1 when they close, and whose second state cannot be created.
fn map_without_a_second_state(closed: Arc<AtomicUsize>) -> AccumulateStage<i32, i32> {
  let created = AtomicUsize::new(0);
  AccumulateStage::try_stateful_map(
    move || if created.fetch_add(1, Ordering::Relaxed) == 0 { Ok(0) } else { Err(io::Error::other("create")) },
    |sum, n| {
      add_checked(sum, n)?;
      Ok(*sum)
    },
    move |_| {
      closed.fetch_add(1, Ordering::Relaxed);
      Ok(Some(-1))
    },
  )
}

/// `resetStateAndPull` pushes what the old state left before it calls `create` (`Ops.scala:2497-2504`), and a
/// failure behind a push does not overtake the element (`GraphInterpreter.scala:674-692,900-913`).
#[test]
fn restart_emits_the_closing_element_before_a_failed_create() {
  let closed = Arc::new(AtomicUsize::new(0));
  let mut p = materialize(&map_without_a_second_state(closed.clone()), SupervisionDecider::restarting(), true);
  p.push(2);
  p.push(-1);
  {
    let signals = p.signals.lock().unwrap();
    assert_eq!(signals.values, [2, -1]);
    assert!(signals.error.as_deref().is_some_and(|error| error.contains("create")), "{:?}", signals.error);
    assert!(signals.cancel_cause.as_deref().is_some_and(|cause| cause.contains("create")));
  }
  drop(p);
  assert_eq!(closed.load(Ordering::Relaxed), 1);
}

/// A running stage whose states leave `tail` when they close, and whose second state cannot be created if
/// `fails`. Its cancel waits for a timer that nobody fires, so its upstream still gets a demand from before a
/// failure (`GraphStage.scala:775-789`, `GraphInterpreter.scala:472-484`).
fn restarting_map(tail: Option<i32>, fails: bool) -> Probe<i32, i32> {
  let created = AtomicUsize::new(0);
  let stage = AccumulateStage::try_stateful_map(
    move || {
      let number = created.fetch_add(1, Ordering::Relaxed);
      if fails && number == 1 {
        Err(io::Error::other("create"))
      } else {
        Ok(100 * i32::try_from(number).unwrap())
      }
    },
    |sum, n| {
      add_checked(sum, n)?;
      Ok(*sum)
    },
    move |_| Ok(tail),
  );
  let late_cancel = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::FailStage);
  let operator = Flow::from_graph(GraphFlow::from_flow_stage(stage)).add_attributes(
    Attributes::supervision_strategy(SupervisionDecider::restarting())
      .and(&Attributes::cancellation_strategy(late_cancel)),
  );
  let mut probe = Probe::new(&operator, false);
  probe.request();
  probe
}

/// Without a closing element `resetStateAndPull` pulls before it calls `create` (`Ops.scala:2497-2505`), so the
/// upstream gets the demand also when `create` throws.
#[test]
fn restart_asks_the_upstream_before_a_failed_create() {
  let mut p = restarting_map(None, true);
  p.push(-1);
  assert!(p.signals.lock().unwrap().error.as_deref().is_some_and(|error| error.contains("create")));
  assert!(p.pulled(), "the demand of the restart stands before `create`");
}

/// A closing element takes the place of the pull (`Ops.scala:2500`), so a `create` that throws leaves no demand.
#[test]
fn restart_with_a_closing_element_asks_the_upstream_only_for_a_new_demand() {
  let mut failed = restarting_map(Some(-7), true);
  failed.push(-1);
  assert_eq!(failed.signals.lock().unwrap().values, [-7]);
  assert!(failed.signals.lock().unwrap().error.as_deref().is_some_and(|error| error.contains("create")));
  assert!(!failed.pulled());

  let mut restarted = restarting_map(Some(-7), false);
  restarted.push(-1);
  assert!(!restarted.pulled());
  restarted.request();
  restarted.push(3);
  assert_eq!(restarted.signals.lock().unwrap().values, [-7, 103]);
}

/// The demand of the restart is the only one, and the new state maps the element that it brings.
#[test]
fn restart_without_a_closing_element_asks_the_upstream_once() {
  let mut p = restarting_map(None, false);
  p.push(-1);
  assert!(p.pulled());
  p.push(3);
  assert!(!p.pulled());
  let signals = p.signals.lock().unwrap();
  assert_eq!(signals.values, [103]);
  assert!(signals.error.is_none(), "{:?}", signals.error);
}

/// `onDownstreamFinish` closes the state before it cancels, so a failure of the closing function is what
/// reaches the upstream (`Ops.scala:2491-2495`).
#[test]
fn failed_close_on_cancel_reaches_the_upstream() {
  let closed = Arc::new(AtomicUsize::new(0));
  let calls = closed.clone();
  let stage = AccumulateStage::try_stateful_map(
    || Ok(0),
    |sum, n: i32| {
      *sum += n;
      Ok(*sum)
    },
    move |_| {
      calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("failed close"))
    },
  );
  let mut p = materialize(&stage, SupervisionDecider::stopping(), false);
  p.push(2);
  p.graph.with_stage_context(p.sink, |cx| cx.cancel(IN, None)).unwrap();
  p.graph.execute(100);
  let cause = p.signals.lock().unwrap().cancel_cause.clone();
  assert!(cause.as_deref().is_some_and(|cause| cause.contains("failed close")), "{cause:?}");
  drop(p);
  assert_eq!(closed.load(Ordering::Relaxed), 1);
}
