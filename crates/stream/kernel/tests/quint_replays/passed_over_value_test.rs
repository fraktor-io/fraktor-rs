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

//! Destructors that panic where a stage, or a call of the user, passes a value over and goes on with a signal (#3975).
//!
//! Pekko only drops a reference there, for example in `Ops.scala:1400-1455,1554-1575`,
//! `GraphInterpreter.scala:127,664-672`, `QueueSource.scala:191-195` and `Sinks.scala:329-357`, and the JVM runs no
//! code of the user for that. Two panics that meet end the process, so each case runs in a child process.

use std::{collections::BTreeSet, env, process::Command};

use super::{
  marked_value::{Event, Journal, Marked, Meeting, Seats, Value, VALUES},
  passed_over_messages::cancels_a_forgotten_group,
  passed_over_operators::{calls_of_a_tap, failure_of_a_map},
  passed_over_site::{reach, restarting, resuming, undecided, Deciding, Signal, Site, PLAIN},
};

const IN_CHILD: &str = "FRAKTOR_STREAM_PASSED_OVER_CHILD";

/// Runs `body` with every set of the first `count` values that panic, each time in a child process that runs the test
/// `name` alone.
fn in_child_processes(name: &str, count: usize, body: impl FnOnce(&BTreeSet<Value>)) {
  let brittle = |case: usize| {
    let values = VALUES[..count].iter().enumerate();
    BTreeSet::from_iter(values.filter(|(index, _)| case >> index & 1 == 1).map(|(_, value)| *value))
  };
  if let Some(case) = env::var_os(IN_CHILD) {
    let case: usize = case.to_str().and_then(|case| case.parse().ok()).expect("the number of a case");
    return body(&brittle(case));
  }
  let test = format!("passed_over_value_test::{name}");
  let failures = Vec::from_iter((0..1 << count).filter_map(|case| {
    let output = Command::new(env::current_exe().expect("this binary"))
      .args(["--exact", &test, "--nocapture"])
      .env(IN_CHILD, case.to_string())
      .output()
      .expect("a child process");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let passed = output.status.success() && stdout.contains("1 passed");
    (!passed).then(|| format!("{:?} panic: {}\n{stdout}{stderr}", brittle(case), output.status))
  }));
  assert!(failures.is_empty(), "{test} fails in {} cases:\n{}", failures.len(), failures.join("\n"));
}

/// Lets `site` pass its first `count` values over, of which `brittle` panic. Each is released, and `signal` follows.
fn passes_over(site: Site, deciding: Deciding, count: usize, signal: Signal, brittle: &BTreeSet<Value>) {
  let journal = Journal::default();
  let seats = Seats::new(Marked::three(brittle, Meeting::Aborts, &journal));
  let end = reach(site, deciding, &seats, &journal);
  assert_eq!(journal.events(), [], "{site:?} has released a value before");
  let heard = end();
  let (mut released, mut panicked) = (BTreeSet::new(), BTreeSet::new());
  for event in heard.events {
    if let Event::Released { value, panicked: panics, .. } = event {
      released.insert(value);
      panicked.extend(panics.then_some(value));
    }
  }
  assert_eq!(released, BTreeSet::from_iter(VALUES[..count].iter().copied()), "{site:?} releases other values");
  assert_eq!(panicked, *brittle, "{site:?}");
  assert_eq!(heard.signal, signal, "{site:?} goes on in another way: {:?}", heard.cause);
  if deciding == Deciding::Fails {
    assert_eq!(heard.cause.as_deref(), Some("the decider"), "{site:?}");
  }
}

macro_rules! passes_over {
  ($($name:ident: $site:ident, $count:expr, $signal:ident;)*) => {
    $(
      #[test]
      fn $name() {
        in_child_processes(stringify!($name), $count, |brittle| {
          passes_over(Site::$site, Deciding::Answers, $count, Signal::$signal, brittle);
        });
      }
    )*
  };
}

passes_over! {
  map_async_answers: MapAsyncAnswers, 1, Element;
  map_async_answers_later: MapAsyncAnswersLater, 1, Element;
  map_async_skips: MapAsyncSkips, 2, Demand;
  map_async_skips_later: MapAsyncSkipsLater, 2, Demand;
  map_async_skips_behind: MapAsyncSkipsBehind, 1, Element;
  map_async_refuses: MapAsyncRefuses, 1, Demand;
  unordered_answers: UnorderedAnswers, 1, Element;
  unordered_answers_later: UnorderedAnswersLater, 1, Element;
  unordered_skips: UnorderedSkips, 2, Demand;
  unordered_skips_later: UnorderedSkipsLater, 2, Demand;
  unordered_refuses: UnorderedRefuses, 1, Demand;
  partitioned_answers: PartitionedAnswers, 2, Element;
  partitioned_answers_later: PartitionedAnswersLater, 2, Element;
  partitioned_skips: PartitionedSkips, 3, Demand;
  partitioned_refuses: PartitionedRefuses, 2, Demand;
  partitioned_fails: PartitionedFails, 1, Failure;
  future_answers: FutureAnswers, 1, Element;
  future_may_answer: FutureMayAnswer, 1, Element;
  actor_gives: ActorGives, 1, Element;
  actor_leaves_out: ActorLeavesOut, 1, Element;
  actor_drains: ActorDrains, 1, Completion;
  ack_actor_gives: AckActorGives, 1, Element;
  ack_actor_drains: AckActorDrains, 1, Completion;
  ack_sink_ignores: AckSinkIgnores, 1, Demand;
  partition_leaves_out: PartitionLeavesOut, 1, Demand;
  partition_refuses: PartitionRefuses, 1, Cancellation;
  partition_unknown: PartitionUnknown, 1, Cancellation;
  group_gives: GroupGives, 1, Element;
  group_forgets: GroupForgets, 1, Demand;
  switch_leaves: SwitchLeaves, 1, Demand;
  latest_replaces: LatestReplaces, 1, Element;
  queue_fails_twice: QueueFailsTwice, 1, Answer;
  queue_source_left: QueueSourceLeft, 1, Answer;
  queue_sink_forgotten: QueueSinkForgotten, 1, Demand;
  maybe_succeeds_twice: MaybeSucceedsTwice, 1, Answer;
  maybe_fails_twice: MaybeFailsTwice, 1, Answer;
  switch_aborts_twice: SwitchAbortsTwice, 1, Answer;
  callback_gone: CallbackGone, 1, Answer;
  feedback_gone: FeedbackGone, 1, Answer;
  callback_stopped: CallbackStopped, 1, Answer;
  ungrabbed_pull: UngrabbedPull, 1, Demand;
  ungrabbed_cancel: UngrabbedCancel, 1, Cancellation;
  late_cancel: LateCancel, 1, Element;
  push_refused: PushRefused, 1, Demand;
  substream_refused: SubstreamRefused, 1, Demand;
  grab_mismatch: GrabMismatch, 1, Demand;
  grab_with: GrabWith, 1, Demand;
  actor_becomes: ActorBecomes, 1, Demand;
  actor_becomes_inside: ActorBecomesInside, 1, Demand;
  batch_skips: BatchSkips, 2, Demand;
  batch_restarts: BatchRestarts, 3, Demand;
  batch_skips_pending: BatchSkipsPending, 2, Element;
  batch_skips_last: BatchSkipsLast, 1, Completion;
  expand_skips: ExpandSkips, 1, Demand;
  expand_iterator_fails: ExpandIteratorFails, 2, Demand;
  expand_replaces: ExpandReplaces, 1, Element;
  expand_ends: ExpandEnds, 1, Demand;
  extrapolate_ends: ExtrapolateEnds, 1, Element;
  extrapolate_seed: ExtrapolateSeed, 1, Element;
  extrapolate_replaces: ExtrapolateReplaces, 1, Element;
  adjacent_restarts: AdjacentRestarts, 3, Demand;
  adjacent_skips: AdjacentSkips, 2, Demand;
  adjacent_key: AdjacentKey, 1, Demand;
  adjacent_heavy: AdjacentHeavy, 1, Element;
  stateful_restarts: StatefulRestarts, 3, Demand;
  stateful_replaces: StatefulReplaces, 1, Element;
  stateful_ends: StatefulEnds, 1, Demand;
  concat_skips: ConcatSkips, 1, Demand;
  concat_exhausted: ConcatExhausted, 1, Demand;
  aggregate_skips: AggregateSkips, 1, Demand;
  aggregate_skips_last: AggregateSkipsLast, 1, Completion;
  foreach_skips: ForeachSkips, 1, Demand;
  foreach_stops: ForeachStops, 1, Cancellation;
  substream_skips: SubstreamSkips, 1, Demand;
  tap_detached: TapDetached, 2, Element;
  iterable_skips: IterableSkips, 1, Element;
  iterable_restarts: IterableRestarts, 1, Element;
  iterator_skips: IteratorSkips, 1, Element;
  iterator_restarts: IteratorRestarts, 2, Element;
  iterator_created_again: IteratorCreatedAgain, 1, Element;
  recover_switches: RecoverSwitches, 2, Element;
  recover_ends: RecoverEnds, 1, Completion;
  recover_answers: RecoverAnswers, 1, Element;
  recover_answers_later: RecoverAnswersLater, 1, Element;
  context_skips: ContextSkips, 1, Demand;
  context_filters: ContextFilters, 2, Demand;
  context_drops: ContextDrops, 2, Demand;
  context_drops_while: ContextDropsWhile, 2, Demand;
  context_collects: ContextCollects, 1, Demand;
  context_collects_first: ContextCollectsFirst, 1, Demand;
  context_collects_while: ContextCollectsWhile, 1, Completion;
  context_repeats: ContextRepeats, 2, Demand;
  split_skips: SplitSkips, 2, Demand;
  split_fails: SplitFails, 1, Failure;
  split_refuses: SplitRefuses, 1, Failure;
  split_left: SplitLeft, 1, Demand;
  split_left_at_end: SplitLeftAtEnd, 1, Demand;
  split_leaves: SplitLeaves, 1, Demand;
  map_skips: MapSkips, 1, Demand;
  collect_skips: CollectSkips, 1, Demand;
  scan_skips: ScanSkips, 1, Demand;
  zip_with_skips: ZipWithSkips, 1, Demand;
  zip_with_n_skips: ZipWithNSkips, 1, Demand;
  scan_async_refuses: ScanAsyncRefuses, 1, Demand;
  scan_async_skips: ScanAsyncSkips, 1, Demand;
  filter_skips: FilterSkips, 2, Demand;
  take_while_skips: TakeWhileSkips, 2, Demand;
  limit_weighted_skips: LimitWeightedSkips, 2, Demand;
  log_skips: LogSkips, 2, Demand;
  log_with_marker_skips: LogWithMarkerSkips, 2, Demand;
  do_on_first_skips: DoOnFirstSkips, 2, Demand;
  do_on_first_restarts: DoOnFirstRestarts, 2, Demand;
  throttle_skips: ThrottleSkips, 2, Demand;
  group_skips: GroupSkips, 2, Demand;
  junction_skips: JunctionSkips, 2, Demand;
  iterator_ends: IteratorEnds, 1, Completion;
  resource_skips: ResourceSkips, 1, Element;
  resource_restarts: ResourceRestarts, 1, Element;
  filter_leaves_out: FilterLeavesOut, 1, Demand;
  take_while_ends: TakeWhileEnds, 1, Completion;
  limit_weighted_ends: LimitWeightedEnds, 1, Failure;
}

#[cfg(feature = "blocking-api")]
passes_over! {
  ask_mismatch: AskMismatch, 1, Failure;
  ask_skips: AskSkips, 1, Demand;
}

macro_rules! ends_undecided {
  ($($name:ident: $site:ident, $count:expr, $signal:ident;)*) => {
    /// A decider that throws leaves the handler, and its exception fails the stage in place of the error
    /// (`Ops.scala:75-80`, `GraphInterpreter.scala:454-472`).
    mod undecided {
      use super::{in_child_processes, passes_over, Deciding, Signal, Site};

      $(
        #[test]
        fn $name() {
          in_child_processes(concat!("undecided::", stringify!($name)), $count, |brittle| {
            passes_over(Site::$site, Deciding::Fails, $count, Signal::$signal, brittle);
          });
        }
      )*

      #[cfg(feature = "blocking-api")]
      #[test]
      fn ask_skips() {
        in_child_processes("undecided::ask_skips", 1, |brittle| {
          passes_over(Site::AskSkips, Deciding::Fails, 1, Signal::Failure, brittle);
        });
      }
    }
  };
}

ends_undecided! {
  map_async_skips: MapAsyncSkips, 2, Failure;
  map_async_skips_later: MapAsyncSkipsLater, 2, Failure;
  map_async_refuses: MapAsyncRefuses, 1, Failure;
  unordered_skips: UnorderedSkips, 2, Failure;
  unordered_skips_later: UnorderedSkipsLater, 2, Failure;
  unordered_refuses: UnorderedRefuses, 1, Failure;
  partitioned_skips: PartitionedSkips, 3, Failure;
  partitioned_refuses: PartitionedRefuses, 2, Failure;
  batch_skips: BatchSkips, 2, Failure;
  batch_restarts: BatchRestarts, 3, Failure;
  batch_skips_pending: BatchSkipsPending, 2, Failure;
  batch_skips_last: BatchSkipsLast, 1, Failure;
  expand_skips: ExpandSkips, 1, Failure;
  expand_iterator_fails: ExpandIteratorFails, 2, Failure;
  adjacent_restarts: AdjacentRestarts, 3, Failure;
  adjacent_skips: AdjacentSkips, 2, Failure;
  stateful_restarts: StatefulRestarts, 3, Failure;
  concat_skips: ConcatSkips, 1, Failure;
  aggregate_skips: AggregateSkips, 1, Failure;
  aggregate_skips_last: AggregateSkipsLast, 1, Failure;
  foreach_skips: ForeachSkips, 1, Cancellation;
  iterable_skips: IterableSkips, 1, Failure;
  iterable_restarts: IterableRestarts, 1, Failure;
  iterator_skips: IteratorSkips, 1, Failure;
  iterator_restarts: IteratorRestarts, 2, Failure;
  iterator_created_again: IteratorCreatedAgain, 1, Failure;
  context_skips: ContextSkips, 1, Failure;
  split_skips: SplitSkips, 2, Failure;
  split_leaves: SplitLeaves, 1, Failure;
  map_skips: MapSkips, 1, Failure;
  collect_skips: CollectSkips, 1, Failure;
  scan_skips: ScanSkips, 1, Failure;
  zip_with_skips: ZipWithSkips, 1, Failure;
  zip_with_n_skips: ZipWithNSkips, 1, Failure;
  scan_async_refuses: ScanAsyncRefuses, 1, Failure;
  scan_async_skips: ScanAsyncSkips, 1, Failure;
  filter_skips: FilterSkips, 2, Failure;
  take_while_skips: TakeWhileSkips, 2, Failure;
  limit_weighted_skips: LimitWeightedSkips, 2, Failure;
  log_skips: LogSkips, 2, Failure;
  log_with_marker_skips: LogWithMarkerSkips, 2, Failure;
  do_on_first_skips: DoOnFirstSkips, 2, Failure;
  do_on_first_restarts: DoOnFirstRestarts, 2, Failure;
  throttle_skips: ThrottleSkips, 2, Failure;
  group_skips: GroupSkips, 2, Failure;
  junction_skips: JunctionSkips, 2, Failure;
  iterator_ends: IteratorEnds, 1, Failure;
  resource_skips: ResourceSkips, 1, Failure;
  resource_restarts: ResourceRestarts, 1, Failure;
}

/// `groupBy` goes on for the other consumers when that exception fails the consumer of one substream
/// (`StreamOfStreams.scala:560-566`).
#[test]
fn substream_releases_its_error_when_its_decider_panics() {
  in_child_processes("substream_releases_its_error_when_its_decider_panics", 1, |brittle| {
    releases_its_error(brittle, |seats, journal| {
      reach(Site::SubstreamSkips, Deciding::Fails, seats, journal)();
    });
  });
}

macro_rules! passes_over_when_restarted {
  ($($name:ident: $site:ident, $count:expr;)*) => {
    /// `Restart` asks for the next element too (`Ops.scala:77-80`).
    mod restarted {
      use super::{in_child_processes, passes_over, Deciding, Signal, Site};

      $(
        #[test]
        fn $name() {
          in_child_processes(concat!("restarted::", stringify!($name)), $count, |brittle| {
            passes_over(Site::$site, Deciding::Restarts, $count, Signal::Demand, brittle);
          });
        }
      )*
    }
  };
}

passes_over_when_restarted! {
  map: MapSkips, 1;
  collect: CollectSkips, 1;
  zip_with: ZipWithSkips, 1;
  zip_with_n: ZipWithNSkips, 1;
  scan_async_refuses: ScanAsyncRefuses, 1;
  scan_async: ScanAsyncSkips, 1;
  filter: FilterSkips, 2;
  take_while: TakeWhileSkips, 2;
  limit_weighted: LimitWeightedSkips, 2;
  log: LogSkips, 2;
  log_with_marker: LogWithMarkerSkips, 2;
  do_on_first: DoOnFirstSkips, 2;
  throttle: ThrottleSkips, 2;
  group_by: GroupSkips, 2;
  partition: JunctionSkips, 2;
}

/// The function of `wireTap` runs in `map`, which goes on after an error that is resumed or restarted
/// (`Flow.scala:1139-1140`, `Ops.scala:72-82`).
#[test]
fn tap_is_called_again_behind_its_error() {
  in_child_processes("tap_is_called_again_behind_its_error", 1, |brittle| {
    for (attributes, throws) in [(resuming(), true), (restarting(), true), (resuming(), false), (restarting(), false)] {
      let calls = releases_its_error(brittle, |seats, journal| calls_of_a_tap(seats, journal, attributes, throws));
      assert_eq!(calls, [0, PLAIN]);
    }
  });
}

/// A decider that throws ends `map` with its own exception, which leaves `onPush` (`Ops.scala:75-80`). The tap is gone
/// then, and the stream goes on.
#[test]
fn tap_ends_with_the_panic_of_its_decider() {
  in_child_processes("tap_ends_with_the_panic_of_its_decider", 1, |brittle| {
    for throws in [true, false] {
      let calls = releases_its_error(brittle, |seats, journal| calls_of_a_tap(seats, journal, undecided(), throws));
      assert_eq!(calls, [0]);
    }
  });
}

/// The downstream of `map` hears of that exception (`Ops.scala:75-80`, `GraphInterpreter.scala:454-472`).
#[test]
fn map_fails_with_the_panic_of_its_decider() {
  in_child_processes("map_fails_with_the_panic_of_its_decider", 1, |brittle| {
    for throws in [true, false] {
      let failure = releases_its_error(brittle, |seats, journal| failure_of_a_map(seats, journal, undecided(), throws));
      assert_eq!(failure.as_deref(), Some("the decider"));
    }
  });
}

/// Runs `stream`, which releases the first value alone and once.
fn releases_its_error<R>(brittle: &BTreeSet<Value>, stream: impl FnOnce(&Seats, &Journal) -> R) -> R {
  let journal = Journal::default();
  let seats = Seats::new(Marked::three(brittle, Meeting::Aborts, &journal));
  let heard = stream(&seats, &journal);
  let released = Event::Released { value: Value::First, panicked: !brittle.is_empty(), met: false };
  assert_eq!(journal.events(), [released]);
  heard
}

/// `closedSubstreams.add` of a key that is there already keeps the old one (`StreamOfStreams.scala:529-535`).
#[test]
fn group_by_clones_no_key_that_it_has_retired() {
  let journal = Journal::default();
  let seats = Seats::new(Marked::three(&BTreeSet::from([Value::First]), Meeting::Counted, &journal));
  assert_eq!(cancels_a_forgotten_group(&seats, &journal).signal, Signal::Demand);
}
