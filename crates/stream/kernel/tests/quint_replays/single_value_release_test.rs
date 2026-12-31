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

//! Destructors that panic while a stage lets go of a single value, or of the values that it
//! collects (#3935).
//!
//! Pekko clears a reference there, and the JVM runs no code of the user for that
//! (`Sinks.scala:249-267`, `GraphStages.scala:95-130`, `Graph.scala:883-970`). In Rust the
//! destructor runs in the handler of the stage. A panic must not take the place of the signal that
//! comes next, and two panics that meet end the process.

use std::collections::{BTreeSet, VecDeque};

use fraktor_stream_kernel::kernel::{dsl::Sink, operators::basic_sources_sinks::SinkValue, traversal::Keep};

use super::{
  brittle_value::{Brittle, Journal, Meeting, Value, PLAIN, VALUES},
  child_process,
  port_user::Act,
  releasing_junctions::run_wire_tap,
  releasing_stages::{Holder, Route},
  single_value_release_mbt_test::Signal,
  single_value_stages::{failure, Stream},
};

/// Lets every stage of `route` go of its values, with every choice of one brittle value, with none, and with all.
fn lets_go(route: Route, signal: Signal) {
  let held = route.held();
  let choices = held.iter().map(|value| BTreeSet::from([*value])).chain([BTreeSet::new(), held.clone()]);
  for brittle in choices {
    for mut holder in Holder::all(route, &brittle, Meeting::Aborts) {
      let case = format!("{} on {route:?} with {brittle:?}", holder.name);
      assert!(holder.stream.journal.record().released.is_empty(), "{case} holds its values");
      // The parent shows it when two panics end this process.
      eprintln!("{case}");
      assert_eq!(holder.let_go(), signal, "{case}");
      let record = holder.stream.journal.record();
      assert_eq!((&record.released, &record.panicked), (&held, &brittle), "{case}");
    }
  }
}

macro_rules! lets_go_in_a_child_process {
  ($($name:ident: $route:ident, $signal:ident;)*) => {
    $(
      #[test]
      fn $name() {
        child_process::run(module_path!(), stringify!($name), || lets_go(Route::$route, Signal::$signal));
      }
    )*
  };
}

lets_go_in_a_child_process! {
  a_failed_seq_sink_releases_each_value: SeqFails, Failure;
  a_stopped_seq_sink_releases_each_value: SeqStops, AbruptEnd;
  a_seq_sink_releases_each_value_that_nobody_reads: SeqUnread, Unheard;
  a_stateful_map_releases_its_last_element_and_its_failure: TailAndError, Unheard;
  a_detacher_passes_the_failure_on: DetacherFails, Failure;
  a_partition_passes_the_failure_of_its_function_on: PartitionRefuses, Failure;
  a_partition_asks_again_after_a_skipped_value: PartitionSkips, Demand;
  a_partition_asks_again_after_a_value_for_a_closed_outlet: PartitionToClosed, Demand;
  a_partition_asks_again_after_the_outlet_of_its_value_left: PartitionPendingLeaves, Demand;
  a_scan_passes_the_result_of_a_completed_future_on: ScanCompletes, Element;
  a_stage_asks_again_without_its_value: AsksAgain, Demand;
  a_stage_asks_again_after_a_failure: AsksAfterFailure, Demand;
  a_stage_passes_a_failure_on_without_its_value: FailsWithValue, Failure;
  a_stage_passes_a_cancellation_on_without_its_value: LeavesWithValue, Cancellation;
  a_stage_tells_of_the_shutdown_without_its_value: StopsWithValue, AbruptEnd;
  a_stage_passes_an_element_on_without_the_last_one: PassesOn, Element;
  a_retry_passes_its_second_result_on: Retries, Element;
  a_stage_lets_go_of_a_value_that_nobody_waits_for: NobodyWaits, Unheard;
}

/// A stream whose values all panic. A meeting of two panics is counted.
fn brittle_stream() -> Stream {
  Stream::new(Journal::new(VALUES, Meeting::Counted))
}

/// Exactly `values` are released, and no two panics met.
fn assert_released(stream: &Stream, values: &[Value]) {
  let record = stream.journal.record();
  let expected: BTreeSet<_> = values.iter().copied().collect();
  assert_eq!((&record.released, &record.panicked, record.met), (&expected, &expected, 0));
}

#[test]
fn a_collection_of_values_goes_one_by_one() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::<Brittle, SinkValue<Vec<Brittle>>>::collection(), Keep::right);
  let collected = stream.run(&graph);
  for number in [1, 2, 3] {
    stream.send(Act::Give(number));
  }
  stream.send(Act::Fail(failure()));
  assert_eq!(collected.take_value().and_then(Result::err).as_ref().map(Signal::of), Some(Signal::Failure));
  assert_released(&stream, &VALUES);
}

#[test]
fn a_collection_of_another_type_goes_with_one_brittle_value() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::<Brittle, SinkValue<VecDeque<Brittle>>>::collection(), Keep::right);
  let collected = stream.run(&graph);
  stream.send(Act::Give(1));
  stream.send(Act::Fail(failure()));
  assert_eq!(collected.take_value().and_then(Result::err).as_ref().map(Signal::of), Some(Signal::Failure));
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_seq_sink_gives_a_read_collection_away_whole() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::seq(), Keep::right);
  let collected = stream.run(&graph);
  stream.send(Act::Give(PLAIN));
  stream.send(Act::Give(PLAIN));
  stream.send(Act::Complete);
  assert_eq!(collected.take_value().map(|values| values.expect("the values").len()), Some(2));
}

#[test]
fn a_count_sink_counts_a_value_whose_destructor_panics() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::count(), Keep::right);
  let count = stream.run(&graph);
  for number in [1, 2, 3] {
    stream.send(Act::Give(number));
    assert_eq!(stream.signal(0), Signal::Demand);
  }
  stream.send(Act::Complete);
  assert_eq!(count.take_value().map(|count| count.expect("the count")), Some(3));
  assert_released(&stream, &VALUES);
}

/// The tap never gets the copy of the last value.
#[test]
fn a_wire_tap_completes_without_the_copy_of_its_tap() {
  let mut stream = brittle_stream();
  run_wire_tap(&mut stream);
  assert_released(&stream, &[]);
  stream.send(Act::Complete);
  let sight = stream.receivers[0].sight();
  assert_eq!(sight.input_end, Some("completed"), "{:?}", sight.failure);
  assert_released(&stream, &[Value::First]);
}
