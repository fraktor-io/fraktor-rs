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

//! Destructors of elements that panic while a buffer of a stage lets go of all it holds (#3923).
//!
//! Pekko only clears references there, for example in `Buffers.scala:36,173`, `QueueSource.scala:71-74,191-195`
//! and `ActorGraphInterpreter.scala:226-238,584-603`, and the JVM runs no code of the user for that. Two panics
//! that meet end the process, so each case runs in a child process of this binary.

use std::{collections::BTreeSet, env, process::Command};

use fraktor_stream_kernel::kernel::error::StreamError;

use super::{
  buffer_owner::{fill, Owner},
  marked_value::{Event, Journal, Marked, Meeting, Value, VALUES},
};

const IN_CHILD: &str = "FRAKTOR_STREAM_BUFFER_RELEASE_CHILD";

/// The values that panic in each case.
const CASES: [&[Value]; 5] = [&[], &[Value::First], &[Value::Second], &[Value::Third], &VALUES];

/// Runs `body` once per case, each time in a child process that runs the test `name` alone.
fn in_child_processes(name: &str, body: impl FnOnce(&[Value])) {
  if let Some(case) = env::var_os(IN_CHILD) {
    let case: usize = case.to_str().and_then(|case| case.parse().ok()).expect("the number of a case");
    body(CASES[case]);
    return;
  }
  let test = format!("stream_buffer_release_test::{name}");
  let failures = (0..CASES.len()).filter_map(|case| {
    let output = Command::new(env::current_exe().expect("this binary"))
      .args(["--exact", &test, "--nocapture"])
      .env(IN_CHILD, case.to_string())
      .output()
      .expect("a child process");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let passed = output.status.success() && stdout.contains("1 passed");
    (!passed).then(|| format!("{:?} panic: {}\n{stdout}{stderr}", CASES[case], output.status))
  });
  let failures = Vec::from_iter(failures);
  assert!(failures.is_empty(), "{test} fails in {} cases:\n{}", failures.len(), failures.join("\n"));
}

/// Lets `owner` go of three values, of which `brittle` panic. Each is released, and the owner still gives its last
/// signal.
fn lets_go_of_all(owner: Owner, brittle: &[Value]) {
  let journal = Journal::default();
  let brittle = BTreeSet::from_iter(brittle.iter().copied());
  let end = fill(owner, Marked::three(&brittle, Meeting::Aborts, &journal), &journal);
  assert_eq!(journal.events(), [], "{owner:?} does not hold every value");
  let ended = end(&StreamError::from_message("the stream fails"));
  let (mut released, mut panicked) = (BTreeSet::new(), BTreeSet::new());
  for event in journal.events() {
    if let Event::Released { value, panicked: panics, .. } = event {
      released.insert(value);
      panicked.extend(panics.then_some(value));
    }
  }
  assert_eq!(released, BTreeSet::from(VALUES), "{owner:?} keeps a value");
  assert_eq!(panicked, brittle, "{owner:?}");
  assert!(ended, "{owner:?} gave no last signal");
}

macro_rules! releases {
  ($($name:ident: $owner:ident,)*) => {
    $(
      #[test]
      fn $name() {
        in_child_processes(stringify!($name), |brittle| lets_go_of_all(Owner::$owner, brittle));
      }
    )*
  };
}

releases! {
  output_elements_releases_its_elements_one_by_one: OutputElements,
  output_parts_releases_its_elements_one_by_one: OutputParts,
  input_boundary_releases_its_elements_one_by_one: InputBoundary,
  bounded_buffer_releases_its_elements_one_by_one: BoundedBuffer,
  fixed_buffer_releases_its_elements_one_by_one: FixedBuffer,
  actor_ref_source_releases_its_elements_one_by_one: ActorRefSource,
  source_queue_releases_its_elements_one_by_one: SourceQueue,
  bounded_queue_releases_its_elements_one_by_one: BoundedQueue,
  partition_hub_releases_its_elements_one_by_one: PartitionHub,
  broadcast_hub_releases_its_elements_one_by_one: BroadcastHub,
  take_last_releases_its_elements_one_by_one: TakeLast,
  sliding_releases_its_elements_one_by_one: Sliding,
  flatten_releases_its_elements_one_by_one: Flatten,
  group_by_releases_its_elements_one_by_one: GroupBy,
  output_fails_releases_its_elements_one_by_one: OutputFails,
  output_aborts_releases_its_elements_one_by_one: OutputAborts,
  output_bad_request_releases_its_elements_one_by_one: OutputBadRequest,
  output_completes_releases_its_elements_one_by_one: OutputCompletes,
  output_dropped_releases_its_elements_one_by_one: OutputDropped,
  input_dropped_releases_its_elements_one_by_one: InputDropped,
  bounded_buffer_cancelled_releases_its_elements_one_by_one: BoundedBufferCancelled,
  fixed_buffer_cancelled_releases_its_elements_one_by_one: FixedBufferCancelled,
  buffer_drops_head_releases_its_elements_one_by_one: BufferDropsHead,
  buffer_drops_tail_releases_its_elements_one_by_one: BufferDropsTail,
  source_queue_pending_releases_its_elements_one_by_one: SourceQueuePending,
  source_queue_fails_releases_its_elements_one_by_one: SourceQueueFails,
  source_queue_pending_fails_releases_its_elements_one_by_one: SourceQueuePendingFails,
  source_queue_drops_buffer_releases_its_elements_one_by_one: SourceQueueDropsBuffer,
  source_queue_drops_head_releases_its_elements_one_by_one: SourceQueueDropsHead,
  bounded_queue_cancelled_releases_its_elements_one_by_one: BoundedQueueCancelled,
  bounded_queue_stopped_releases_its_elements_one_by_one: BoundedQueueStopped,
  partition_consumer_releases_its_elements_one_by_one: PartitionConsumer,
  merge_hub_releases_its_elements_one_by_one: MergeHub,
  take_last_stopped_releases_its_elements_one_by_one: TakeLastStopped,
  sliding_skips_releases_its_elements_one_by_one: SlidingSkips,
  flatten_concat_releases_its_elements_one_by_one: FlattenConcat,
  group_by_completes_releases_its_elements_one_by_one: GroupByCompletes,
  sink_queue_releases_its_elements_one_by_one: SinkQueue,
  backpressure_sink_releases_its_elements_one_by_one: BackpressureSink,
  recover_source_releases_its_elements_one_by_one: RecoverSource,
  grouped_weighted_releases_its_elements_one_by_one: GroupedWeighted,
  grouped_adjacent_releases_its_elements_one_by_one: GroupedAdjacent,
  flat_map_prefix_releases_its_elements_one_by_one: FlatMapPrefix,
  prefix_and_tail_releases_its_elements_one_by_one: PrefixAndTail,
  map_async_releases_its_elements_one_by_one: MapAsync,
  map_async_unordered_releases_its_elements_one_by_one: MapAsyncUnordered,
  map_async_partitioned_releases_its_elements_one_by_one: MapAsyncPartitioned,
  map_async_unordered_running_releases_its_elements_one_by_one: MapAsyncUnorderedRunning,
  map_async_partitioned_running_releases_its_elements_one_by_one: MapAsyncPartitionedRunning,
  grouped_elements_releases_its_elements_one_by_one: GroupedElements,
  grouped_contexts_releases_its_elements_one_by_one: GroupedContexts,
  group_by_held_releases_its_elements_one_by_one: GroupByHeld,
  group_by_unread_releases_its_elements_one_by_one: GroupByUnread,
  group_by_booked_releases_its_elements_one_by_one: GroupByBooked,
  group_by_retired_releases_its_elements_one_by_one: GroupByRetired,
  group_by_handlers_releases_its_elements_one_by_one: GroupByHandlers,
  group_by_stopped_releases_its_elements_one_by_one: GroupByStopped,
  bounded_buffer_drops_tail_releases_its_elements_one_by_one: BoundedBufferDropsTail,
  actor_ref_drops_tail_releases_its_elements_one_by_one: ActorRefDropsTail,
  source_queue_drops_tail_releases_its_elements_one_by_one: SourceQueueDropsTail,
  ring_dropped_releases_its_elements_one_by_one: RingDropped,
  ring_reader_releases_its_elements_one_by_one: RingReader,
  mat_value_stack_releases_its_values_one_by_one: MatValueStack,
  mat_slots_releases_its_values_one_by_one: MatSlots,
  stage_in_handlers_releases_its_values_one_by_one: StageInHandlers,
  stage_out_handlers_releases_its_values_one_by_one: StageOutHandlers,
  iterable_dropped_releases_its_elements_one_by_one: IterableDropped,
}

#[cfg(feature = "blocking-api")]
releases! {
  ask_releases_its_elements_one_by_one: Ask,
}
