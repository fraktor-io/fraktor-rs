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

//! Every stage that lets go of a value of the user, with the route of the spec that it takes.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::{
  brittle_value::{Journal, Meeting, Value, VALUES},
  releasing_boundaries as boundaries, releasing_junctions as junctions, releasing_operators as operators,
  single_value_release_mbt_test::Signal,
  single_value_stages::Stream,
};

/// The stage that holds the values, and what makes it let go of them. Several stages take one of the last routes.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Route {
  SeqFails,
  SeqStops,
  SeqUnread,
  TailAndError,
  DetacherFails,
  PartitionRefuses,
  PartitionSkips,
  PartitionToClosed,
  PartitionPendingLeaves,
  ScanCompletes,
  AsksAgain,
  AsksAfterFailure,
  FailsWithValue,
  LeavesWithValue,
  StopsWithValue,
  PassesOn,
  Retries,
  NobodyWaits,
}

impl Route {
  /// How many values the stage holds.
  const fn holds(self) -> usize {
    match self {
      | Self::SeqFails | Self::SeqStops | Self::SeqUnread | Self::Retries => 3,
      | Self::TailAndError | Self::ScanCompletes | Self::AsksAfterFailure => 2,
      | _ => 1,
    }
  }

  pub(crate) fn held(self) -> BTreeSet<Value> {
    VALUES[..self.holds()].iter().copied().collect()
  }
}

/// What a test does with a stage that holds its values.
pub(crate) struct Moves {
  /// The event after which the stage has no use for its values.
  let_go: Box<dyn FnOnce(&mut Stream)>,
  /// What the neighbour that waits has heard.
  heard: Box<dyn Fn(&Stream) -> Signal>,
}

impl Moves {
  pub(crate) fn new(let_go: impl FnOnce(&mut Stream) + 'static, heard: impl Fn(&Stream) -> Signal + 'static) -> Self {
    Self { let_go: Box::new(let_go), heard: Box::new(heard) }
  }
}

/// Runs a stage until it holds the values of its route.
type Hold = fn(&mut Stream) -> Moves;

const STAGES: &[(Route, &str, Hold)] = &[
  (Route::SeqFails, "a seq sink", operators::seq_fails),
  (Route::SeqStops, "a seq sink", operators::seq_stops),
  (Route::SeqUnread, "a seq sink", operators::seq_unread),
  (Route::SeqUnread, "a seq sink whose reader leaves", operators::seq_read_at_once),
  (Route::TailAndError, "a stateful map", operators::stateful_map_with_tail_and_error),
  (Route::TailAndError, "a seq sink whose failure nobody reads", operators::seq_fails_unread),
  (Route::TailAndError, "a collection whose failure nobody reads", operators::queue_fails_unread),
  (Route::DetacherFails, "a detacher", operators::detacher_fails),
  (Route::PartitionRefuses, "a partition", junctions::partition_refuses),
  (Route::PartitionSkips, "a partition", junctions::partition_skips),
  (Route::PartitionToClosed, "a partition", junctions::partition_to_closed),
  (Route::PartitionPendingLeaves, "a partition", junctions::partition_pending_leaves),
  (Route::ScanCompletes, "a scan", operators::scan_completes),
  (Route::AsksAgain, "a count sink that counts", operators::count_counts),
  (Route::AsksAgain, "a wire tap whose tap leaves", junctions::wire_tap_loses_its_tap),
  (Route::AsksAgain, "a stateful map that resumes", operators::stateful_map_resumes),
  (Route::AsksAgain, "a scan that resumes", operators::scan_resumes),
  (Route::AsksAgain, "a switch to another source", junctions::switch_gets_a_late_element),
  (Route::AsksAgain, "a switch away from a last element", junctions::switch_gets_a_late_last_element),
  (Route::AsksAgain, "a switch to an empty source", junctions::switch_to_nothing_gets_a_late_element),
  (Route::AsksAfterFailure, "a throttle that resumes", operators::throttle_resumes),
  (Route::AsksAfterFailure, "a partition that resumes", junctions::partition_resumes),
  (Route::AsksAfterFailure, "a reduce that restarts", operators::reduce_restarts),
  (Route::AsksAfterFailure, "a scan that restarts", operators::scan_restarts),
  (Route::FailsWithValue, "a throttle whose cost fails", operators::throttle_stops),
  (Route::FailsWithValue, "a throttle that enforces", operators::throttle_enforces),
  (Route::FailsWithValue, "a wire tap whose upstream fails", junctions::wire_tap_fails),
  (Route::FailsWithValue, "a retry with a second result", operators::retry_gets_a_second_result),
  (Route::FailsWithValue, "an input with a waiting element", boundaries::input_fails),
  (Route::FailsWithValue, "an input with too many elements", boundaries::input_overruns),
  (Route::FailsWithValue, "a publisher that is refused", boundaries::publisher_is_refused),
  (Route::FailsWithValue, "a processor without demand", boundaries::processor_gets_an_early_element),
  (Route::FailsWithValue, "an eager sink without demand", operators::eager_sink_gets_an_early_element),
  (Route::LeavesWithValue, "a stateful map", operators::stateful_map_leaves),
  (Route::LeavesWithValue, "an input with a waiting element", boundaries::input_leaves),
  (Route::LeavesWithValue, "a publisher whose subscriber leaves", boundaries::publisher_loses_its_subscriber),
  (Route::LeavesWithValue, "a processor whose subscriber leaves", boundaries::processor_loses_its_subscriber),
  (Route::LeavesWithValue, "a processor whose subscriber fails", boundaries::processor_is_refused),
  (Route::StopsWithValue, "an input with a waiting element", boundaries::input_stops),
  (Route::PassesOn, "a monitor", operators::monitor_goes_on),
  (Route::PassesOn, "a retry that is done", operators::retry_is_done),
  (Route::Retries, "a retry", operators::retry_tries_again),
  (Route::NobodyWaits, "a processor that ends early", boundaries::processor_ends_early),
  (Route::NobodyWaits, "a completed bridge that fails", boundaries::completed_bridge_fails),
  (Route::NobodyWaits, "a completed bridge that is aborted", boundaries::completed_bridge_is_aborted),
];

/// A stage that holds the values of its route.
pub(crate) struct Holder {
  pub(crate) name: &'static str,
  pub(crate) stream: Stream,
  moves: Option<Moves>,
}

impl Holder {
  /// Every stage that takes `route`.
  pub(crate) fn all(route: Route, brittle: &BTreeSet<Value>, meeting: Meeting) -> Vec<Self> {
    let stages = STAGES.iter().filter(|(taken, ..)| *taken == route);
    stages.map(|(_, name, hold)| Self::new(name, *hold, brittle, meeting)).collect()
  }

  fn new(name: &'static str, hold: Hold, brittle: &BTreeSet<Value>, meeting: Meeting) -> Self {
    let mut stream = Stream::new(Journal::new(brittle.iter().copied(), meeting));
    let moves = hold(&mut stream);
    Self { name, stream, moves: Some(moves) }
  }

  /// Makes the stage let go of its values, and returns what the neighbour that waits hears then.
  pub(crate) fn let_go(&mut self) -> Signal {
    let Moves { let_go, heard } = self.moves.take().expect("a stage lets go once");
    let_go(&mut self.stream);
    heard(&self.stream)
  }
}
