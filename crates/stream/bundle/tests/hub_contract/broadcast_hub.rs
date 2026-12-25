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

//! Replays `broadcast_hub_contract.qnt` against a BroadcastHub.

use fraktor_stream_kernel::kernel::hub::broadcast::{BroadcastHub, BroadcastHubSource};
use quint_connect::{runner::run_test, Config, Driver, Result, Step};

use super::{
  audience::{run_hub, Audience, Seen},
  island::Island,
  replay::{
    assert_each_is_caught, is_cache_mode, live_outcome, observed, replay_cached_walks, Broken, Compared, Outcome,
    Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};

#[derive(Default)]
struct Broadcast(Option<Audience<Island, BroadcastHubSource<i64>>>);

impl Broadcast {
  fn audience(&mut self) -> &mut Audience<Island, BroadcastHubSource<i64>> {
    self.0.as_mut().expect("the walk has started")
  }
}

impl Stage for Broadcast {
  type Observation = Seen;

  const HUB_ACTIONS: &'static [&'static str] = &["hubAttaches", "hubRemoves", "hubAsks", "hubDelivers", "hubConcludes"];

  fn start(&mut self, picks: Picks<'_>) {
    let hub = BroadcastHub::starting_after(picks.get("startAfter"), picks.get("buffer")).expect("a valid buffer size");
    let (island, source) = run_hub(&hub);
    self.0 = Some(Audience::new(island, source, picks));
  }

  fn settle(&mut self, _expected: &Seen) {
    self.audience().settle();
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    self.audience().perform(action, picks);
  }

  fn observation(&self) -> Seen {
    self.0.as_ref().expect("the walk has started").seen.clone()
  }
}

impl Driver for Replay<Broadcast> {
  type State = Compared<Seen>;

  fn config() -> Config {
    observed()
  }

  fn step(&mut self, step: &Step) -> Result {
    self.play(step);
    Ok(())
  }
}

const WALKS: Walks = Walks {
  path: "specs/interface/broadcast_hub_contract.qnt",
  spec: "broadcast_hub_contract",
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay(walks: Walks) -> Outcome<Seen> {
  if is_cache_mode() {
    return replay_cached_walks(walks, Broadcast::default);
  }
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| {
    if walks.broken.is_some() && log.has_divergence() {
      return Ok(());
    }
    run_test(Replay::new(Broadcast::default(), walks, &log), run)
  });
  live_outcome(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_keeps_the_contract() {
  replay(WALKS).assert_agreement(&[
    "init",
    "hubAttaches",
    "hubRemoves",
    "hubAsks",
    "hubDelivers",
    "hubConcludes",
    "producerGives",
    "producerCompletes",
    "producerFails",
    "hubIsStopped",
    "consumerJoins",
    "cancelledConsumerJoins",
    "consumerAsks",
    "consumerCancels",
    "consumerFails",
    "nobodyActs",
  ]);
}

/// All broken versions of the spec but `completeBugKeepsWhatWaits`, to which the random walks
/// hardly ever come.
const BROKEN: [Broken; 19] = [
  Broken::new("askBugBeforeTheStart", &["hubAsks"], &[("askBugBeforeTheStart", &["producer"])]),
  // The hub may have been stopped since the producer completed.
  Broken::new(
    "completeBugWhileFull",
    &["hubConcludes"],
    &[("completeBugWhileFull", &["completed"]), ("completeBugWhileFull", &["completed", "stopped"])],
  ),
  Broken::new("attachBugPassesOver", &["hubAttaches"], &[(AT_REST, &["producer"])]),
  Broken::new("deliverBugUnasked", &["hubDelivers"], &[("deliverBugUnasked", &["received"])]),
  Broken::new("deliverBugSkipsOne", &["hubDelivers"], &[("deliverBugSkipsOne", &["received"])]),
  Broken::new("deliverBugRepeats", &["hubDelivers"], &[("deliverBugRepeats", &["received"])]),
  Broken::new(
    "deliverBugForgetsConsumer",
    &[],
    &[(AT_REST, &["producer", "received"]), (AT_REST, &["received"]), (AT_REST, &["received", "completed"])],
  ),
  Broken::new(
    "attachBugAtTheNewest",
    &["hubAttaches"],
    &[
      (AT_REST, &["received"]),
      ("hubAsks", &["producer"]),
      ("hubConcludes", &["completed"]),
      ("hubDelivers", &["received"]),
    ],
  ),
  Broken::new(
    "attachBugAtTheFirst",
    &["hubAttaches"],
    &[(AT_REST, &["completed"]), (AT_REST, &["producer"]), ("hubDelivers", &["received"])],
  ),
  Broken::new(
    "attachBugForgetsNewcomer",
    &[],
    &[
      (AT_REST, &["completed"]),
      (AT_REST, &["failed"]),
      (AT_REST, &["producer"]),
      (AT_REST, &["producer", "received"]),
      (AT_REST, &["received"]),
      (AT_REST, &["received", "completed"]),
      (AT_REST, &["stopped"]),
      ("hubConcludes", &["completed"]),
    ],
  ),
  Broken::new(
    "completeBugDropsTheRest",
    &["hubConcludes"],
    &[(AT_REST, &["received"]), ("completeBugDropsTheRest", &["completed"])],
  ),
  Broken::new(
    "concludeBugForgetsConsumer",
    &[],
    &[(AT_REST, &["completed"]), (AT_REST, &["failed"]), (AT_REST, &["stopped"])],
  ),
  Broken {
    action: "concludeBugMixesUpTheEnds",
    call: "concludeBugMixesUpTheEnds(Completed)",
    really: &["hubConcludes"],
    caught: &[
      ("concludeBugMixesUpTheEnds", &["completed", "failed"]),
      ("concludeBugMixesUpTheEnds", &["completed", "stopped"]),
    ],
  },
  Broken {
    action: "concludeBugMixesUpTheEnds",
    call: "concludeBugMixesUpTheEnds(Failed)",
    really: &["hubConcludes"],
    caught: &[
      ("concludeBugMixesUpTheEnds", &["completed", "failed"]),
      ("concludeBugMixesUpTheEnds", &["failed", "stopped"]),
    ],
  },
  Broken {
    action: "concludeBugMixesUpTheEnds",
    call: "concludeBugMixesUpTheEnds(Stopped)",
    really: &["hubConcludes"],
    caught: &[
      ("concludeBugMixesUpTheEnds", &["completed", "stopped"]),
      ("concludeBugMixesUpTheEnds", &["failed", "stopped"]),
    ],
  },
  Broken::new("askBugIgnoresTheSlowest", &["hubAsks"], &[("askBugIgnoresTheSlowest", &["producer"])]),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["producer"]), (AT_REST, &["producer", "received"])]),
  Broken::new("leaveBugCancelsProducer", &["hubRemoves", "hubCancels"], &[("leaveBugCancelsProducer", &["producer"])]),
  Broken::new(
    "leaveBugKeepsPlace",
    &[],
    &[(AT_REST, &["completed"]), (AT_REST, &["producer"]), ("hubDelivers", &["received"])],
  ),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_differs_from_each_broken_contract() {
  assert_each_is_caught(WALKS, &BROKEN, replay);
}
