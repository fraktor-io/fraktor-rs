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
  island::{HandDriven, Host},
  pools::Pools,
  replay::{
    assert_each_is_caught, is_cache_mode, live_outcome, observed, replay_cached_walks, Broken, Compared, Outcome,
    Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};

type BroadcastAudience<T> = Audience<T, <T as Host>::Island, BroadcastHubSource<i64>>;

/// A BroadcastHub whose islands run on `T`.
struct Broadcast<T: Host> {
  host: T,
  audience: Option<BroadcastAudience<T>>,
}

impl<T: Host> Broadcast<T> {
  fn on(host: T) -> Self {
    Self { host, audience: None }
  }

  fn audience(&mut self) -> &mut BroadcastAudience<T> {
    self.audience.as_mut().expect("the walk has started")
  }
}

impl<T: Host + Clone> Stage for Broadcast<T> {
  type Observation = Seen;

  const HUB_ACTIONS: &'static [&'static str] = &["hubAttaches", "hubRemoves", "hubAsks", "hubDelivers", "hubConcludes"];

  fn start(&mut self, picks: Picks<'_>) {
    let hub = BroadcastHub::starting_after(picks.get("startAfter"), picks.get("buffer")).expect("a valid buffer size");
    let (island, source) = run_hub(&self.host, &hub);
    self.audience = Some(Audience::new(self.host.clone(), island, source, picks.get("more")));
  }

  fn settle(&mut self, _expected: &Seen) {
    self.audience().settle();
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    self.audience().perform(action, picks);
  }

  fn observation(&self) -> Seen {
    self.audience.as_ref().expect("the walk has started").seen.clone()
  }
}

impl<T: Host + Clone> Driver for Replay<Broadcast<T>> {
  type State = Compared<Seen>;

  fn config() -> Config {
    observed::<Broadcast<T>>()
  }

  fn step(&mut self, step: &Step) -> Result {
    self.play(step);
    Ok(())
  }
}

const WALKS: Walks = Walks {
  path: "../kernel/specs/interface/broadcast_hub_contract.qnt",
  spec: "broadcast_hub_contract",
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay<T: Host + Clone>(walks: Walks, host: fn() -> T) -> Outcome<Seen> {
  if is_cache_mode() {
    return replay_cached_walks(walks, || Broadcast::on(host()));
  }
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| {
    if log.has_divergence() {
      return Ok(());
    }
    run_test(Replay::new(Broadcast::on(host()), walks, &log), run)
  });
  live_outcome(walks, replayed, &log)
}

const ACTIONS: &[&str] = &[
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
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_keeps_the_contract() {
  replay(WALKS, || HandDriven).assert_agreement(ACTIONS);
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
  assert_each_is_caught(WALKS, &BROKEN, |walks| replay(walks, || HandDriven));
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_keeps_the_contract_on_thread_pools() {
  replay(WALKS, Pools::new).assert_agreement(ACTIONS);
}

/// A callback is queued, but its actor is not woken. Nearly every walk first differs where the hub
/// takes a step in the spec that the real hub does not take.
///
/// At rest the real hub goes further than the spec. It has not heard of a consumer that has asked for
/// nothing, so it ends as soon as the producer completes. The next consumer finds it closed and
/// completes without a wake-up, but in the spec the silent consumer still keeps the hub open.
#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_whose_callbacks_wake_no_actor_breaks_the_contract() {
  replay(WALKS, Pools::losing_wakes).assert_divergence(&[
    ("init", &["producer"]),
    ("hubAsks", &["producer"]),
    ("hubDelivers", &["received"]),
    ("hubConcludes", &["completed"]),
    ("hubConcludes", &["failed"]),
    ("hubConcludes", &["stopped"]),
    (AT_REST, &["completed"]),
  ]);
}
