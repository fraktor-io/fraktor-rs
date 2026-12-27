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

//! Replays `merge_hub_contract.qnt` against a MergeHub.

use std::{
  collections::{BTreeMap, BTreeSet},
  mem::take,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::merge::{DrainingControl, MergeHub, MergeHubSink},
  operators::{SinkStage, SourceStage},
  stage::{CreateContext, MaterializationEnv, StageLogic},
};
use quint_connect::{runner::run_test, Config, Driver, Result, Step};
use serde::Deserialize;

use super::{
  island::{HandDriven, Host, Island, Peer, IN, OUT},
  pools::Pools,
  replay::{
    assert_each_is_caught, is_cache_mode, live_outcome, observed, replay_cached_walks, Broken, Compared, Observation,
    Outcome, Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};

/// The `nth` element of the producer `from`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Element {
  from: String,
  nth: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum End {
  #[default]
  Open,
  Completed,
  Failed,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
struct Seen {
  /// Producers that are asked for their next element, and those that the hub has cancelled.
  asking: BTreeSet<String>,
  cancelled: BTreeSet<String>,
  received: Vec<Element>,
  end: End,
}

impl Observation for Seen {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [
      ("asking", self.asking != other.asking),
      ("cancelled", self.cancelled != other.cancelled),
      ("received", self.received != other.received),
      ("end", self.end != other.end),
    ];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

struct Producer<I> {
  island: I,
  /// Tells its elements from those of the others.
  number: i64,
  given: i64,
}

/// Elements of a producer are `PER_PRODUCER * number + nth`.
const PER_PRODUCER: i64 = 1_000;

/// A hub with its consumer, and its producers.
///
/// Each of them runs on an island of its own. After an action of a user, every message between
/// them is handled. Then a step of the hub in the spec shows one thing that the hub has really
/// done, and at rest everything is shown that is left.
struct Merge<T: Host> {
  host: T,
  hub: T::Island,
  sink: MergeHubSink<i64>,
  control: DrainingControl,
  producers: BTreeMap<String, Producer<T::Island>>,
  seen: Seen,
}

impl<T: Host> Merge<T> {
  fn new(host: T, per_producer: usize, total: usize) -> Self {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let hub = MergeHub::with_max_total_buffer(per_producer, total).expect("a valid buffer size").with_draining();
    let (logic, (sink, control)) =
      hub.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
    let peer = Peer::default();
    let mut consumer = StageLogic::new(vec![0], vec![]);
    consumer.set_in_handler(0, Box::new(peer.clone()));
    let hub = host.start(vec![logic, consumer], 1, peer);
    Self { host, hub, sink, control, producers: BTreeMap::new(), seen: Seen::default() }
  }

  /// Returns once no message is left.
  fn run(&mut self) {
    loop {
      let islands = self.producers.values_mut().map(|producer| &mut producer.island).chain([&mut self.hub]);
      let handled: usize = islands.map(T::Island::handle_messages).sum();
      if handled == 0 {
        return;
      }
    }
  }

  fn join(&mut self, name: String) {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, _) =
      self.sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a producer");
    let peer = Peer::default();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(peer.clone()));
    let number = self.producers.len() as i64;
    let island = self.host.start(vec![upstream, logic], 0, peer);
    self.producers.insert(name, Producer { island, number, given: 0 });
  }

  fn ask(&mut self, more: usize) {
    self.hub.peer().events().wanted += more;
    if more > 0 {
      self.hub.act(|cx| {
        if !cx.has_been_pulled(IN) {
          cx.pull(IN).expect("an open stream");
        }
      });
    }
  }

  fn producer(&mut self, name: &str) -> &mut Producer<T::Island> {
    self.producers.get_mut(name).expect("the producer has joined")
  }

  /// A producer gives nothing that it has not been asked for.
  fn give(&mut self, name: &str) {
    self.seen.asking.remove(name);
    let producer = self.producer(name);
    let was_asked = take(&mut producer.island.peer().events().asked);
    if was_asked {
      let element = PER_PRODUCER * producer.number + producer.given;
      producer.given += 1;
      producer.island.act(move |cx| cx.push(OUT, element).expect("the hub has asked"));
    }
  }

  fn finish(&mut self, name: &str, failure: Option<StreamError>) {
    self.seen.asking.remove(name);
    let island = &mut self.producer(name).island;
    // A broken spec may let a producer end that the hub has already cancelled.
    if island.peer().events().cancelled {
      return;
    }
    island.act(move |cx| match failure {
      | Some(error) => cx.fail(OUT, error),
      | None => cx.complete(OUT),
    });
    island.peer().events().asked = false;
  }

  /// Shows whether the hub asks this producer or has cancelled it.
  fn show_producer(&mut self, name: &str) {
    let events = self.producers[name].island.peer().events();
    if events.cancelled {
      self.seen.asking.remove(name);
      self.seen.cancelled.insert(name.to_owned());
    } else if events.asked {
      self.seen.asking.insert(name.to_owned());
    }
  }

  /// Shows the next element that the consumer has got, if there is one.
  fn show_element(&mut self) -> bool {
    let Some(&element) = self.hub.peer().events().got.get(self.seen.received.len()) else {
      return false;
    };
    let from = self.producers.iter().find(|(_, producer)| producer.number == element / PER_PRODUCER);
    let from = from.expect("a producer that has joined").0.clone();
    self.seen.received.push(Element { from, nth: element % PER_PRODUCER });
    true
  }

  fn show_end(&mut self) {
    self.seen.end = match self.hub.peer().events().end {
      | None => End::Open,
      | Some(false) => End::Completed,
      | Some(true) => End::Failed,
    };
  }
}

/// A MergeHub whose islands run on `T`.
struct MergeStage<T: Host> {
  host: T,
  merge: Option<Merge<T>>,
}

impl<T: Host> MergeStage<T> {
  fn on(host: T) -> Self {
    Self { host, merge: None }
  }

  fn merge(&mut self) -> &mut Merge<T> {
    self.merge.as_mut().expect("the walk has started")
  }
}

impl<T: Host + Clone> Stage for MergeStage<T> {
  type Observation = Seen;

  const HUB_ACTIONS: &'static [&'static str] =
    &["hubTakesOn", "hubRefuses", "hubAsks", "hubDelivers", "drainBegins", "hubCompletes", "hubCloses", "hubCancels"];

  fn start(&mut self, picks: Picks<'_>) {
    let mut merge = Merge::new(self.host.clone(), picks.get("perProducer"), picks.get("total"));
    let here = picks.find::<BTreeSet<String>>("here").unwrap_or_default();
    // Whatever a producer sends before the hub has started needs no wake-up.
    merge.run();
    for name in &here {
      merge.join(name.clone());
      merge.run();
    }
    here.iter().for_each(|name| merge.show_producer(name));
    merge.ask(picks.find("more").unwrap_or_default());
    merge.run();
    self.merge = Some(merge);
  }

  fn settle(&mut self, _expected: &Seen) {
    let merge = self.merge();
    while merge.show_element() {}
    merge.show_end();
    let names: Vec<String> = merge.producers.keys().cloned().collect();
    names.iter().for_each(|name| merge.show_producer(name));
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    let merge = self.merge();
    let name = || picks.get::<String>("p");
    let failure = || StreamError::from_message("the replay lets this stream fail");
    match action {
      // Nobody sees these.
      | "drainBegins" | "hubCloses" => {},
      | "hubTakesOn" | "hubRefuses" | "hubAsks" | "hubCancels" => merge.show_producer(&name()),
      | "hubDelivers" => {
        merge.show_element();
      },
      | "hubCompletes" => merge.show_end(),
      | "producerJoins" => merge.join(name()),
      | "producerGives" => merge.give(&name()),
      | "producerCompletes" => merge.finish(&name(), None),
      | "producerFails" => merge.finish(&name(), Some(failure())),
      | "consumerAsks" => merge.ask(picks.get("more")),
      | "consumerCancels" => merge.hub.act(|cx| cx.cancel(IN, None)),
      | "consumerFails" => merge.hub.act(move |cx| cx.cancel(IN, Some(failure()))),
      | "hubIsStopped" => merge.hub.stop(),
      | "drainIsCalled" => merge.control.drain_and_complete(),
      | other => panic!("no user performs `{other}`"),
    }
    merge.run();
  }

  fn observation(&self) -> Seen {
    self.merge.as_ref().expect("the walk has started").seen.clone()
  }
}

impl<T: Host + Clone> Driver for Replay<MergeStage<T>> {
  type State = Compared<Seen>;

  fn config() -> Config {
    observed::<MergeStage<T>>()
  }

  fn step(&mut self, step: &Step) -> Result {
    self.play(step);
    Ok(())
  }
}

const WALKS: Walks = Walks {
  path: "../kernel/specs/interface/merge_hub_contract.qnt",
  spec: "merge_hub_contract",
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay<T: Host + Clone>(walks: Walks, host: fn() -> T) -> Outcome<Seen> {
  if is_cache_mode() {
    return replay_cached_walks(walks, || MergeStage::on(host()));
  }
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| {
    if log.has_divergence() {
      return Ok(());
    }
    run_test(Replay::new(MergeStage::on(host()), walks, &log), run)
  });
  live_outcome(walks, replayed, &log)
}

const ACTIONS: &[&str] = &[
  "init",
  "hubTakesOn",
  "hubRefuses",
  "hubAsks",
  "hubDelivers",
  "drainBegins",
  "hubCompletes",
  "hubCloses",
  "hubCancels",
  "producerJoins",
  "producerGives",
  "producerCompletes",
  "producerFails",
  "consumerAsks",
  "consumerCancels",
  "consumerFails",
  "hubIsStopped",
  "drainIsCalled",
  "nobodyActs",
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_merge_hub_keeps_the_contract() {
  replay(WALKS, || HandDriven).assert_agreement(ACTIONS);
}

const BROKEN: [Broken; 23] = [
  Broken::new("deliverBugUnasked", &["hubDelivers"], &[("deliverBugUnasked", &["received"])]),
  Broken::new("deliverBugNewestFirst", &["hubDelivers"], &[("deliverBugNewestFirst", &["received"])]),
  Broken::new(
    "deliverBugTwice",
    &["hubDelivers"],
    &[("deliverBugTwice", &["received"]), ("hubDelivers", &["received"])],
  ),
  Broken::new(
    "askBugWithoutRoom",
    &["hubAsks"],
    &[("askBugWithoutRoom", &["asking"]), ("askBugWithoutRoom", &["asking", "cancelled"])],
  ),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["asking"]), (AT_REST, &["cancelled"]), (AT_REST, &["end"])]),
  Broken::new(
    "failBugDropsWhatWaits",
    &["producerFails"],
    &[(AT_REST, &["received"]), (AT_REST, &["cancelled"]), ("hubDelivers", &["received"]), ("hubCompletes", &["end"])],
  ),
  Broken::new("failBugIsNotNoticed", &["producerFails"], &[(AT_REST, &["end"]), (AT_REST, &["cancelled"])]),
  Broken::new("failBugReachesConsumer", &["producerFails", "hubCompletes"], &[("failBugReachesConsumer", &["end"])]),
  Broken::new(
    "joinBugRefusedWithoutReason",
    &["hubRefuses"],
    &[("joinBugRefusedWithoutReason", &["asking", "cancelled"])],
  ),
  Broken::new("joinBugTakenOnTooLate", &["hubTakesOn"], &[("joinBugTakenOnTooLate", &["asking", "cancelled"])]),
  Broken::new("joinBugIgnoresTotal", &["hubTakesOn"], &[("joinBugIgnoresTotal", &["asking", "cancelled"])]),
  Broken::new("joinBugIsNotNoticed", &[], &[(AT_REST, &["asking"]), (AT_REST, &["cancelled"])]),
  Broken::new(
    "totalBugCancelsConnected",
    &["hubCancels"],
    &[("totalBugCancelsConnected", &["cancelled"]), ("totalBugCancelsConnected", &["asking", "cancelled"])],
  ),
  Broken::new("completeBugWithoutDrain", &["hubCompletes"], &[("completeBugWithoutDrain", &["end"])]),
  Broken::new("drainBugIsNotNoticed", &[], &[("hubTakesOn", &["asking", "cancelled"]), (AT_REST, &["end"])]),
  Broken::new("drainBugIgnoresConnected", &["hubCompletes"], &[("drainBugIgnoresConnected", &["end"])]),
  Broken::new(
    "drainBugDropsWhatWaits",
    &["hubCompletes"],
    &[("drainBugDropsWhatWaits", &["end"]), (AT_REST, &["received"])],
  ),
  Broken::new("drainBugCompletesUnasked", &["hubCompletes"], &[("drainBugCompletesUnasked", &["end"])]),
  Broken::new("drainBugOverlooksNewcomer", &["hubCompletes"], &[("drainBugOverlooksNewcomer", &["end"])]),
  Broken::new("completeBugIsNotTold", &[], &[(AT_REST, &["end"])]),
  Broken::new(
    "closeBugWithoutReason",
    &[],
    &[
      ("hubCompletes", &["end"]),
      ("hubCancels", &["cancelled"]),
      ("hubCancels", &["asking", "cancelled"]),
      ("hubRefuses", &["asking", "cancelled"]),
    ],
  ),
  Broken::new(
    "closeBugIsNotNoticed",
    &[],
    &[(AT_REST, &["cancelled"]), (AT_REST, &["asking", "cancelled"]), ("hubTakesOn", &["asking", "cancelled"])],
  ),
  Broken::new("endBugForgetsProducer", &[], &[(AT_REST, &["cancelled"]), (AT_REST, &["asking", "cancelled"])]),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_merge_hub_differs_from_each_broken_contract() {
  assert_each_is_caught(WALKS, &BROKEN, |walks| replay(walks, || HandDriven));
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_merge_hub_keeps_the_contract_on_thread_pools() {
  replay(WALKS, Pools::new).assert_agreement(ACTIONS);
}

/// A callback is queued, but its actor is not woken. Each walk first differs where the hub takes a
/// step in the spec that the real hub does not take.
#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_merge_hub_whose_callbacks_wake_no_actor_breaks_the_contract() {
  replay(WALKS, Pools::losing_wakes).assert_divergence(&[
    ("hubAsks", &["asking"]),
    ("hubRefuses", &["asking", "cancelled"]),
    ("hubCancels", &["cancelled"]),
    ("hubCancels", &["asking", "cancelled"]),
    ("hubDelivers", &["received"]),
    ("hubCompletes", &["end"]),
  ]);
}
