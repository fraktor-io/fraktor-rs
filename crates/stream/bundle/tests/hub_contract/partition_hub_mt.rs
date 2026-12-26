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

//! Replays `partition_hub_contract.qnt` against a PartitionHub on the thread pools of an
//! `ActorSystem`.

use std::sync::{
  mpsc::{self, Receiver, Sender},
  Arc,
};

use fraktor_stream_kernel::kernel::{hub::partition::PartitionHubSource, stage::StageContext};
use quint_connect::{runner::run_test, Config, Driver, Result, Step};

use super::{
  activity::Activity,
  audience::{run_hub, Call, Seen},
  island::{Host, Island, Peer},
  partition_hub::{asking_hub, Answer, AskingIsland, Partition, PartitionHost, WALKS},
  pools::Pools,
  replay::{
    assert_each_is_caught, is_cache_mode, live_outcome, observed, replay_cached_walks, Broken, Compared, Outcome,
    Replay, SharedLog, Walks, AT_REST,
  },
};

/// A hub on the pools. Its partitioner holds a thread there until the walk says what it answers.
pub(crate) struct PooledHub {
  island: <Pools as Host>::Island,
  activity: Arc<Activity>,
  questions: Receiver<Call>,
  answers: Sender<Answer>,
  question: Option<Call>,
}

impl PartitionHost for Pools {
  type Hub = PooledHub;

  fn start_hub(&self, start_after: usize, buffer: usize) -> (PooledHub, PartitionHubSource<i64>) {
    let (ask, questions) = mpsc::channel();
    let (answers, answered) = mpsc::channel();
    let activity = self.activity.clone();
    let hub = asking_hub(start_after, buffer, move |call| {
      // Nobody listens or answers after the end of a walk.
      ask.send(call).ok();
      activity.hold();
      answered.recv().unwrap_or_else(|_| {
        activity.release();
        Answer::Drop
      })
    });
    let (island, source) = run_hub(self, &hub);
    (PooledHub { island, activity: self.activity.clone(), questions, answers, question: None }, source)
  }
}

impl AskingIsland for PooledHub {
  fn question(&mut self) -> &mut Option<Call> {
    &mut self.question
  }

  fn answer(&mut self, answer: Answer) {
    self.activity.release();
    self.answers.send(answer).expect("the partitioner waits for its answer");
  }
}

impl Island for PooledHub {
  fn peer(&self) -> &Peer {
    self.island.peer()
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static) {
    self.island.act(action);
  }

  fn handle_messages(&mut self) -> usize {
    let handled = self.island.handle_messages();
    if let Ok(call) = self.questions.try_recv() {
      self.question = Some(call);
    }
    handled
  }

  fn stop(&mut self) {
    self.island.stop();
  }
}

impl Driver for Replay<Partition<Pools>> {
  type State = Compared<Seen>;

  fn config() -> Config {
    observed()
  }

  fn step(&mut self, step: &Step) -> Result {
    self.play(step);
    Ok(())
  }
}

fn replay(walks: Walks, pools: fn() -> Pools) -> Outcome<Seen> {
  if is_cache_mode() {
    return replay_cached_walks(walks, || Partition::on(pools()));
  }
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| {
    if log.has_divergence() {
      return Ok(());
    }
    run_test(Replay::new(Partition::on(pools()), walks, &log), run)
  });
  live_outcome(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_partition_hub_keeps_the_contract_on_multi_thread_actor_system() {
  replay(WALKS, Pools::new).assert_agreement(&[
    "init",
    "hubAttaches",
    "hubRemoves",
    "hubAsks",
    "hubDelivers",
    "hubConcludes",
    "hubCancels",
    "partitionerChooses",
    "partitionerDrops",
    "partitionerNamesStranger",
    "partitionerThrows",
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

/// A callback is queued, but its actor is not woken. Nearly every walk first differs where the hub
/// takes a step in the spec that the real hub does not take.
///
/// At rest the real hub goes further than the spec, as in the same replay of a BroadcastHub. Few
/// walks come here: a consumer that has asked for nothing stays unheard, the producer completes, and
/// another consumer joins.
#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_partition_hub_whose_callbacks_wake_no_actor_breaks_the_contract() {
  replay(WALKS, Pools::losing_wakes).assert_divergence(&[
    ("init", &["producer"]),
    ("hubAsks", &["producer"]),
    ("partitionerChooses", &["call"]),
    ("partitionerDrops", &["call"]),
    ("partitionerNamesStranger", &["call"]),
    ("partitionerThrows", &["call"]),
    ("hubConcludes", &["completed"]),
    ("hubConcludes", &["failed"]),
    ("hubConcludes", &["stopped"]),
    (AT_REST, &["completed"]),
  ]);
}

/// Broken contracts targeting scheduling, wakeup, and notification regressions on real threads.
const BROKEN_SCHEDULING: [Broken; 5] = [
  Broken::new("callBugForgetsElement", &[], &[(AT_REST, &["call"])]),
  Broken::new(
    "deliverBugForgetsConsumer",
    &[],
    &[(AT_REST, &["received"]), (AT_REST, &["producer", "received"]), (AT_REST, &["received", "completed"])],
  ),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["producer"])]),
  Broken::new(
    "concludeBugForgetsConsumer",
    &[],
    &[(AT_REST, &["completed"]), (AT_REST, &["failed"]), (AT_REST, &["stopped"])],
  ),
  Broken::new("cancelBugForgetsProducer", &[], &[(AT_REST, &["producer"])]),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_partition_hub_on_multi_thread_actor_system_differs_from_scheduling_broken_contracts() {
  assert_each_is_caught(WALKS, &BROKEN_SCHEDULING, |walks| replay(walks, Pools::new));
}
