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

//! Autonomous multi-thread `ActorSystem` Quint replay of `partition_hub_contract.qnt`.
//!
//! Unlike [`super::partition_hub`], which drives each stage's `GraphInterpreter` synchronously,
//! this replay hosts the hub and every consumer as real `ActorGraphInterpreter` actors on a
//! multi-threaded `ActorSystem` (`ForkJoinExecutorFactory`) and never calls `run_until_idle`,
//! `run_one`, `GraphInterpreter::execute`, or `run_async_inputs`. Before it compares, it waits until
//! no actor of the walk has a message left ([`WalkSession::await_rest`]).

use std::{
  collections::BTreeSet,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Condvar, Mutex, MutexGuard,
  },
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, ActorIdentity, Identify},
  dispatch::{Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::partition::{ConsumerInfo, PartitionHub, PartitionHubSource},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
  stage_actor::StreamSupervisor,
};
use quint_connect::{runner::run_test, Config, Driver, Result as Replayed, Step};
use serde::Deserialize;

use super::{
  audience::{Call, Shown},
  replay::{
    assert_each_is_caught, is_cache_mode, live_outcome, observed, replay_cached_walks, Broken, Compared, Observation,
    Outcome, Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};
use crate::support::TestTime;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const WAIT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Signal {
  NotAsked,
  Asked,
  Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Delivery {
  who: usize,
  place: usize,
  element: i64,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
struct Seen {
  producer: Signal,
  #[serde(default)]
  call: Call,
  #[serde(skip)]
  called_at_rest: bool,
  received: BTreeSet<Delivery>,
  completed: BTreeSet<usize>,
  failed: BTreeSet<usize>,
  stopped: BTreeSet<usize>,
}

impl Default for Seen {
  fn default() -> Self {
    Self {
      producer: Signal::NotAsked,
      call: Call::default(),
      called_at_rest: false,
      received: BTreeSet::new(),
      completed: BTreeSet::new(),
      failed: BTreeSet::new(),
      stopped: BTreeSet::new(),
    }
  }
}

impl Observation for Seen {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [
      ("producer", self.producer != other.producer),
      ("call", self.call != other.call || self.called_at_rest != other.called_at_rest),
      ("received", self.received != other.received),
      ("completed", self.completed != other.completed),
      ("failed", self.failed != other.failed),
      ("stopped", self.stopped != other.stopped),
    ];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

#[derive(Deserialize)]
struct Choice {
  who: usize,
}

enum Answer {
  Choose(u64),
  Drop,
  Fail,
}

enum ProducerCmd {
  Push(i64),
  Complete,
  Fail,
  Sync,
}

enum ConsumerCmd {
  Pull(usize),
  Cancel,
  Sync,
}

#[derive(Default)]
struct Received {
  started: bool,
  synced: bool,
  stopped: bool,
  shell_dropped: bool,
  asked: bool,
  cancelled: bool,
  wanted: usize,
  got: Vec<i64>,
  /// Whether the stream failed, once it has ended.
  end: Option<bool>,
}

/// Counts the messages that the actors of a system are sent, before they are in a mailbox.
#[derive(Default)]
struct SentMessages(AtomicUsize);

impl SentMessages {
  fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl MessageDispatcherInterceptor for SentMessages {
  fn dispatch(&self, _receiver: &ActorRef) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// What the actors tell the walk.
enum Report {
  /// The partitioner is called, and holds the hub until the walk answers.
  Question(Call),
  /// `actor` has handled every message that it got before the fence of this round.
  Fenced { round: usize, actor: ActorRef, runs: bool },
}

#[derive(Clone)]
struct Peer {
  inner: Arc<(Mutex<Received>, Condvar)>,
}

impl Peer {
  fn new() -> Self {
    Self { inner: Arc::new((Mutex::new(Received::default()), Condvar::new())) }
  }

  fn events(&self) -> MutexGuard<'_, Received> {
    self.inner.0.lock().expect("peer lock")
  }

  fn update(&self, f: impl FnOnce(&mut Received)) {
    {
      let mut guard = self.inner.0.lock().expect("peer lock");
      f(&mut guard);
    }
    self.inner.1.notify_all();
  }

  fn wait_for(&self, timeout: Duration, mut pred: impl FnMut(&Received) -> bool) -> bool {
    let deadline = Instant::now() + TestTime::dilated(timeout);
    let mut guard = self.inner.0.lock().expect("peer lock");
    while !pred(&guard) {
      let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
        return false;
      };
      let (next, res) = self.inner.1.wait_timeout(guard, remaining).expect("peer condvar");
      guard = next;
      if res.timed_out() && !pred(&guard) {
        return false;
      }
    }
    true
  }
}

/// Signals `shell_dropped` when the hosting `ActorGraphInterpreter` drops the completed or aborted
/// shell (strictly after every stage's `post_stop` has run).
struct DropSignal(Peer);

impl Drop for DropSignal {
  fn drop(&mut self) {
    self.0.update(|r| r.shell_dropped = true);
  }
}

struct ProducerOutHandler {
  peer: Peer,
  _drop_signal: DropSignal,
}

impl OutHandler for ProducerOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.peer.update(|r| r.asked = true);
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.peer.update(|r| r.cancelled = true);
    Ok(())
  }
}

struct ConsumerInHandler {
  peer: Peer,
  _drop_signal: DropSignal,
}

impl InHandler for ConsumerInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    let need_pull = {
      let mut events = self.peer.events();
      events.got.push(element);
      events.wanted > events.got.len()
    };
    self.peer.inner.1.notify_all();
    if need_pull {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.peer.update(|r| r.end = Some(false));
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.peer.update(|r| r.end = Some(true));
    Ok(())
  }
}

#[derive(PartialEq, Eq)]
enum Downstream {
  Stays,
  CancelsAtTheStart,
}

struct Consumer {
  actor: ActorRef,
  peer: Peer,
  cb: AsyncCallback<ConsumerCmd>,
  shown: usize,
  shows_end: bool,
}

struct WalkSession {
  hub_materializer: StreamMaterializer,
  consumer_materializer: StreamMaterializer,
  hub_actor: ActorRef,
  producer_peer: Peer,
  producer_cb: AsyncCallback<ProducerCmd>,
  source: PartitionHubSource<i64>,
  consumers: Vec<Consumer>,
  given: i64,
  hub_was_stopped: bool,
  sent: Arc<SentMessages>,
  /// The hub and the consumers whose actors may still handle messages.
  running: Vec<ActorRef>,
  /// How often the walk has put a fence into the mailboxes.
  round: usize,
  report: Sender<Report>,
  reports: Receiver<Report>,
  answers: Option<Sender<Answer>>,
  question: Option<Call>,
  seen: Seen,
}

impl WalkSession {
  fn new(system: &ActorSystem, sent: &Arc<SentMessages>, start_after: usize, buffer: usize, picks: Picks<'_>) -> Self {
    let hub_materializer =
      StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(system).expect("hub supervisor"));
    let consumer_materializer =
      StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(system).expect("consumer supervisor"));

    let (report, reports) = mpsc::channel();
    let (answer_tx, answer_rx) = mpsc::channel();
    let of_partitioner = Mutex::new(Some((report.clone(), answer_rx)));
    let partitioner = move || {
      let (report, answer_rx) =
        of_partitioner.lock().expect("partitioner channels").take().expect("one hub is started");
      move |consumers: &ConsumerInfo<'_>, element: &i64| ask_the_walk(consumers, *element, &report, &answer_rx)
    };
    let hub = PartitionHub::stateful(partitioner, start_after, buffer).expect("a valid buffer size");
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (hub_logic, source) =
      hub.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");

    let producer_peer = Peer::new();
    let mut producer = StageLogic::new(vec![], vec![0]);
    producer.set_out_handler(
      0,
      Box::new(ProducerOutHandler { peer: producer_peer.clone(), _drop_signal: DropSignal(producer_peer.clone()) }),
    );
    let peer_for_start = producer_peer.clone();
    producer.set_pre_start(move |_cx| {
      peer_for_start.update(|r| r.started = true);
      Ok(())
    });
    let peer_for_stop = producer_peer.clone();
    producer.set_post_stop(move || {
      peer_for_stop.update(|r| r.stopped = true);
    });
    let peer_for_cmd = producer_peer.clone();
    let producer_cb = producer.async_callback(move |cx, cmd| {
      match cmd {
        | ProducerCmd::Push(element) => {
          if !cx.is_closed_out(OUT) {
            cx.push(OUT, element).map_err(StreamError::from_protocol)?;
          }
        },
        | ProducerCmd::Complete => {
          if !cx.is_closed_out(OUT) {
            cx.complete(OUT);
          }
        },
        | ProducerCmd::Fail => {
          if !cx.is_closed_out(OUT) {
            cx.fail(OUT, StreamError::from_message("the replay lets the producer fail"));
          }
        },
        | ProducerCmd::Sync => {
          peer_for_cmd.update(|r| r.synced = true);
        },
      }
      Ok(())
    });

    let interpreter =
      GraphInterpreter::new(vec![producer, hub_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    let hub_actor = hub_materializer.materialize_interpreter(interpreter, None).expect("host hub actor");

    assert!(producer_peer.wait_for(WAIT, |r| r.started), "hub island did not start on multi-thread dispatcher");
    producer_cb.invoke(ProducerCmd::Sync);
    assert!(
      producer_peer.wait_for(WAIT, |r| r.synced || r.stopped),
      "hub island did not finish pre_start on multi-thread dispatcher"
    );

    let mut session = Self {
      hub_materializer,
      consumer_materializer,
      running: vec![hub_actor.clone()],
      hub_actor,
      producer_peer,
      producer_cb,
      source,
      consumers: Vec::new(),
      given: 0,
      hub_was_stopped: false,
      sent: sent.clone(),
      round: 0,
      report,
      reports,
      answers: Some(answer_tx),
      question: None,
      seen: Seen::default(),
    };

    let more = picks.get::<i64>("more");
    if let Ok(more_usize) = usize::try_from(more) {
      session.join(Downstream::Stays);
      if more_usize > 0 {
        session.ask(0, more_usize);
      }
    }
    session.await_rest();
    session.show_producer();
    session
  }

  fn teardown(&mut self) {
    // Unblock any partitioner waiting for an answer before shutting down materializers.
    drop(self.answers.take());
    self.hub_materializer.shutdown();
    self.consumer_materializer.shutdown();
  }

  fn join(&mut self, user: Downstream) {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, _) =
      self.source.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a consumer");
    let peer = Peer::new();
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream
      .set_in_handler(0, Box::new(ConsumerInHandler { peer: peer.clone(), _drop_signal: DropSignal(peer.clone()) }));
    let peer_for_start = peer.clone();
    if user == Downstream::CancelsAtTheStart {
      downstream.set_pre_start(move |cx| {
        cx.cancel(IN, None);
        peer_for_start.update(|r| r.started = true);
        Ok(())
      });
    } else {
      downstream.set_pre_start(move |_cx| {
        peer_for_start.update(|r| r.started = true);
        Ok(())
      });
    }
    let peer_for_stop = peer.clone();
    downstream.set_post_stop(move || {
      peer_for_stop.update(|r| r.stopped = true);
    });
    let peer_for_cmd = peer.clone();
    let cb = downstream.async_callback(move |cx, cmd| {
      match cmd {
        | ConsumerCmd::Pull(more) => {
          peer_for_cmd.update(|r| r.wanted += more);
          if more > 0 && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
            cx.pull(IN).map_err(StreamError::from_protocol)?;
          }
        },
        | ConsumerCmd::Cancel => {
          if !cx.is_closed_in(IN) {
            cx.cancel(IN, None);
          }
        },
        | ConsumerCmd::Sync => {
          peer_for_cmd.update(|r| r.synced = true);
        },
      }
      Ok(())
    });
    let interpreter = GraphInterpreter::new(vec![logic, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    let actor = self.consumer_materializer.materialize_interpreter(interpreter, None).expect("host consumer actor");

    if user == Downstream::CancelsAtTheStart {
      assert!(peer.wait_for(WAIT, |r| r.shell_dropped), "cancelled consumer did not stop on multi-thread dispatcher");
    } else {
      assert!(peer.wait_for(WAIT, |r| r.started), "consumer did not start on multi-thread dispatcher");
      cb.invoke(ConsumerCmd::Sync);
      assert!(
        peer.wait_for(WAIT, |r| r.synced || r.stopped || r.shell_dropped),
        "consumer did not complete on_hub_ready on multi-thread dispatcher"
      );
    }

    self.running.push(actor.clone());
    self.consumers.push(Consumer { actor, peer, cb, shown: 0, shows_end: false });
  }

  fn ask(&mut self, who: usize, more: usize) {
    if more > 0 {
      self.consumers[who].cb.invoke(ConsumerCmd::Pull(more));
    }
  }

  fn give(&mut self) {
    let was_asked = {
      let mut events = self.producer_peer.events();
      let asked = events.asked;
      if asked {
        events.asked = false;
      }
      asked
    };
    if was_asked {
      self.seen.producer = Signal::NotAsked;
      let element = self.given;
      self.given += 1;
      self.producer_cb.invoke(ProducerCmd::Push(element));
    }
  }

  fn end_producer(&mut self, cmd: ProducerCmd) {
    self.forget_demand();
    self.producer_cb.invoke(cmd);
  }

  fn forget_demand(&mut self) {
    self.producer_peer.events().asked = false;
    self.seen.producer = Signal::NotAsked;
  }

  fn show_producer(&mut self) {
    let events = self.producer_peer.events();
    if events.cancelled {
      self.seen.producer = Signal::Cancelled;
    } else if events.asked {
      self.seen.producer = Signal::Asked;
    }
  }

  fn show_element(&mut self, who: usize) -> bool {
    let consumer = &mut self.consumers[who];
    let Some(&element) = consumer.peer.events().got.get(consumer.shown) else {
      return false;
    };
    self.seen.received.insert(Delivery { who, place: consumer.shown, element });
    consumer.shown += 1;
    true
  }

  fn show_end(&mut self, who: usize) {
    let consumer = &mut self.consumers[who];
    let Some(failed) = consumer.peer.events().end.filter(|_| !consumer.shows_end) else {
      return;
    };
    consumer.shows_end = true;
    let ended = match (self.hub_was_stopped, failed) {
      | (true, _) => &mut self.seen.stopped,
      | (false, true) => &mut self.seen.failed,
      | (false, false) => &mut self.seen.completed,
    };
    ended.insert(who);
  }

  /// Returns once only the walk can make the actors go on: their mailboxes are empty, and none
  /// handles a message, except for a hub whose partitioner waits for an answer.
  ///
  /// It fences all mailboxes twice. After the first round, whatever an actor did before is done, so
  /// what it sent is in a mailbox. After the second round that is handled too. If nothing but the
  /// fences was sent meanwhile, nothing is left. The limit is for actors that never rest, which is
  /// an error.
  fn await_rest(&mut self) {
    let deadline = Instant::now() + TestTime::dilated(WAIT);
    loop {
      let before = self.sent.count();
      let fences = self.fence(deadline).and_then(|first| Some(first + self.fence(deadline)?));
      if fences.is_some_and(|fences| self.sent.count() - before == fences) {
        return;
      }
      assert!(Instant::now() < deadline, "the actors never come to rest");
    }
  }

  /// Puts a fence into the mailbox of each actor, and returns their number once all are handled.
  /// Returns `None` if meanwhile an actor turned out to have ended, or the partitioner was called.
  fn fence(&mut self, deadline: Instant) -> Option<usize> {
    self.round += 1;
    let round = self.round;
    let hub_waits = self.question.is_some();
    let mut fenced = self.running.clone();
    fenced.retain(|actor| !(hub_waits && *actor == self.hub_actor));
    let fences = fenced.len();
    for actor in &fenced {
      let (report, asked) = (self.report.clone(), actor.clone());
      // The cell answers by itself, also while the stages of its island have completed.
      actor.ask(Identify::new(round)).into_on_complete(move |answer| {
        let runs = answer.is_ok_and(|identity| {
          identity.downcast_ref::<ActorIdentity>().is_some_and(|identity| identity.actor_ref().is_some())
        });
        report.send(Report::Fenced { round, actor: asked, runs }).ok();
      });
    }
    while !fenced.is_empty() {
      let left = deadline.saturating_duration_since(Instant::now());
      match self.reports.recv_timeout(left).expect("the actors never come to rest") {
        | Report::Question(call) => {
          self.question = Some(call);
          return None;
        },
        // The hub was held by its partitioner in that round.
        | Report::Fenced { round: earlier, .. } if earlier != round => {},
        | Report::Fenced { actor, runs, .. } => {
          if !runs {
            self.running.retain(|other| *other != actor);
            return None;
          }
          fenced.retain(|other| *other != actor);
        },
      }
    }
    Some(fences)
  }

  fn answer(&mut self, answer: Answer) {
    self.await_rest();
    if let Some(call) = self.question.take() {
      self.seen.call = call;
      if let Some(tx) = &self.answers {
        tx.send(answer).expect("the partitioner waits for its answer");
      }
    }
  }

  fn reveal_all(&mut self) {
    for who in 0..self.consumers.len() {
      while self.show_element(who) {}
      self.show_end(who);
    }
    self.show_producer();
    self.seen.called_at_rest = self.question.is_some();
  }
}

impl Drop for WalkSession {
  fn drop(&mut self) {
    self.teardown();
  }
}

fn ask_the_walk(
  consumers: &ConsumerInfo<'_>,
  element: i64,
  report: &Sender<Report>,
  answered: &Receiver<Answer>,
) -> Result<Option<u64>, StreamError> {
  let ids: Vec<u64> = consumers.consumer_ids().collect();
  let shown = ids.iter().map(|&id| Ok(Shown { id, queue_size: consumers.queue_size(id)? }));
  let call = Call {
    element,
    consumers: shown.collect::<Result<_, StreamError>>()?,
    ascending: ids.windows(2).all(|pair| pair[0] < pair[1]),
  };
  report.send(Report::Question(call)).ok();
  match answered.recv() {
    | Ok(Answer::Choose(id)) => Ok(Some(id)),
    | Ok(Answer::Fail) => Err(StreamError::from_message("the replay lets the partitioner fail")),
    | Ok(Answer::Drop) | Err(_) => Ok(None),
  }
}

fn start_pooled(name: &str, sent: &Arc<SentMessages>) -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  let executors = [
    (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("default")),
    (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("internal")),
  ];
  let dispatchers = executors
    .into_iter()
    .fold(Dispatchers::with_defaults(), |all, (id, factory)| all.with_executor(id, factory, Throughput::new(5)))
    .with_interceptor(DEFAULT_DISPATCHER_ID, sent.clone());
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, boundary, setup)
}

struct MultiThreadPartition {
  system: ActorSystem,
  sent: Arc<SentMessages>,
  session: Option<WalkSession>,
}

impl MultiThreadPartition {
  fn new() -> Self {
    let sent = Arc::default();
    Self { system: start_pooled("PartitionHubMultiThreadMbt", &sent), sent, session: None }
  }

  fn session(&mut self) -> &mut WalkSession {
    self.session.as_mut().expect("the walk has started")
  }
}

impl Drop for MultiThreadPartition {
  fn drop(&mut self) {
    drop(self.session.take());
    self.system.terminate();
  }
}

impl Stage for MultiThreadPartition {
  type Observation = Seen;

  const HUB_ACTIONS: &'static [&'static str] = &[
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
  ];

  fn start(&mut self, picks: Picks<'_>) {
    drop(self.session.take());
    let (start_after, buffer) = (picks.get("startAfter"), picks.get("buffer"));
    self.session = Some(WalkSession::new(&self.system, &self.sent, start_after, buffer, picks));
  }

  fn settle(&mut self, _expected: &Seen) {
    let session = self.session();
    session.await_rest();
    session.reveal_all();
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    let who = || picks.get::<usize>("who");
    match action {
      // Nobody sees these.
      | "hubAttaches" | "hubRemoves" => {},
      | "hubAsks" | "hubCancels" => {
        let session = self.session();
        session.await_rest();
        session.show_producer();
      },
      | "hubDelivers" => {
        let session = self.session();
        session.await_rest();
        session.show_element(picks.get::<Choice>("w").who);
      },
      | "hubConcludes" => {
        let session = self.session();
        session.await_rest();
        session.show_end(who());
      },
      | "partitionerChooses" | "partitionerNamesStranger" => {
        self.session().answer(Answer::Choose(picks.get("who")));
      },
      | "partitionerDrops" => self.session().answer(Answer::Drop),
      | "partitionerThrows" => self.session().answer(Answer::Fail),
      | "producerGives" => self.session().give(),
      | "producerCompletes" => self.session().end_producer(ProducerCmd::Complete),
      | "producerFails" => self.session().end_producer(ProducerCmd::Fail),
      | "hubIsStopped" => {
        let hub_actor = self.session().hub_actor.clone();
        self.session().hub_was_stopped = true;
        self.session().forget_demand();
        self.system.stop(&hub_actor);
        assert!(
          self.session().producer_peer.wait_for(WAIT, |r| r.shell_dropped),
          "hub actor did not stop on multi-thread dispatcher"
        );
      },
      | "consumerJoins" => self.session().join(Downstream::Stays),
      | "cancelledConsumerJoins" => self.session().join(Downstream::CancelsAtTheStart),
      | "consumerAsks" => self.session().ask(who(), picks.get("more")),
      | "consumerCancels" => {
        let idx = who();
        let session = self.session();
        session.consumers[idx].cb.invoke(ConsumerCmd::Cancel);
        assert!(
          session.consumers[idx].peer.wait_for(WAIT, |r| r.shell_dropped),
          "cancelled consumer did not stop on multi-thread dispatcher"
        );
      },
      | "consumerFails" => {
        let idx = who();
        let actor = self.session().consumers[idx].actor.clone();
        self.system.stop(&actor);
        assert!(
          self.session().consumers[idx].peer.wait_for(WAIT, |r| r.shell_dropped),
          "failed consumer did not stop on multi-thread dispatcher"
        );
      },
      | other => panic!("no user performs `{other}`"),
    }
  }

  fn observation(&self) -> Seen {
    self.session.as_ref().expect("the walk has started").seen.clone()
  }
}

impl Driver for Replay<MultiThreadPartition> {
  type State = Compared<Seen>;

  fn config() -> Config {
    observed()
  }

  fn step(&mut self, step: &Step) -> Replayed {
    self.play(step);
    Ok(())
  }
}

const WALKS: Walks = Walks {
  path: "specs/interface/partition_hub_contract.qnt",
  spec: "partition_hub_contract",
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay(walks: Walks) -> Outcome<Seen> {
  if is_cache_mode() {
    return replay_cached_walks(walks, MultiThreadPartition::new);
  }
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| {
    if walks.broken.is_some() && log.has_divergence() {
      return Ok(());
    }
    run_test(Replay::new(MultiThreadPartition::new(), walks, &log), run)
  });
  live_outcome(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_partition_hub_keeps_the_contract_on_multi_thread_actor_system() {
  replay(WALKS).assert_agreement(&[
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
  assert_each_is_caught(WALKS, &BROKEN_SCHEDULING, replay);
}
