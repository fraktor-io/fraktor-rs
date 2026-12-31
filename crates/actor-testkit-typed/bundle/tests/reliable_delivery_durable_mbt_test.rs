// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the contract for a durable queue on a producer controller whose queue answers, fails and stops
//! when a walk says so (#434).

use std::{
  iter::from_fn,
  mem::take,
  result::Result as StdResult,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{logging::LogLevel, supervision::ActorError},
  drop_one_by_one::DropOneByOne,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  delivery::{
    durable_producer_queue::{Command, State, StoreMessageSentAck, NO_QUALIFIER},
    ConsumerController, MessageWithConfirmation, ProducerControllerSettings, RequestNext,
  },
};
use fraktor_testkit_itf::replay::{ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::{Deserialize, Deserializer};

use super::{
  reliable_delivery_chunked_path::read,
  reliable_delivery_durable_path::DurablePath,
  reliable_delivery_durable_queue_mbt_test::{Qualifier, Queue, Sent},
  reliable_delivery_path::{field, number, Heard, Inbox, NEVER, TICK},
  reliable_delivery_walk::{
    divergences, mutant_copy, pick, replay_cached, replay_cached_mutant, Divergence, Snapshot, Walk, WalkDriver,
  },
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_delivery_durable_queue_contract.qnt";
const SEED: &str = "0x4343";
const TIMEOUT: Duration = Duration::from_millis(100);
/// `ATTEMPTS` of the contract.
const ATTEMPTS: u32 = 3;

/// A message or a chunk that the controller sent.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Piece {
  seq_nr: u64,
  is_first: bool,
  begins: bool,
  ends: bool,
  ack: bool,
}

/// A message or a chunk that the controller stores. The queue does not learn the mark of the first one.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Stored {
  seq_nr: u64,
  begins: bool,
  ends: bool,
  ack: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Asked {
  LoadState,
  StoreMessageSent(Stored),
  StoreMessageConfirmed(u64),
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Demand {
  #[default]
  NoDemand,
  #[serde(rename_all = "camelCase")]
  RequestNext { current_seq_nr: u64, confirmed_seq_nr: u64 },
}

/// What the environment of the controller saw in one step.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Seen {
  commands: Vec<Asked>,
  sent: Vec<Piece>,
  demand: Demand,
  replies: Vec<u64>,
}

/// Which phase it is shows only when the controller has failed.
#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Loading,
  Loaded,
  Active,
  Failed,
}

impl Piece {
  fn read(message: &ConsumerController<String>) -> Self {
    let text = format!("{message:?}");
    let ack = field(&text, " ack: ") == "true";
    if text.contains("message: Message(") {
      let is_first = field(&text, " first: ") == "true";
      return Self { seq_nr: number(&text, "seq_nr: "), is_first, begins: true, ends: true, ack };
    }
    let chunk = read(message);
    Self { seq_nr: chunk.seq, is_first: chunk.mark, begins: chunk.begins, ends: chunk.ends, ack }
  }
}

fn has_failed<'de, D: Deserializer<'de>>(phase: D) -> StdResult<bool, D::Error> {
  Phase::deserialize(phase).map(|phase| matches!(phase, Phase::Failed))
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  queue: Queue,
  pending: bool,
  #[serde(rename = "phase", deserialize_with = "has_failed")]
  failed: bool,
  seen: Seen,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  state: Observed,
}

/// What the queue has when a walk starts.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Content {
  EmptyQueue,
  TwoUnconfirmed,
  PartialMessage,
  NothingUnconfirmed,
}

impl Content {
  fn state(self) -> State<String> {
    let (current_seq_nr, confirmed, unconfirmed) = match self {
      | Self::EmptyQueue => return State::empty(),
      | Self::TwoUnconfirmed => (5, 2, vec![stored(3, true, true), stored(4, true, true)]),
      | Self::PartialMessage => (6, 2, vec![stored(3, true, true), stored(4, true, false), stored(5, false, false)]),
      | Self::NothingUnconfirmed => (5, 4, Vec::new()),
    };
    let mut state = State { current_seq_nr, ..State::empty().confirmed(confirmed, NO_QUALIFIER, 0) };
    state.unconfirmed.extend(unconfirmed.into_iter().map(Into::into));
    state
  }
}

/// The text of a message or a chunk is the character that stands for its sequence.
fn stored(seq_nr: u8, is_first_chunk: bool, is_last_chunk: bool) -> Sent {
  let (content, seq_nr) = (seq_nr, seq_nr.into());
  let qualifier = Qualifier::NoQualifier;
  Sent { seq_nr, content, ack: false, qualifier, timestamp_millis: 0, is_first_chunk, is_last_chunk }
}

/// How a walk ends the queue.
#[derive(Clone, Copy)]
enum End {
  Fail,
  Stop,
}

/// The storage of the queue, and the command that it has not answered.
struct Script {
  state: State<String>,
  pending: Option<Command<String>>,
  commands: Vec<Asked>,
  queue: Option<ActorRef<Command<String>>>,
  end: Option<End>,
}

type SharedScript = Arc<Mutex<Script>>;

impl Script {
  fn new(state: State<String>) -> Self {
    Self { state, pending: None, commands: Vec::new(), queue: None, end: None }
  }

  fn start(&mut self, queue: ActorRef<Command<String>>) {
    self.state = self.state.clone().cleanup_partial_chunked_messages();
    (self.pending, self.queue) = (None, Some(queue));
  }

  fn handle(&mut self, command: Command<String>) {
    self.commands.push(match &command {
      | Command::LoadState { .. } => Asked::LoadState,
      | Command::StoreMessageSent { sent, .. } => Asked::StoreMessageSent(Stored {
        seq_nr: sent.seq_nr,
        begins: sent.is_first_chunk(),
        ends: sent.is_last_chunk(),
        ack: sent.ack,
      }),
      | Command::StoreMessageConfirmed { seq_nr, .. } => Asked::StoreMessageConfirmed(*seq_nr),
    });
    if let Command::StoreMessageConfirmed { seq_nr, confirmation_qualifier, .. } = command {
      self.state = self.state.clone().confirmed(seq_nr, confirmation_qualifier, 0);
    } else {
      self.pending = Some(command);
    }
  }

  /// Handles the command that waits, and returns it for an answer. A message that the queue has
  /// already is not stored twice.
  fn finish(&mut self) -> Command<String> {
    let command = self.pending.take().expect("a command waits");
    if let Command::StoreMessageSent { sent, .. } = &command {
      if sent.seq_nr == self.state.current_seq_nr {
        self.state = self.state.clone().add_message_sent(sent.clone().with_timestamp_millis(0));
      }
    }
    command
  }
}

fn scripted_queue(script: SharedScript) -> Behavior<Command<String>> {
  let queue = Behaviors::setup(move |ctx| {
    script.lock().expect("script").start(ctx.self_ref());
    let script = Arc::clone(&script);
    Behaviors::try_receive_message(move |command| {
      let mut script = script.lock().expect("script");
      match script.end.take() {
        | Some(End::Fail) => return Err(ActorError::message("the queue fails")),
        | Some(End::Stop) => return Ok(Behaviors::stopped()),
        | None => script.handle(command),
      }
      Ok(Behaviors::same())
    })
  });
  Behaviors::supervise(queue).on_failure_any(SupervisorStrategy::restart())
}

struct DurableWalk<const WORKERS: bool = false> {
  path: DurablePath,
  script: SharedScript,
  demand: Option<RequestNext<String>>,
  replies: Inbox<u64>,
  seen: Seen,
}

impl<const WORKERS: bool> DurableWalk<WORKERS> {
  fn with(content: Content) -> Self {
    let script = Arc::new(Mutex::new(Script::new(content.state())));
    let settings = ProducerControllerSettings {
      chunk_large_messages_bytes: 1,
      durable_queue_request_timeout: TIMEOUT,
      durable_queue_retry_attempts: ATTEMPTS,
      resend_first_interval: NEVER,
    };
    let path = DurablePath::start("ReliableDeliveryDurableMbt", scripted_queue(Arc::clone(&script)), settings, WORKERS);
    // The queue fails on purpose, and every failure would print a stack.
    path.kit.system().classic().event_stream().set_log_level(LogLevel::Off);
    let replies = Inbox::new(&path.kit);
    let mut walk = Self { path, script, demand: None, replies, seen: Seen::default() };
    walk.look();
    walk
  }

  /// Takes what the controller did since the last step.
  fn look(&mut self) {
    self.seen = Seen {
      commands: take(&mut self.script.lock().expect("script").commands),
      sent: self.path.sent().iter().map(Piece::read).collect(),
      demand: Demand::NoDemand,
      replies: from_fn(|| self.replies.take()).collect(),
    };
    if let Some(request) = self.path.requests.take() {
      assert!(self.path.requests.take().is_none(), "one step asks once for a message");
      self.seen.demand =
        Demand::RequestNext { current_seq_nr: request.current_seq_nr, confirmed_seq_nr: request.confirmed_seq_nr };
      self.demand = Some(request);
    }
  }

  fn send(&self, count: u8, ack: bool) {
    let request = self.demand.as_ref().expect("the producer was asked for a message");
    let first = u8::try_from(request.current_seq_nr).expect("a short walk");
    let message: String = (first..first + count).map(char::from).collect();
    if ack {
      let reply_to = self.replies.actor_ref.clone();
      request.ask_next_to.tell(MessageWithConfirmation { message, reply_to });
    } else {
      request.send_next_to.tell(message);
    }
    self.path.elapse(Duration::ZERO);
  }

  fn send_without_demand(&self) {
    let request = self.demand.as_ref().expect("a previous request supplies the send reference");
    let seq_nr = self.script.lock().expect("script").state.current_seq_nr;
    request.send_next_to.tell(char::from(u8::try_from(seq_nr).expect("a short walk")).to_string());
    self.path.elapse(Duration::ZERO);
  }

  fn late_confirmation(&self, by_request: bool) {
    let seq_nr = self.script.lock().expect("script").state.unconfirmed.last().expect("held message").seq_nr;
    let command = if by_request {
      Heard::Request { confirmed: seq_nr, through: 10, support_resend: true, via_timeout: false }
    } else {
      Heard::Ack(seq_nr)
    };
    self.path.hears_previous(&command);
  }

  fn answer(&self) {
    let mut script = self.script.lock().expect("script");
    let command = script.finish();
    match command {
      | Command::LoadState { reply_to } => reply_to.tell(script.state.clone()),
      | Command::StoreMessageSent { sent, reply_to } => {
        reply_to.tell(StoreMessageSentAck { stored_seq_nr: sent.seq_nr });
      },
      | Command::StoreMessageConfirmed { .. } => panic!("a confirmation does not wait"),
    }
    drop(script);
    self.path.elapse(Duration::ZERO);
  }

  /// Ends the queue on the next command, which gets no answer.
  fn end(&self, end: End) {
    let mut script = self.script.lock().expect("script");
    (script.pending, script.end) = (None, Some(end));
    let queue = script.queue.clone().expect("the queue runs");
    drop(script);
    queue.tell(Command::LoadState { reply_to: Inbox::new(&self.path.kit).actor_ref });
    self.path.elapse(Duration::ZERO);
  }

  fn replace(&mut self) {
    let state = self.script.lock().expect("script").state.clone();
    self.script = Arc::new(Mutex::new(Script::new(state)));
    self.path.replace(scripted_queue(Arc::clone(&self.script)));
    self.demand = None;
  }
}

impl<const WORKERS: bool> Walk for DurableWalk<WORKERS> {
  type Observation = Observation;

  fn begin() -> Self {
    Self::with(Content::EmptyQueue)
  }

  fn begin_at(init: &dyn StepView) -> Self {
    Self::with(pick(init, "content"))
  }

  fn perform(&mut self, action: &str) -> bool {
    match action {
      | "producerStarts" | "producerStartsAgain" => self.path.start_producer(),
      | "consumerRegisters" => self.path.register_consumer(),
      | "replaceConsumer" => self.path.replace_consumer(),
      | "sendWithoutDemand" => self.send_without_demand(),
      | "queueAnswers" => self.answer(),
      | "answerIsLost" => drop(self.script.lock().expect("script").finish()),
      | "queueRestarts" => self.end(End::Fail),
      | "queueTimesOut" => self.path.elapse(TIMEOUT + TICK),
      | "queueStops" => self.end(End::Stop),
      | "controllerIsReplaced" => self.replace(),
      | _ => return false,
    }
    self.look();
    true
  }

  fn perform_step(&mut self, step: &dyn StepView) -> bool {
    match step.action_taken() {
      | "anySent" => self.send(pick(step, "count"), pick(step, "ack")),
      | "lateConfirmation" => self.late_confirmation(pick(step, "byRequest")),
      | "anyRequest" => self.path.hears(&Heard::Request {
        confirmed: pick(step, "seqNr"),
        through: pick(step, "upTo"),
        support_resend: pick(step, "supportResend"),
        via_timeout: pick(step, "viaTimeout"),
      }),
      | "anyAck" => self.path.hears(&Heard::Ack(pick(step, "seqNr"))),
      | action => return self.perform(action),
    }
    self.look();
    true
  }

  fn observe(&self) -> Observation {
    let failed = self.path.has_stopped();
    let script = self.script.lock().expect("script");
    let pending = script.pending.is_some() && !failed;
    Observation { state: Observed { queue: (&script.state).into(), pending, failed, seen: self.seen.clone() } }
  }
}

impl<const WORKERS: bool> Driver for WalkDriver<DurableWalk<WORKERS>> {
  type State = Snapshot<Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str) -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_durable_queue_contract".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("typed_delivery_durable_queue_contract".to_owned()),
      init: None,
      step: Some("walk".to_owned()),
      max_samples: Some(60),
      max_steps: Some(40),
      seed: SEED.to_owned(),
    },
  }
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn run_mbt<const WORKERS: bool>(mode: ReplayMode, spec: &str, driver: WalkDriver<DurableWalk<WORKERS>>) -> Result {
  let config = config(spec);
  if mode == ReplayMode::Cache {
    return replay_cached(&config, driver);
  }
  run_test(driver, config)
}

fn assert_rejects_mutants(
  mode: ReplayMode,
  spec: &str,
  name: &str,
  from: &str,
  to: &str,
  driver: WalkDriver<DurableWalk>,
) -> Result {
  if mode == ReplayMode::Cache {
    return replay_cached_mutant(spec, name, driver);
  }
  let copy = mutant_copy(spec, from, to);
  run_mbt(mode, copy.path().to_str().expect("a UTF-8 path"), driver)
}

fn mutant(mode: ReplayMode, name: &str, from: &str, to: &str) -> Vec<Divergence<Observation>> {
  let (driver, judge) = WalkDriver::judging();
  let replayed = assert_rejects_mutants(mode, SPEC, name, from, to, driver);
  divergences(replayed, &judge)
}

/// The first divergences, with the action, the model and the controller of each.
fn rejected(mode: ReplayMode, name: &str, from: &str, to: &str) -> Vec<(String, Observed, Observed)> {
  let divergences = mutant(mode, name, from, to).into_iter();
  divergences.map(|Divergence { action, model, actual }| (action, model.state, actual.state)).collect()
}

fn matches_the_model(mode: ReplayMode) {
  run_mbt(mode, SPEC, WalkDriver::<DurableWalk>::default())
    .expect("the controller matches typed_delivery_durable_queue_contract.qnt");
}

// ProducerControllerImpl.scala:240-262, 319-344
fn a_restart_keeps_unconfirmed_messages(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "unconfirmed_lost_on_restart",
    "unconfirmed: queue.unconfirmed.foldl(",
    "unconfirmed: queue.unconfirmed.slice(0, 0).foldl(",
  );
  for (action, model, actual) in divergences {
    assert!(["producerStarts", "consumerRegisters", "queueAnswers"].contains(&action.as_str()), "{action}");
    assert_eq!((&model.seen.sent[..], &actual.seen.demand), (&[][..], &Demand::NoDemand));
    let [first] = &actual.seen.sent[..] else { panic!("the runtime sends the first unconfirmed message: {actual:?}") };
    assert!(first.is_first && first.seq_nr == actual.queue.unconfirmed[0].seq_nr, "{actual:?}");
  }
}

// ProducerControllerImpl.scala:245, 256
fn a_restart_goes_on_with_the_stored_sequence(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "sequence_behind_the_confirmation",
    "    currentSeqNr: queue.currentSeqNr,\n",
    "    currentSeqNr: queue.highestConfirmedSeqNr + 1,\n",
  );
  let mut reused = 0;
  for (action, model, actual) in divergences {
    let Demand::RequestNext { current_seq_nr, .. } = actual.seen.demand else {
      panic!("{action}: the runtime asks for a message: {actual:?}");
    };
    assert_eq!(current_seq_nr, actual.queue.current_seq_nr, "{action}: the runtime goes on behind the queue");
    // Without resending, the window of the mutant can stay closed.
    if let Demand::RequestNext { current_seq_nr: again, .. } = model.seen.demand {
      assert!(again < current_seq_nr, "{action}: the mutant gives a stored sequence away again: {again}");
      reused += 1;
    }
  }
  assert!(reused > 0, "the mutant gives a stored sequence away again");
}

// DurableProducerQueue.scala:104-133, TestDurableProducerQueue.scala:41
fn a_restart_drops_incomplete_messages(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "incomplete_message_loaded",
    "queue: cleanupPartialChunkedMessages(queue), pending: true",
    "queue: queue, pending: true",
  );
  for (action, model, actual) in divergences {
    assert!(["init", "controllerIsReplaced"].contains(&action.as_str()), "{action}");
    let last = model.queue.unconfirmed.last().expect("the mutant keeps the chunks");
    assert!(!last.is_last_chunk && !actual.queue.unconfirmed.contains(last), "{action}: {model:?} {actual:?}");
  }
}

// ProducerControllerImpl.scala:539-553
fn confirmations_are_stored(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "confirmation_not_stored",
    "          queue: confirmed(s.queue, seqNr, NoQualifier, 0),\n",
    "          queue: s.queue,\n",
  );
  for (action, model, actual) in divergences {
    assert!(["anyRequest", "anyAck"].contains(&action.as_str()), "{action}");
    let [Asked::StoreMessageConfirmed(seq_nr)] = actual.seen.commands[..] else {
      panic!("{action}: the runtime stores the confirmation: {actual:?}");
    };
    assert_eq!(actual.queue.highest_confirmed_seq_nr, seq_nr, "{action}");
    assert!(model.queue.highest_confirmed_seq_nr < seq_nr, "{action}: the mutant forgets {seq_nr}");
  }
}

// ProducerControllerImpl.scala:562-586
fn replies_follow_the_storage(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "reply_before_the_storage",
    "    storeMessageSent(s, {\n      ...c, replyAfterStore: c.replyAfterStore.union(replies)",
    "    storeMessageSent({ ...s, seen: { ...s.seen, replies: replies.fold([], (l, n) => l.append(n)) } }, {\n      ...c, \
     replyAfterStore: c.replyAfterStore.union(replies)",
  );
  for (action, model, actual) in divergences {
    assert_eq!((action.as_str(), &model.seen.commands), ("anySent", &actual.seen.commands));
    let [early] = model.seen.replies[..] else { panic!("the mutant replies at once: {model:?}") };
    assert!(
      actual.seen.replies.is_empty() && early >= actual.queue.current_seq_nr,
      "{early} is not stored: {actual:?}"
    );
  }
}

// ProducerControllerImpl.scala:602-638
fn a_retry_begins_with_the_first_chunk(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "retry_of_the_failed_chunk",
    "    if (piece.begins) storeMessageSent(s, c, piece, attempt)",
    "    if (true) storeMessageSent(s, c, piece, attempt)",
  );
  for (action, model, actual) in divergences {
    assert_eq!(action, "queueTimesOut");
    let [Asked::StoreMessageSent(repeated)] = &model.seen.commands[..] else {
      panic!("the mutant stores the failed chunk: {model:?}");
    };
    assert!(!repeated.begins, "{repeated:?}");
    match &actual.seen.commands[..] {
      | [Asked::StoreMessageSent(first)] => assert!(first.begins && first.seq_nr < repeated.seq_nr, "{first:?}"),
      // It has forgotten the first chunk, because the consumer wants no resending.
      | _ => assert!(actual.failed, "the runtime cannot go back: {actual:?}"),
    }
  }
}

// ProducerControllerImpl.scala:411, 449-455, 570-577
fn no_demand_fails_after_storage(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "no_demand_accepted",
    "if (not(c.requested) or c.currentSeqNr > c.requestedSeqNr) { ...s, phase: Failed }",
    "if (false) { ...s, phase: Failed }",
  );
  for (action, model, actual) in divergences {
    assert_eq!(action, "queueAnswers");
    assert_eq!(model.queue, actual.queue, "the queue has stored the message in both cases");
    let [sent] = &model.seen.sent[..] else { panic!("the mutant sends without demand: {model:?}") };
    assert_eq!(Some(sent.seq_nr), actual.queue.unconfirmed.last().map(|m| m.seq_nr));
    assert!(actual.failed && !model.failed && actual.seen.sent.is_empty(), "{actual:?}");
  }
}

// ProducerControllerImpl.scala:696-712, 562-577
fn replacement_gets_the_first_mark(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "stale_first_mark",
    "isFirst: storedPiece.begins and storedPiece.seqNr == c.firstSeqNr",
    "isFirst: storedPiece.isFirst",
  );
  for (action, model, actual) in divergences {
    assert_eq!(action, "queueAnswers");
    let [first] = &actual.seen.sent[..] else { panic!("one piece follows storage: {actual:?}") };
    assert!(first.begins && first.is_first, "{first:?}");
    assert_eq!(model.seen.sent, [Piece { is_first: false, ..first.clone() }]);
  }
}

// A replaced consumer cannot confirm messages held for its successor (#2394).
fn stale_confirmations_leave_the_queue_intact(mode: ReplayMode) {
  let divergences = rejected(
    mode,
    "stale_confirmation",
    "val confirmation = c.confirmedSeqNr",
    "val confirmation = c.unconfirmed[c.unconfirmed.length() - 1].seqNr",
  );
  for (action, model, actual) in divergences {
    assert_eq!(action, "lateConfirmation");
    let held = actual.queue.unconfirmed.last().expect("a message held for the replacement");
    assert_eq!(model.seen.commands, [Asked::StoreMessageConfirmed(held.seq_nr)]);
    assert!(actual.seen.commands.is_empty() && actual.queue.highest_confirmed_seq_nr < held.seq_nr, "{actual:?}");
    assert!(model.queue.unconfirmed.is_empty(), "the mutant deletes the held messages");
  }
}

/// The queue never answers. The controller tries the same message again, and gives up in the end.
///
/// `ProducerControllerImpl.scala:588-600`
#[test]
fn a_store_that_is_never_answered_fails_the_controller() {
  let mut walk = connected();
  walk.send(1, false);
  walk.look();
  let store = Asked::StoreMessageSent(Stored { seq_nr: 1, begins: true, ends: true, ack: false });
  for _ in 1..ATTEMPTS {
    assert_eq!((&walk.seen.commands[..], walk.path.has_stopped()), (&[store.clone()][..], false));
    assert!(walk.perform("queueTimesOut"));
  }
  assert_eq!((&walk.seen.commands[..], walk.path.has_stopped()), (&[store][..], false));
  assert!(walk.perform("queueTimesOut"));
  assert_eq!((&walk.seen.commands[..], walk.path.has_stopped()), (&[][..], true));
}

fn connected() -> DurableWalk {
  let mut walk = DurableWalk::begin();
  for action in ["producerStarts", "consumerRegisters", "queueAnswers"] {
    assert!(walk.perform(action));
  }
  walk
}

#[test]
fn a_late_confirmation_cannot_erase_messages_held_for_a_replacement() {
  for (late, restart) in [
    (Heard::Ack(4), true),
    (Heard::Ack(4), false),
    (Heard::Request { confirmed: 4, through: 6, support_resend: true, via_timeout: false }, true),
    (Heard::Request { confirmed: 4, through: 6, support_resend: true, via_timeout: false }, false),
  ] {
    let mut walk = DurableWalk::<false>::with(Content::TwoUnconfirmed);
    for action in ["producerStarts", "consumerRegisters", "queueAnswers"] {
      assert!(walk.perform(action));
    }
    let before = walk.observe().state.queue;
    walk.path.replace_consumer();
    walk.look();
    assert_eq!(walk.seen.sent[0].seq_nr, 3);
    walk.path.hears_previous(&late);
    walk.look();
    assert_eq!(walk.observe().state.queue, before, "{late:?}");
    assert!(walk.seen.commands.is_empty(), "{late:?}");
    if restart {
      for action in ["controllerIsReplaced", "producerStarts", "consumerRegisters", "queueAnswers"] {
        assert!(walk.perform(action));
      }
      assert_eq!(walk.seen.sent[0].seq_nr, 3);
    }
    walk.path.hears(&Heard::Ack(3));
    walk.look();
    assert_eq!(walk.seen.sent[0].seq_nr, 4);
    assert_eq!(walk.seen.commands, [Asked::StoreMessageConfirmed(3)]);
  }
}

#[test]
fn a_replacement_during_storage_receives_the_first_mark() {
  let mut walk = connected();
  walk.send(1, false);
  assert!(walk.perform("queueAnswers"));
  walk.path.hears(&Heard::Request { confirmed: 1, through: 4, support_resend: true, via_timeout: false });
  walk.look();
  walk.send(2, true);
  walk.path.replace_consumer();
  walk.look();
  assert!(walk.seen.sent.is_empty());
  assert!(walk.perform("queueAnswers"));
  assert_eq!(walk.seen.sent, [Piece { seq_nr: 2, is_first: true, begins: true, ends: false, ack: false }]);
  assert!(walk.perform("queueAnswers"));
  assert_eq!(walk.seen.sent, [Piece { seq_nr: 3, is_first: false, begins: false, ends: true, ack: true }]);
}

const fn request(through: u64, via_timeout: bool) -> Heard {
  Heard::Request { confirmed: 0, through, support_resend: true, via_timeout }
}

/// Both requests raise the limit and ask for a chunk (`ProducerControllerImpl.scala:503-505, 714-719`).
/// A walk handles one request at a time, so it never comes here.
#[test]
fn two_requests_at_once_store_one_chunk() {
  let mut walk = connected();
  walk.send(3, false);
  walk.look();
  assert!(walk.perform("queueAnswers"));
  assert_eq!((walk.seen.sent.len(), walk.seen.commands.len()), (1, 0), "the limit allows one chunk");
  walk.path.hears_all(&[&request(2, false), &request(3, false)]);
  walk.look();
  let second = Asked::StoreMessageSent(Stored { seq_nr: 2, begins: false, ends: false, ack: false });
  assert_eq!(walk.seen.commands, [second]);
}

/// A producer that sends without a request breaks the protocol. A consumer request during the storage
/// does not repair that (`ProducerControllerImpl.scala:449-455, 501-502`).
#[test]
fn a_message_without_demand_fails_the_controller_after_the_storage() {
  let mut walk = connected();
  walk.send(1, false);
  assert!(walk.perform("queueAnswers"));
  assert_eq!(walk.seen.demand, Demand::NoDemand);
  walk.send(1, false);
  walk.path.hears(&request(3, false));
  walk.look();
  assert_eq!((&walk.seen.demand, walk.path.has_stopped()), (&Demand::NoDemand, false));
  assert!(walk.perform("queueAnswers"));
  assert_eq!((walk.seen.sent.len(), walk.path.has_stopped()), (0, true));
}

/// The first message that the queue gives back is marked, also when it is not the one behind the
/// highest confirmation (`ProducerControllerImpl.scala:245-248`).
#[test]
fn the_first_loaded_message_is_marked_as_the_first() {
  let mut walk = DurableWalk::<false>::begin();
  walk.script.lock().expect("script").state = State {
    current_seq_nr: 5,
    highest_confirmed_seq_nr: 1,
    unconfirmed: DropOneByOne(vec![stored(3, true, true).into(), stored(4, true, true).into()]),
    ..State::empty()
  };
  for action in ["producerStarts", "consumerRegisters", "queueAnswers"] {
    assert!(walk.perform(action));
  }
  walk.path.hears(&request(5, true));
  walk.look();
  let marks: Vec<_> = walk.seen.sent.iter().map(|piece| (piece.seq_nr, piece.is_first)).collect();
  assert_eq!(marks, [(3, true), (4, false)]);
}

#[test]
fn a_durable_queue_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn a_durable_queue_matches_the_cached_walks_on_threads() {
  run_mbt(ReplayMode::Cache, SPEC, WalkDriver::<DurableWalk<true>>::default())
    .expect("worker threads run the durable controller and its queue");
}

#[test]
fn a_durable_queue_rejects_the_cached_mutants() {
  for rejects in [
    a_restart_keeps_unconfirmed_messages,
    a_restart_goes_on_with_the_stored_sequence,
    a_restart_drops_incomplete_messages,
    confirmations_are_stored,
    replies_follow_the_storage,
    a_retry_begins_with_the_first_chunk,
    no_demand_fails_after_storage,
    replacement_gets_the_first_mark,
    stale_confirmations_leave_the_queue_intact,
  ] {
    rejects(ReplayMode::Cache);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn a_durable_queue_matches_quint() {
  matches_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn a_durable_queue_matches_quint_on_threads() {
  run_mbt(from_env(), SPEC, WalkDriver::<DurableWalk<true>>::default())
    .expect("worker threads run the durable controller and its queue");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_restart_that_loses_unconfirmed_messages() {
  a_restart_keeps_unconfirmed_messages(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_restart_that_uses_a_stored_sequence_again() {
  a_restart_goes_on_with_the_stored_sequence(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_restart_that_loads_an_incomplete_message() {
  a_restart_drops_incomplete_messages(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_confirmation_that_is_not_stored() {
  confirmations_are_stored(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_reply_before_the_storage() {
  replies_follow_the_storage(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_retry_of_the_failed_chunk_alone() {
  a_retry_begins_with_the_first_chunk(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_send_without_demand_after_storage() {
  no_demand_fails_after_storage(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_stale_first_mark_after_storage() {
  replacement_gets_the_first_mark(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_stored_confirmation_from_a_replaced_consumer() {
  stale_confirmations_leave_the_queue_intact(from_env());
}
