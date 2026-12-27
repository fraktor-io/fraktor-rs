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

//! Replays `pipe_to_and_forward_contract.qnt` on real actors.

// Replays the runs of `../kernel/specs/interface/pipe_to_and_forward_contract.qnt` (#1545) from the fixture
// `pipe_to_and_forward_traces.json` (written by scripts/quint_run_fixtures.py)
// on a real actor system.
//
// The actors have the spec's numbers: 0 is no sender (the dead letters), 1 an
// actor that counts the replies it gets (`OriginTell`), 2 the temporary handle
// of an `ask` (`OriginAsk`), 3 to 5 the forwarders of the chain, each
// forwarding to the next with `ActorRef::forward`, and 6 the replier, which
// answers a chain message to its sender and records every piped value or
// `Status` failure with its sender.
//
// The steps:
// - `startPipe(kind, sender)`: `pattern::pipe_to` (or `pipe_to_selection` for an `ActorSelection`
//   of the replier's path) of a future the replay completes later, with the sender. The call polls
//   the future once: it must stay pending, and the pipe send nothing, not even to the dead letters.
// - `completePipeSuccessWith`, `completePipeFailureWith`: the future completes with the value or
//   the error and wakes the pipe. Its execution context runs each task where it comes from, so the
//   result is sent when the wake returns.
// - `sendTellChain(origin)`, `sendAskChain`: the chain message, told to the first forwarder from
//   the origin or asked of it.
// - `forwardHopWith`, `replierReply`: `ActorSystem::run_one`, which hands the chain message to the
//   actor that holds it; the replay checks that the actor the model names handled it. A reply to
//   the ask must be the chain message itself. The ask's handle gets the number 2 at the first
//   forwarder.
// - `pipeAskReply`: `AskFuture::pipe_to` of the completed ask to the origin; the port sends from a
//   no-op reference in place of Pekko's `noSender`, which the replay counts as 0.
// - `stopActor(id)`: `ActorSystem::stop`.
//
// The system runs to idle after a step only when no chain message is in flight
// in the model, so the steps of the chain replay one at a time. A stop of an
// actor that does not hold the chain message, or the start of a pipe, while
// one is in flight would let that run move the chain on as well; no replayed
// run has one, and the replay rejects it.
//
// The replay compares when no pipe and no chain message is in flight in the
// model: the last delivery (its kind, sender and target), the dead letters
// (how many, and the sender of the last), the replies the origin got, and
// whether the ask completed.
//
// The negative control replays runs of four mutants of the spec, each taking
// one defect's branch on the steps the spec runs with "none": `forward` sends
// with the forwarder as the sender, a failed future sends nothing or sends its
// error without `Status::failure`, and a piped value goes out with no sender.
// The system must reject each at the step that defect changes, with the
// delivery the mutant expects against the one the system makes.

use core::{
  error::Error,
  fmt,
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::scheduler::{InlineTaskExecutor, TaskExecutor},
  actor::{dead_letter::DeadLetter, Actor, ActorContext, Props, Status},
  event::EventClass,
  message::Message,
  pattern::{pipe_to, pipe_to_selection, AskFuture},
};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const NO_SENDER: i64 = 0;
const ORIGIN_TELL: i64 = 1;
const ORIGIN_ASK: i64 = 2;
const FORWARDERS: [i64; 3] = [3, 4, 5];
const REPLIER: i64 = 6;
const VALUE: i32 = 42;

#[derive(Debug)]
struct Failed;

impl fmt::Display for Failed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("failed")
  }
}

impl Error for Failed {}

/// The message the chain carries to the replier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Chain;

/// A message one of the actors received, by the spec's numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct Delivery {
  kind: Kind,
  sender: i64,
  target: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum Kind {
  None,
  Value,
  StatusFailure,
  RawError,
}

const EMPTY: Delivery = Delivery { kind: Kind::None, sender: NO_SENDER, target: NO_SENDER };

/// What the actors and the replay share.
#[derive(Default)]
struct Shared {
  /// The actor references by the spec's numbers, once they exist.
  refs: Mutex<Vec<(i64, ActorRef)>>,
  /// The deliveries the replier and the origin received, in order.
  deliveries: Mutex<Vec<Delivery>>,
  /// The senders of the dead letters, in order.
  dead_letters: Mutex<Vec<i64>>,
  /// The actors that handled a chain message, by the spec's numbers, in order.
  handled: Mutex<Vec<i64>>,
}

impl Shared {
  fn id_of(&self, actor: &ActorRef) -> i64 {
    self.refs.lock().unwrap().iter().find(|(_, known)| known == actor).map_or(-1, |(id, _)| *id)
  }

  fn actor(&self, id: i64) -> ActorRef {
    let refs = self.refs.lock().unwrap();
    refs.iter().find(|(known, _)| *known == id).map(|(_, actor)| actor.clone()).unwrap_or_else(|| {
      panic!("actor {id} is not known yet");
    })
  }

  /// The spec's number of a sender. The no-op reference `AskFuture::pipe_to`
  /// sends from, in place of Pekko's `noSender`, counts as no sender.
  fn sender_id(&self, sender: &ActorRef) -> i64 {
    match self.id_of(sender) {
      | -1 if is_pipe_sender(sender) => NO_SENDER,
      | id => id,
    }
  }

  /// Notes that actor `me` handled a chain message from `sender`. The sender
  /// is the ask's handle when the chain was asked; it gets the spec's number
  /// 2 the first time it is seen, at the first forwarder, so a stop later in
  /// the chain finds it.
  fn handle_chain(&self, me: i64, sender: &ActorRef) {
    if self.id_of(sender) == -1 {
      self.refs.lock().unwrap().push((ORIGIN_ASK, sender.clone()));
    }
    self.handled.lock().unwrap().push(me);
  }

  fn record(&self, kind: Kind, sender: &ActorRef, target: i64) {
    let sender = self.sender_id(sender);
    self.deliveries.lock().unwrap().push(Delivery { kind, sender, target });
  }
}

struct Replier(Arc<Shared>);

impl Actor for Replier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Chain>() {
      let sender = context.sender();
      self.0.handle_chain(REPLIER, &sender);
      sender.tell(message, context.self_ref());
    } else if message.is::<i32>() {
      self.0.record(Kind::Value, &context.sender(), REPLIER);
    } else if message.downcast_ref::<Status>().is_some_and(|status| status.cause().is_some()) {
      self.0.record(Kind::StatusFailure, &context.sender(), REPLIER);
    } else {
      self.0.record(Kind::RawError, &context.sender(), REPLIER);
    };
    Ok(())
  }
}

/// A forwarder: its spec's number, the next actor of the chain, and what the
/// replay shares.
struct Forwarder(i64, ActorRef, Arc<Shared>);

impl Actor for Forwarder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Chain>() {
      self.2.handle_chain(self.0, &context.sender());
    }
    self.1.forward(message, context);
    Ok(())
  }
}

/// The parent of the forwarders and the replier. A stop of a child reaches
/// the child's mailbox as a system message, ahead of the messages that wait
/// there, which then go to the dead letters (`Mailbox.cleanUp`); a stop of a
/// top-level actor goes through the guardian and comes after them.
struct Chains(Arc<Shared>);

impl Actor for Chains {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let replier = {
      let shared = Arc::clone(&self.0);
      context.actor_of(Props::new(move || Replier(Arc::clone(&shared))), "replier").expect("spawn the replier")
    };
    let mut refs = vec![(REPLIER, replier.clone())];
    let mut next = replier;
    for id in FORWARDERS.iter().rev() {
      let forward_to = next.clone();
      let (id, shared) = (*id, Arc::clone(&self.0));
      next = context
        .actor_of(Props::new(move || Forwarder(id, forward_to.clone(), Arc::clone(&shared))), &format!("forwarder{id}"))
        .expect("spawn a forwarder");
      refs.push((id, next.clone()));
    }
    self.0.refs.lock().unwrap().extend(refs);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Origin(Arc<Shared>);

impl Actor for Origin {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Chain>() {
      self.0.record(Kind::Value, &context.sender(), ORIGIN_TELL);
    };
    Ok(())
  }
}

struct DeadLetterCounter(Arc<Shared>);

impl Actor for DeadLetterCounter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let sender = self.0.sender_id(letter.sender());
      self.0.dead_letters.lock().unwrap().push(sender);
    };
    Ok(())
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  pipe_pending: bool,
  fwd_hop: i64,
  last_delivery: Delivery,
  dead_letters: i64,
  last_dead_letter_sender: i64,
  origin_tell_replies: i64,
  ask_completed: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  last_delivery: Delivery,
  dead_letters: i64,
  last_dead_letter_sender: i64,
  origin_tell_replies: i64,
  ask_completed: bool,
}

impl Row {
  fn expected(&self) -> Observed {
    Observed {
      last_delivery: self.last_delivery,
      dead_letters: self.dead_letters,
      last_dead_letter_sender: self.last_dead_letter_sender,
      origin_tell_replies: self.origin_tell_replies,
      ask_completed: self.ask_completed,
    }
  }

  fn name(&self) -> &str {
    self.action.split('(').next().unwrap_or(&self.action)
  }

  fn arguments(&self) -> Vec<&str> {
    self
      .action
      .split_once('(')
      .map_or("", |(_, rest)| rest.trim_end_matches(')'))
      .split(',')
      .map(|argument| argument.trim().trim_matches('"'))
      .filter(|argument| !argument.is_empty())
      .collect()
  }
}

fn actor_id(name: &str) -> i64 {
  match name {
    | "NoSender" => NO_SENDER,
    | "OriginTell" => ORIGIN_TELL,
    | "OriginAsk" => ORIGIN_ASK,
    | "Forwarder1" => FORWARDERS[0],
    | "Forwarder2" => FORWARDERS[1],
    | "Forwarder3" => FORWARDERS[2],
    | "Replier" => REPLIER,
    | other => panic!("unknown actor `{other}`"),
  }
}

/// Whether `sender` is the no-op reference `AskFuture::pipe_to` sends from.
fn is_pipe_sender(sender: &ActorRef) -> bool {
  sender.path().to_string().contains("/temp/pipe")
}

/// The future of a pipe `startPipe` started: the result it waits for, which the replay
/// sets, and the waker of the pipe meanwhile.
#[derive(Default)]
struct Awaited {
  result: Option<Result<i32, Failed>>,
  waker: Option<Waker>,
}

struct World {
  system: ActorSystem,
  shared: Arc<Shared>,
  replier: ActorRef,
  first: ActorRef,
  /// The pipe `startPipe` started.
  pipe: Option<Arc<Mutex<Awaited>>>,
  ask: Option<AskFuture>,
  /// Whether the chain message in flight was asked rather than told.
  asked: bool,
  /// The actor that holds the chain message in the model, or 0.
  holder: i64,
  /// The last delivery of the model's sense: the delivery the last pipe or
  /// reply made, or none when it went to the dead letters.
  last_delivery: Delivery,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("PipeToAndForwardMbt", Arc::new(ChannelBoundary::new()));
    attach_wait_driver(&system);
    let shared = Arc::new(Shared::default());
    let dead = {
      let shared = Arc::clone(&shared);
      system.actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&shared))))
    };
    system.event_stream().subscribe(Some(dead), EventClass::of::<DeadLetter>());
    let origin = {
      let shared = Arc::clone(&shared);
      system.actor_of(Props::new(move || Origin(Arc::clone(&shared))))
    };
    {
      let mut refs = shared.refs.lock().unwrap();
      refs.push((NO_SENDER, system.dead_letters()));
      refs.push((ORIGIN_TELL, origin));
    }
    {
      let shared = Arc::clone(&shared);
      system.actor_of(Props::new(move || Chains(Arc::clone(&shared))));
    }
    system.run_until_idle();
    let replier = shared.actor(REPLIER);
    let first = shared.actor(FORWARDERS[0]);
    Self { system, shared, replier, first, pipe: None, ask: None, asked: false, holder: 0, last_delivery: EMPTY }
  }

  fn actor(&self, id: i64) -> ActorRef {
    self.shared.actor(id)
  }

  /// The deliveries this step makes, from the deliveries recorded before it.
  fn made_since(&self, before: usize) -> Option<Delivery> {
    self.shared.deliveries.lock().unwrap()[before..].last().copied()
  }

  fn start_pipe(&mut self, route: &str, sender: i64) {
    let sender = self.actor(sender);
    let pipe = Arc::new(Mutex::new(Awaited::default()));
    let future = {
      let pipe = Arc::clone(&pipe);
      poll_fn(move |context| {
        let mut awaited = pipe.lock().unwrap();
        awaited.waker = Some(context.waker().clone());
        awaited.result.take().map_or(Poll::Pending, Poll::Ready)
      })
    };
    let here: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    let before = (self.deliveries(), self.shared.dead_letters.lock().unwrap().len());
    if route == "ActorSelection" {
      pipe_to_selection(future, &self.system.actor_selection(&self.replier.path()), sender, here);
    } else {
      pipe_to(future, &self.replier, sender, here);
    }
    assert!(pipe.lock().unwrap().waker.is_some(), "a pipe waits for its future");
    self.system.run_until_idle();
    let after = (self.deliveries(), self.shared.dead_letters.lock().unwrap().len());
    assert_eq!(after, before, "a pipe sends nothing, not even to the dead letters, before its future completes");
    self.pipe = Some(pipe);
  }

  fn complete_pipe(&mut self, failure: bool) {
    let pipe = self.pipe.take().expect("a pipe was started");
    let before = self.deliveries();
    let waker = {
      let mut awaited = pipe.lock().unwrap();
      awaited.result = Some(if failure { Err(Failed) } else { Ok(VALUE) });
      awaited.waker.take()
    };
    waker.expect("a pipe waits for its future").wake();
    assert_eq!(Arc::strong_count(&pipe), 1, "a completed future pipes at once");
    self.system.run_until_idle();
    self.last_delivery = self.made_since(before).unwrap_or(EMPTY);
  }

  fn deliveries(&self) -> usize {
    self.shared.deliveries.lock().unwrap().len()
  }

  /// Hands the chain message to the actor that holds it in the model, and
  /// checks that this actor handled it.
  fn hop(&mut self) {
    assert!(self.system.run_one(), "the chain message is in a mailbox");
    let handled = self.shared.handled.lock().unwrap().last().copied();
    assert_eq!(handled, Some(self.holder), "the actor the model names handles the chain message");
  }

  /// The reply that ends the chain: the replier's answer to the origin, or the
  /// ask's reply, which must be the chain message.
  fn reply(&mut self) {
    let before = self.deliveries();
    self.hop();
    self.system.run_until_idle();
    let answered = self.asked
      && self
        .ask
        .as_ref()
        .and_then(|ask| ask.try_await_result(Duration::ZERO).ok())
        .is_some_and(|reply| reply.downcast_ref::<Chain>() == Some(&Chain));
    self.last_delivery = match self.made_since(before) {
      | Some(delivery) => delivery,
      | None if answered => Delivery { kind: Kind::Value, sender: REPLIER, target: ORIGIN_ASK },
      | None => EMPTY,
    };
  }

  fn pipe_ask_reply(&mut self) {
    let before = self.deliveries();
    let origin = self.actor(ORIGIN_TELL);
    self.ask.as_ref().expect("the chain was asked").pipe_to(origin);
    self.system.run_until_idle();
    self.last_delivery = self.made_since(before).unwrap_or(EMPTY);
  }

  fn apply(&mut self, row: &Row) {
    let arguments = row.arguments();
    match (row.name(), arguments.as_slice()) {
      | ("init", _) => {},
      | ("startPipe", [route, sender]) => {
        assert_eq!(row.fwd_hop, 0, "a pipe started while the chain message is in flight is not replayed");
        self.start_pipe(route, actor_id(sender));
      },
      | ("completePipeSuccessWith", _) => self.complete_pipe(false),
      | ("completePipeFailureWith", _) => self.complete_pipe(true),
      | ("sendTellChain", [origin]) => {
        self.asked = false;
        self.first.tell(Chain, self.actor(actor_id(origin)));
      },
      | ("sendAskChain", _) => {
        self.asked = true;
        self.ask = Some(self.first.ask(Chain));
      },
      | ("forwardHopWith", _) => self.hop(),
      | ("replierReply", _) => self.reply(),
      | ("pipeAskReply", _) => self.pipe_ask_reply(),
      | ("stopActor", [id]) => {
        let actor = self.actor(actor_id(id));
        self.system.stop(&actor);
        assert_eq!(row.fwd_hop, 0, "a stop while the chain message is in flight elsewhere is not replayed");
      },
      | (other, _) => panic!("unexpected step `{other}` in `{}`", row.action),
    }
    if row.fwd_hop == 0 {
      self.system.run_until_idle();
    }
    self.holder = row.fwd_hop;
  }

  fn observe(&self) -> Observed {
    let dead_letters = self.shared.dead_letters.lock().unwrap();
    let deliveries = self.shared.deliveries.lock().unwrap();
    Observed {
      last_delivery: self.last_delivery,
      dead_letters: dead_letters.len() as i64,
      last_dead_letter_sender: dead_letters.last().copied().unwrap_or(NO_SENDER),
      origin_tell_replies: deliveries.iter().filter(|delivery| delivery.target == ORIGIN_TELL).count() as i64,
      ask_completed: self.ask.as_ref().is_some_and(AskFuture::is_completed),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the system differs from the run: its index, its
/// action, what the run expects, and what the system shows.
type Departure = Box<(usize, String, Observed, Observed)>;

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let mut world = World::new();
  for (index, row) in rows.iter().enumerate() {
    world.apply(row);
    if row.pipe_pending || row.fwd_hop != 0 {
      continue;
    }
    let observed = world.observe();
    if observed != row.expected() {
      return Err(Box::new((index, row.action.clone(), row.expected(), observed)));
    }
  }
  Ok(())
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  pipe_to_actor_ref_success_and_sender_test: Option<Vec<Row>>,
  pipe_to_actor_ref_failure_test: Option<Vec<Row>>,
  pipe_to_selection_success_failure_and_sender_test: Option<Vec<Row>>,
  pipe_to_stopped_target_dead_letters_test: Option<Vec<Row>>,
  forward_on_tell_test: Option<Vec<Row>>,
  forward_on_ask_with_pipe_to_test: Option<Vec<Row>>,
  stop_chain_holder_dead_letters_test: Option<Vec<Row>>,
  all_actions_reachable_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the pipe to and forward traces");
  [
    ("pipeToActorRefSuccessAndSenderTest", runs.pipe_to_actor_ref_success_and_sender_test),
    ("pipeToActorRefFailureTest", runs.pipe_to_actor_ref_failure_test),
    ("pipeToSelectionSuccessFailureAndSenderTest", runs.pipe_to_selection_success_failure_and_sender_test),
    ("pipeToStoppedTargetDeadLettersTest", runs.pipe_to_stopped_target_dead_letters_test),
    ("forwardOnTellTest", runs.forward_on_tell_test),
    ("forwardOnAskWithPipeToTest", runs.forward_on_ask_with_pipe_to_test),
    ("stopChainHolderDeadLettersTest", runs.stop_chain_holder_dead_letters_test),
    ("allActionsReachableTest", runs.all_actions_reachable_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn pipe_to_and_forward_replays_the_runs() {
  let runs = runs(include_str!("pipe_to_and_forward_traces.json"));
  assert_eq!(runs.len(), 8, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

/// What each mutant must show: the step it departs at, the delivery the
/// mutant expects there, and the delivery the system makes.
struct Expected {
  mutant: &'static str,
  json: &'static str,
  action: &'static str,
  expected: Delivery,
  observed: Delivery,
}

#[test]
fn pipe_to_and_forward_rejects_each_mutant() {
  let value = |sender, target| Delivery { kind: Kind::Value, sender, target };
  let failure = Delivery { kind: Kind::StatusFailure, sender: ORIGIN_TELL, target: REPLIER };
  for case in [
    // The replier answers the last forwarder instead of the origin.
    Expected {
      mutant: "forward_overwrites_sender",
      json: include_str!("pipe_to_and_forward_forward_overwrites_sender_traces.json"),
      action: "replierReply",
      expected: value(REPLIER, FORWARDERS[2]),
      observed: value(REPLIER, ORIGIN_TELL),
    },
    Expected {
      mutant: "pipe_drops_failure",
      json: include_str!("pipe_to_and_forward_pipe_drops_failure_traces.json"),
      action: "completePipeFailureWith",
      expected: EMPTY,
      observed: failure,
    },
    Expected {
      mutant: "pipe_raw_failure",
      json: include_str!("pipe_to_and_forward_pipe_raw_failure_traces.json"),
      action: "completePipeFailureWith",
      expected: Delivery { kind: Kind::RawError, ..failure },
      observed: failure,
    },
    // The first pipe of the run has no sender anyway; the second shows it.
    Expected {
      mutant: "pipe_drops_sender",
      json: include_str!("pipe_to_and_forward_pipe_drops_sender_traces.json"),
      action: "completePipeSuccessWith",
      expected: value(NO_SENDER, REPLIER),
      observed: value(ORIGIN_TELL, REPLIER),
    },
  ] {
    let runs = runs(case.json);
    assert!(!runs.is_empty(), "{}: the fixture holds runs of the mutant", case.mutant);
    for (run, rows) in runs {
      match replay(&rows) {
        | Err(departure)
          if rows[departure.0].name() == case.action
            && departure.2.last_delivery == case.expected
            && departure.3.last_delivery == case.observed
            && departure.2.dead_letters == departure.3.dead_letters => {},
        | Err(departure) => panic!("{} {run}: departs elsewhere: {departure:?}", case.mutant),
        | Ok(()) => panic!("{} {run}: the system follows the mutant", case.mutant),
      }
    }
  }
}
