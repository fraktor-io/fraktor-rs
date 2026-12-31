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

//! Replays `work_pulling_producer_controller_contract.qnt` on a real controller with its real
//! producer controllers, on a system that runs only when a step says so (#434).
//!
//! The workers, the producer and the durable queue are scripted. A worker answers with what a real
//! consumer controller sends. The host draws the numbers of the contract, so each step knows which
//! worker the controller chooses. A state of the contract whose mailbox is not empty has no
//! counterpart, because the system runs until it is idle.

mod host;
mod worker_commands;

use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  convert::Infallible,
  io,
  mem::take,
  rc::Rc,
  result::Result as StdResult,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, Done};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
  delivery::{
    durable_producer_queue::{self, State, StoreMessageSentAck, NO_QUALIFIER},
    work_pulling_producer_controller::{
      MessageWithConfirmation, RequestNext, Settings, WorkPullingProducerController, WorkerStats,
    },
    ConsumerController, MessageOrChunk, ProducerController, ProducerControllerSettings,
  },
  receptionist::{Receptionist, ServiceKey},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use host::{drain, field, restart_draws, script_draws, take_draws, text, Order, Shared, Stage};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State as SpecState, Step,
};
use serde::{
  de::{DeserializeOwned, IgnoredAny},
  Deserialize, Deserializer,
};
use worker_commands::{command, Answer};

const SPEC: &str = "specs/interface/work_pulling_producer_controller_contract.qnt";
const MAIN: &str = "work_pulling_producer_controller_contract";
const SEED: &str = "0x434";
/// `BUFFER` of the contract.
const BUFFER: usize = 3;
/// `ATTEMPTS` of the contract.
const ATTEMPTS: u32 = 2;
/// Every ask of the controller has this limit.
const TIMEOUT: Duration = Duration::from_secs(1);
/// No timer sends the first message again within a walk.
const NEVER: Duration = Duration::from_secs(1_000_000);

type Job = u32;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Qualifier {
  NoQualifier,
  OfWorker(u64),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Stored {
  seq_nr: u64,
  job: Job,
  ack: bool,
  qualifier: Qualifier,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Queue {
  current_seq_nr: u64,
  highest_confirmed_seq_nr: u64,
  unconfirmed: Vec<Stored>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Command {
  LoadState,
  StoreMessageSent(Stored),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
struct Sent {
  worker: u64,
  seq_nr: u64,
  job: Job,
  is_first: bool,
}

/// Messages to different workers have no order.
fn by_worker<'de, D: Deserializer<'de>>(sent: D) -> StdResult<Vec<Sent>, D::Error> {
  let mut sent = Vec::<Sent>::deserialize(sent)?;
  sent.sort_by_key(|sent| sent.worker);
  Ok(sent)
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Seen {
  commands: Vec<Command>,
  #[serde(deserialize_with = "by_worker")]
  sent: Vec<Sent>,
  requests: usize,
  replies: Vec<Job>,
  stats: Vec<usize>,
}

/// Which phase it is shows only when the controller has failed.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Loading,
  Loaded,
  Active,
  Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  queue: Queue,
  failed: bool,
  seen: Seen,
}

/// The first state that differs, and the action before it.
#[derive(Clone, Debug)]
struct Divergence {
  action: String,
  model: Observed,
  actual: Observed,
}

type Judge = Rc<RefCell<Option<Divergence>>>;

#[derive(Deserialize)]
struct SpecView {
  queue: Queue,
  phase: Phase,
  seen: Seen,
  mail: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
struct Spec {
  state: SpecView,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Spec")]
struct Snapshot {
  /// Nothing while the mailbox of the contract has a message.
  observed: Option<Observed>,
  /// The action, on the side of the controller.
  runtime: Option<(String, Judge)>,
}

impl From<Spec> for Snapshot {
  fn from(Spec { state: SpecView { queue, phase, seen, mail } }: Spec) -> Self {
    let observed = Observed { queue, failed: matches!(phase, Phase::Failed), seen };
    Self { observed: mail.is_empty().then_some(observed), runtime: None }
  }
}

impl PartialEq for Snapshot {
  fn eq(&self, other: &Self) -> bool {
    let (Some(one), Some(another)) = (&self.observed, &other.observed) else {
      return true;
    };
    if one == another {
      return true;
    }
    let (model, actual, runtime) = if let Some(runtime) = &self.runtime {
      (another, one, Some(runtime))
    } else {
      (one, another, other.runtime.as_ref())
    };
    if let Some((action, judge)) = runtime {
      let (action, model, actual) = (action.clone(), model.clone(), actual.clone());
      judge.borrow_mut().get_or_insert(Divergence { action, model, actual });
    }
    false
  }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Content {
  NoQueue,
  EmptyQueue,
  TwoUnconfirmed,
}

impl Content {
  fn stored(self) -> Option<State<String>> {
    let empty = State::empty();
    match self {
      | Self::NoQueue => None,
      | Self::EmptyQueue => Some(empty),
      | Self::TwoUnconfirmed => {
        let sent =
          [3, 4].map(|job| durable_producer_queue::MessageSent::new(job, job.to_string(), false, NO_QUALIFIER, 0));
        let unconfirmed = DropOneByOne(sent.into());
        Some(State { current_seq_nr: 5, unconfirmed, ..empty.confirmed(2, NO_QUALIFIER, 0) })
      },
    }
  }
}

/// The storage of the queue, and the commands that it has not handled.
struct Storage {
  state: State<String>,
  waiting: VecDeque<durable_producer_queue::Command<String>>,
  asked: Vec<durable_producer_queue::Command<String>>,
  queue: Option<ActorRef<durable_producer_queue::Command<String>>>,
  ends: bool,
}

fn scripted_queue(storage: Shared<Storage>) -> Behavior<durable_producer_queue::Command<String>> {
  Behaviors::setup(move |ctx| {
    storage.lock().expect("storage").queue = Some(ctx.self_ref());
    let storage = Arc::clone(&storage);
    Behaviors::receive_message(move |command| {
      let mut storage = storage.lock().expect("storage");
      if storage.ends {
        return Behaviors::stopped();
      }
      if let durable_producer_queue::Command::StoreMessageConfirmed { seq_nr, confirmation_qualifier, .. } = command {
        storage.state = storage.state.clone().confirmed(seq_nr, confirmation_qualifier, 0);
      } else {
        storage.asked.push(command.clone());
        storage.waiting.push_back(command);
      }
      Behaviors::same()
    })
  })
}

/// A registered worker, and what it got since the last step.
struct Worker {
  actor_ref: ActorRef<ConsumerController<String>>,
  received: Shared<Vec<ConsumerController<String>>>,
  /// The producer controller that sent the last message.
  producer_controller: Option<ActorRef<ProducerController<String>>>,
}

/// Keeps the children of the controller, because the reference to a producer controller within a
/// message is private.
#[derive(Clone, Default)]
struct Children(Shared<Vec<ActorRef<Infallible>>>);

type Controller = WorkPullingProducerController<String>;

impl BehaviorInterceptor<Controller> for Children {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Controller>,
    message: Controller,
    target: &ReceiveTarget<'_, Controller>,
  ) -> StdResult<PartialReceive<Controller>, ActorError> {
    let handled = target.apply(ctx, message);
    *self.0.lock().expect("children") = ctx.children();
    handled
  }
}

struct Work {
  stage: Stage,
  /// Nothing without a durable queue.
  storage: Option<Shared<Storage>>,
  controller: ActorRef<Controller>,
  children: Children,
  ended: Shared<bool>,
  producer: ActorRef<RequestNext<String>>,
  requests: Shared<Vec<RequestNext<String>>>,
  request: Option<RequestNext<String>>,
  replies: Shared<Vec<Job>>,
  stats: (ActorRef<WorkerStats>, Shared<Vec<WorkerStats>>),
  workers: BTreeMap<u64, Worker>,
  /// The workers whose qualifier the controller has not drawn, in the order of their registration.
  unnamed: Vec<u64>,
  /// The workers by the first number that the controller drew for their qualifier.
  named: BTreeMap<u64, u64>,
  last_worker: u64,
  last_job: Job,
  seen: Seen,
}

fn service_key() -> ServiceKey<ConsumerController<String>> {
  ServiceKey::new("worker")
}

/// The first number of a qualifier. The numbers of a walk fit beside the version of the UUID.
fn first_draw(qualifier: &str) -> u64 {
  u64::from_str_radix(&qualifier[15..18], 16).expect("a UUID")
}

/// What `step` picks for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
}

/// Spawns a worker and registers it.
fn register(stage: &mut Stage) -> Worker {
  let (actor_ref, received) = stage.inbox();
  stage.system.receptionist().tell(Receptionist::register(&service_key(), actor_ref.clone()));
  Worker { actor_ref, received, producer_controller: None }
}

fn spawn_controller(
  stage: &mut Stage,
  storage: Option<&Shared<Storage>>,
  children: Children,
  ended: Shared<bool>,
) -> ActorRef<Controller> {
  let settings = Settings {
    buffer_size: BUFFER,
    internal_ask_timeout: TIMEOUT,
    producer_controller_settings: ProducerControllerSettings {
      resend_first_interval: NEVER,
      durable_queue_request_timeout: TIMEOUT,
      durable_queue_retry_attempts: ATTEMPTS,
      ..Default::default()
    },
  };
  let behavior = match storage {
    | None => WorkPullingProducerController::with_settings("p", service_key(), settings),
    | Some(storage) => {
      let queue = scripted_queue(Arc::clone(storage));
      WorkPullingProducerController::with_durable_queue("p", service_key(), queue, settings)
    },
  };
  stage.run(move |ctx| {
    let controller = ctx.spawn_anonymous(Behaviors::intercept(move || children.clone(), behavior));
    let end = Order::new(move |_| *ended.lock().expect("ended") = true);
    ctx.watch_with_any(&controller, end);
    controller
  })
}

impl Work {
  fn new(content: Content, is_early: bool) -> Self {
    restart_draws();
    let mut stage = Stage::new("work-pulling");
    let stored = |state| {
      Arc::new(Mutex::new(Storage { state, waiting: VecDeque::new(), asked: Vec::new(), queue: None, ends: false }))
    };
    let storage = content.stored().map(stored);
    let ((producer, requests), stats) = (stage.inbox(), stage.inbox());
    let early = is_early.then(|| register(&mut stage));
    let (children, ended) = (Children::default(), Shared::default());
    let controller = spawn_controller(&mut stage, storage.as_ref(), children.clone(), Arc::clone(&ended));
    let mut work = Self {
      stage,
      storage,
      controller,
      children,
      ended,
      producer,
      requests,
      request: None,
      replies: Shared::default(),
      stats,
      last_worker: u64::from(is_early),
      workers: early.map(|worker| (1, worker)).into_iter().collect(),
      unnamed: is_early.then_some(1).into_iter().collect(),
      named: BTreeMap::new(),
      last_job: 4,
      seen: Seen::default(),
    };
    work.look();
    work
  }

  /// Tells the producer controller of `worker` what its consumer controller would.
  fn answer(&self, worker: u64, answer: Answer) {
    let producer_controller = self.workers.get(&worker).and_then(|worker| worker.producer_controller.as_ref());
    producer_controller.expect("the worker got a message").tell(command(answer));
  }

  fn send(&mut self, ack: bool) {
    self.last_job += 1;
    let (job, request) = (self.last_job, self.request.clone().expect("the producer was asked once"));
    if ack {
      let replies = Arc::clone(&self.replies);
      let reply_to = self.stage.spawn(Behaviors::receive_message(move |Done| {
        replies.lock().expect("replies").push(job);
        Behaviors::same()
      }));
      request.ask_next_to.tell(MessageWithConfirmation { message: job.to_string(), reply_to });
    } else {
      request.send_next_to.tell(job.to_string());
    }
  }

  fn register(&mut self) {
    self.last_worker += 1;
    let worker = register(&mut self.stage);
    self.workers.insert(self.last_worker, worker);
    self.unnamed.push(self.last_worker);
  }

  fn storage(&self) -> &Shared<Storage> {
    self.storage.as_ref().expect("the controller has a queue")
  }

  /// The queue handles its next command, as `TestDurableProducerQueue.scala:67-94` does.
  fn store(&self, is_heard: bool) {
    let mut storage = self.storage().lock().expect("storage");
    match storage.waiting.pop_front().expect("a command waits") {
      | durable_producer_queue::Command::LoadState { reply_to } if is_heard => reply_to.tell(storage.state.clone()),
      | durable_producer_queue::Command::StoreMessageSent { sent, reply_to } => {
        let (seq_nr, current) = (sent.seq_nr, storage.state.current_seq_nr);
        if seq_nr == current {
          storage.state = storage.state.clone().add_message_sent(sent);
        }
        if is_heard && (seq_nr == current || seq_nr + 1 == current) {
          reply_to.tell(StoreMessageSentAck { stored_seq_nr: seq_nr });
        }
      },
      | _ => {},
    }
  }

  fn stop_queue(&self) {
    let mut storage = self.storage().lock().expect("storage");
    storage.ends = true;
    let queue = storage.queue.clone().expect("the queue runs");
    drop(storage);
    queue.tell(durable_producer_queue::Command::StoreMessageConfirmed {
      seq_nr: 0,
      confirmation_qualifier: NO_QUALIFIER.into(),
      timestamp_millis: 0,
    });
  }

  /// The commands that have waited for their limit are lost.
  fn pass_time(&self) {
    if let Some(storage) = &self.storage {
      storage.lock().expect("storage").waiting.clear();
    }
    self.stage.pass_time(TIMEOUT * 2);
  }

  fn replace(&mut self) {
    let old = self.controller.clone();
    self.stage.run(move |ctx| ctx.stop(&old));
    self.look();
    *self.ended.lock().expect("ended") = false;
    if let Some(storage) = &self.storage {
      let state = storage.lock().expect("storage").state.clone();
      let fresh = Storage { state, waiting: VecDeque::new(), asked: Vec::new(), queue: None, ends: false };
      self.storage = Some(Arc::new(Mutex::new(fresh)));
    }
    self.request = None;
    if let Some((_, worker)) = self.workers.pop_first() {
      self.last_worker += 1;
      self.workers.insert(self.last_worker, Worker { producer_controller: None, ..worker });
    }
    // What the old controller stored for this worker keeps its old qualifier.
    self.unnamed = self.workers.keys().copied().collect();
    self.children = Children::default();
    let (children, ended) = (self.children.clone(), Arc::clone(&self.ended));
    self.controller = spawn_controller(&mut self.stage, self.storage.as_ref(), children, ended);
  }

  /// Takes what the environment got since the last step.
  fn look(&mut self) {
    self.stage.settle();
    self.name_workers();
    let requests = drain(&self.requests);
    let children = self.children.0.lock().expect("children");
    let mut sent = Vec::new();
    for (number, worker) in &mut self.workers {
      for message in drain(&worker.received) {
        let message = text(&message);
        let qualifier = field(&message, "producer_id: ").strip_prefix("p-").expect("the producer id begins the key");
        assert_eq!(self.named.get(&first_draw(qualifier)), Some(number), "worker {number} got a message of another");
        sent.push(Sent {
          worker: *number,
          seq_nr: field(&message, "seq_nr: ").parse().expect("a sequence number"),
          job: field(&message, "Message(").parse().expect("a job"),
          is_first: field(&message, " first: ") == "true",
        });
        let sender = children.iter().find(|child| child.path().name() == qualifier);
        worker.producer_controller = Some(sender.expect("the sender is a child").unsafe_upcast());
      }
    }
    drop(children);
    self.seen = Seen {
      commands: Vec::new(),
      sent,
      requests: requests.len(),
      replies: drain(&self.replies),
      stats: drain(&self.stats.1).into_iter().map(|stats| stats.number_of_workers).collect(),
    };
    self.request = requests.into_iter().next_back().or(self.request.take());
    if let Some(storage) = self.storage.clone() {
      let asked = take(&mut storage.lock().expect("storage").asked);
      self.seen.commands = asked.into_iter().map(|command| self.command(command)).collect();
    }
  }

  /// The controller draws two numbers for the qualifier of each new worker before it chooses one.
  fn name_workers(&mut self) {
    let draws = take_draws();
    if draws.len() >= 2 * self.unnamed.len() {
      let first = draws.into_iter().step_by(2);
      self.named.extend(first.zip(take(&mut self.unnamed)));
    }
  }

  fn command(&self, command: durable_producer_queue::Command<String>) -> Command {
    match command {
      | durable_producer_queue::Command::StoreMessageSent { sent, .. } => Command::StoreMessageSent(self.stored(&sent)),
      | _ => Command::LoadState,
    }
  }

  fn stored(&self, sent: &durable_producer_queue::MessageSent<String>) -> Stored {
    let MessageOrChunk::Message(job) = &sent.message else { panic!("no chunks") };
    let job = job.parse().expect("a job");
    let qualifier = match sent.confirmation_qualifier.as_str() {
      | NO_QUALIFIER => Qualifier::NoQualifier,
      | drawn => Qualifier::OfWorker(self.named.get(&first_draw(drawn)).copied().expect("a worker of the walk")),
    };
    Stored { seq_nr: sent.seq_nr, job, ack: sent.ack, qualifier }
  }

  fn queue(&self) -> Queue {
    let empty = State::empty();
    let state = self.storage.as_ref().map_or(empty, |storage| storage.lock().expect("storage").state.clone());
    Queue {
      current_seq_nr: state.current_seq_nr,
      highest_confirmed_seq_nr: state.highest_confirmed_seq_nr,
      unconfirmed: state.unconfirmed.iter().map(|sent| self.stored(sent)).collect(),
    }
  }

  fn observe(&self) -> Observed {
    let failed = *self.ended.lock().expect("ended");
    Observed { queue: self.queue(), failed, seen: self.seen.clone() }
  }

  /// Performs the action of `step`. Returns false when it does not know it.
  fn perform(&mut self, step: &dyn StepView) -> bool {
    script_draws(if step.nondet_pick("draw").is_some() { pick(step, "draw") } else { 0 });
    match step.action_taken() {
      // The system has run until it was idle.
      | "proceeds" => return true,
      | "producerStarts" | "producerStartsAgain" | "mutantLoadsNothing" => {
        self.controller.tell(WorkPullingProducerController::start(self.producer.clone()));
      },
      | "workerRegisters" => self.register(),
      | "anyLeaves" | "mutantForgetsTheUnconfirmed" => {
        let worker = self.workers.remove(&pick(step, "worker")).expect("a registered worker");
        self.stage.run(move |ctx| ctx.stop(&worker.actor_ref));
      },
      | "statsAreAsked" | "mutantDropsWhenFull" => {
        let (reply_to, _) = &self.stats;
        self.controller.tell(WorkPullingProducerController::get_worker_stats(reply_to.clone()));
      },
      | "anySent" | "anySentUnasked" | "mutantAcceptsAnUnaskedMessage" => self.send(pick(step, "ack")),
      | "mutantRepliesBeforeTheStorage" => self.send(true),
      | "mutantChoosesTheWorkerTwice" => self.send(false),
      | "anyRequest" | "mutantAsksWhileMessagesWait" => {
        let confirmed = pick(step, "seqNr");
        let through = confirmed + pick::<u64>(step, "more");
        self.answer(pick(step, "worker"), Answer::Request { confirmed, through });
      },
      | "anyAck" | "mutantConfirmationIsNotStored" => {
        self.answer(pick(step, "worker"), Answer::Ack(pick(step, "seqNr")));
      },
      | "anyAnswer" | "mutantKeepsTheOldCopy" => self.store(true),
      | "answerIsLost" => self.store(false),
      | "timePasses" | "mutantGivesUpTooEarly" => self.pass_time(),
      | "queueStops" => self.stop_queue(),
      | "controllerIsReplaced" => self.replace(),
      | _ => return false,
    }
    self.look();
    true
  }
}

#[derive(Default)]
struct WorkDriver {
  work: Option<Work>,
  /// The last action of the environment.
  action: String,
  judge: Judge,
}

impl SpecState<WorkDriver> for Snapshot {
  fn from_driver(driver: &WorkDriver) -> Result<Self> {
    let work = driver.work.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let runtime = (driver.action.clone(), Rc::clone(&driver.judge));
    Ok(Self { observed: Some(work.observe()), runtime: Some(runtime) })
  }
}

impl ReplayDriver for WorkDriver {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action != "proceeds" {
      self.action = action.to_string();
    }
    if action == "init" {
      self.work = Some(Work::new(pick(step, "content"), pick(step, "isEarly")));
      return Ok(());
    }
    let work = self.work.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    if work.perform(step) {
      return Ok(());
    }
    Err(io::Error::other(format!("unexpected action {action}")).into())
  }

  fn observe_state(&self) -> Result<Self::State> {
    SpecState::from_driver(self)
  }
}

impl Driver for WorkDriver {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the contract that take `step`. Returns the first difference.
fn replay(step: &str, max_samples: usize, mode: ReplayMode) -> (Result, Option<Divergence>) {
  let driver = WorkDriver::default();
  let judge = Rc::clone(&driver.judge);
  let config = Config {
    test_name: format!("work_pulling {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(max_samples),
      max_steps: Some(40),
      seed: SEED.to_string(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  let divergence = judge.take();
  (outcome, divergence)
}

fn matches_the_contract(mode: ReplayMode) {
  let (outcome, divergence) = replay("walk", 60, mode);
  assert!(divergence.is_none(), "the controller leaves the contract: {divergence:#?}");
  outcome.expect("every walk is played");
}

/// A broken version, and how the controller differs from it.
type Control = (&'static str, fn(&Observed, &Observed) -> bool);

fn stored(seen: &Seen) -> usize {
  seen.commands.iter().filter(|command| matches!(command, Command::StoreMessageSent(_))).count()
}

const CONTROLS: [Control; 10] = [
  // The message of the worker that left goes to the other one.
  ("ForgetsTheUnconfirmed", |model, actual| {
    model.seen.sent.is_empty() && stored(&model.seen) == 0 && actual.seen.sent.len() + stored(&actual.seen) > 0
  }),
  ("ConfirmationIsNotStored", |model, actual| {
    model.seen == actual.seen && model.queue.unconfirmed.len() > actual.queue.unconfirmed.len()
  }),
  ("RepliesBeforeTheStorage", |model, actual| model.seen.replies.len() == 1 && actual.seen.replies.is_empty()),
  ("ChoosesTheWorkerTwice", |model, actual| stored(&model.seen) == 1 && stored(&actual.seen) == 0),
  ("KeepsTheOldCopy", |model, actual| {
    model.seen == actual.seen && model.queue.unconfirmed.len() > actual.queue.unconfirmed.len()
  }),
  ("AsksWhileMessagesWait", |model, actual| model.seen.requests == 1 && actual.seen.requests == 0),
  ("AcceptsAnUnaskedMessage", |model, actual| !model.failed && actual.failed),
  ("DropsWhenFull", |model, actual| !model.failed && actual.failed),
  ("GivesUpTooEarly", |model, actual| model.failed && !actual.failed && stored(&actual.seen) > 0),
  // The controller sends the first message of the queue, or stores it for its worker.
  ("LoadsNothing", |model, actual| {
    model.seen.sent.is_empty() && stored(&model.seen) == 0 && actual.seen.sent.len() + stored(&actual.seen) > 0
  }),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, differs) in CONTROLS {
    let (outcome, divergence) = replay(&format!("mutantStep{mutant}"), 20, mode);
    let Divergence { action, model, actual } =
      divergence.unwrap_or_else(|| panic!("no walk shows {mutant}: {outcome:?}"));
    assert_eq!(action, format!("mutant{mutant}"), "the first difference: model {model:#?}, controller {actual:#?}");
    assert!(differs(&model, &actual), "{mutant} differs elsewhere: model {model:#?}, controller {actual:#?}");
    let stop = outcome.map_or_else(|error| format!("{error:#}").to_lowercase(), |()| String::new());
    assert!(stop.contains("state invariant failed"), "{mutant}: the replay stops at the comparison, not at {stop:?}");
  }
}

#[test]
fn work_pulling_matches_the_cached_walks() {
  matches_the_contract(ReplayMode::Cache);
}

#[test]
fn work_pulling_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn work_pulling_matches_quint_spec() {
  matches_the_contract(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn work_pulling_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
