// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `context_ask_start.qnt` on an asker and a recipient in a running
//! system.
//!
//! Between two steps the request function of an ask may be running, so the
//! asker has its turn on another thread. Nothing but `timePasses` moves the
//! scheduler of the system, so an outcome that needs a tick is late. The ask's
//! deadline rides on the asked system's scheduler (#2475), so advancing the
//! manual clock drives its timeout directly with no real-time wait.

use std::{
  collections::BTreeSet,
  error::Error,
  io,
  panic::panic_any,
  result::Result as StdResult,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, MutexGuard,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::WeakActorSystem,
    dead_letter::DeadLetter,
    scheduler::InlineTaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    Status,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  executor::ShardBoundary,
  message::Message,
  pattern::NonPositiveAskTimeoutError,
  routing::TimeoutException,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  eventstream::DeadLetter as TypedDeadLetter,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SEED};

const SPEC: &str = "../typed/specs/interface/context_ask_start_contract.qnt";
const STEPS: usize = 10;
/// Fewer walks than the replays without real waits, and still every action and
/// every way in which a broken rule shows.
const SAMPLES: usize = 200;
/// Multi-thread pooled samples (all 15 actions covered without hand-driving).
const POOLED_SAMPLES: usize = 200;
/// Long enough for the steps between an ask and its reply.
const TIMEOUT: Duration = Duration::from_millis(100);
/// Slightly wider timeout for autonomous multi-thread scheduling steps.
const POOLED_TIMEOUT: Duration = Duration::from_millis(180);
/// Polling step when waiting for autonomous multi-thread dispatch (no `run_one`).
const POOLED_POLL: Duration = Duration::from_millis(1);
/// The limit of the wait for a timeout.
const PATIENCE: Duration = Duration::from_secs(10);
/// The limit of the wait for the outcome after that. The thread that ends the
/// ask brings it.
const GRACE: Duration = Duration::from_secs(1);

/// The type of what the asker got, and why it got it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Outcome {
  kind: String,
  reason: String,
}

/// Fields of the spec's state that the asker, the recipient, the system, and
/// the reply address show.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  outcomes: Vec<Outcome>,
  received: Vec<String>,
  dead: Vec<String>,
  open: bool,
}

#[derive(Clone, Debug)]
enum ToRecipient {
  Question(ActorRef<u32>),
  Stop,
}

#[derive(Clone, Debug)]
enum ToAsker {
  Ask(Duration),
  Outcome(Outcome),
}

/// How a request function ends.
#[derive(Clone, Copy, Debug)]
enum Request {
  Sent,
  Failed,
}

#[derive(Default)]
struct Record {
  observed: Observed,
  /// The reply address that the last request function got.
  reply_to: Option<ActorRef<u32>>,
}

impl Record {
  fn name_of(&self, reply_to: &ActorRef<u32>, nobody: &ActorRef<u32>) -> String {
    let name = match reply_to {
      | _ if reply_to == nobody => "nobody",
      | _ if self.reply_to.as_ref() == Some(reply_to) => "asker",
      | _ => "a stranger",
    };
    name.to_owned()
  }
}

#[derive(Clone, Default)]
struct SharedRecord(Arc<Mutex<Record>>);

/// Signals `turn_done` whenever the asker's `ToAsker::Ask` turn returns or
/// unwinds via `Behaviors::supervise`, so `Host::Pooled` can synchronize
/// without calling `run_one` or `run_until_idle`.
struct TurnSignal(Sender<()>);

impl Drop for TurnSignal {
  fn drop(&mut self) {
    let _ = self.0.send(());
  }
}

impl SharedRecord {
  fn lock(&self) -> MutexGuard<'_, Record> {
    self.0.lock().expect("no panic holds the record")
  }

  fn recipient(&self, nobody: ActorRef<u32>) -> Behavior<ToRecipient> {
    let record = self.clone();
    Behaviors::receive_message(move |message| {
      let ToRecipient::Question(reply_to) = message else {
        return Behaviors::stopped();
      };
      let mut record = record.lock();
      let name = record.name_of(&reply_to, &nobody);
      record.observed.received.push(name);
      Behaviors::same()
    })
  }

  /// An asker whose request functions say on `running` that they run, and end
  /// as `requests` tells.
  fn asker(
    &self,
    recipient: ActorRef<ToRecipient>,
    running: Sender<()>,
    requests: Receiver<Request>,
    turn_done: Sender<()>,
  ) -> Behavior<ToAsker> {
    let (record, requests) = (self.clone(), Arc::new(Mutex::new(requests)));
    let asker = Behaviors::receive(move |ctx: &mut dyn ActorContext<ToAsker>, message| {
      match message {
        | ToAsker::Ask(timeout) => {
          let _signal = TurnSignal(turn_done.clone());
          let (record, running, requests) = (record.clone(), running.clone(), Arc::clone(&requests));
          let request = move |reply_to: ActorRef<u32>| {
            record.lock().reply_to = Some(reply_to.clone());
            running.send(()).expect("the walk waits for the request function");
            let request = requests.lock().expect("no panic holds the requests").recv();
            match request.expect("the walk ends every request function") {
              | Request::Sent => ToRecipient::Question(reply_to),
              | Request::Failed => panic_any(TestException::new("cannot make the request")),
            }
          };
          ctx.ask(&recipient, timeout, request, outcome);
        },
        | ToAsker::Outcome(outcome) => record.lock().observed.outcomes.push(outcome),
      }
      Behaviors::same()
    });
    Behaviors::supervise(asker).on_failure::<TestException>(SupervisorStrategy::resume())
  }

  /// Records the questions among the dead letters of `kit`, on the thread that
  /// publishes them.
  fn listen(&self, kit: &ActorTestKit) {
    let (record, nobody) = (self.clone(), kit.system().dead_letters::<u32>());
    let system = kit.system().classic();
    let listener = system.downgrade().function_ref("dead-letters", move |_: Option<&ClassicActorRef>, event| {
      let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter").clone();
      let mut record = record.lock();
      let name = TypedDeadLetter::from_classic(letter).with_message(|message: &ToRecipient| match message {
        | ToRecipient::Question(reply_to) => record.name_of(reply_to, &nobody),
        | ToRecipient::Stop => "a stop".to_owned(),
      });
      record.observed.dead.extend(name);
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  }

  fn outcomes(&self) -> usize {
    self.lock().observed.outcomes.len()
  }

  fn received_len(&self) -> usize {
    self.lock().observed.received.len()
  }

  fn dead_len(&self) -> usize {
    self.lock().observed.dead.len()
  }

  /// Whether the reply address of the last ask takes a reply.
  fn is_open(&self) -> bool {
    let reply_to = self.lock().reply_to.as_ref().and_then(ActorRef::classic_ref);
    reply_to.is_some_and(|reply_to| !reply_to.is_terminated())
  }
}

fn outcome(result: StdResult<u32, Arc<dyn Error + Send + Sync>>) -> ToAsker {
  let (kind, reason) = match &result {
    | Ok(_) => ("reply", "reply"),
    | Err(failure) => {
      if failure.is::<TestException>() {
        ("statusFailure", "statusFailure")
      } else {
        let kind = if failure.is::<TimeoutException>() {
          "timeoutException"
        } else if failure.is::<NonPositiveAskTimeoutError>() {
          "illegalArgument"
        } else {
          "another failure"
        };
        let text = failure.to_string();
        let reason = if text.contains("had already been terminated") {
          "recipientEnded"
        } else if text.contains("must be positive") {
          "noTimeout"
        } else {
          "timeout"
        };
        (kind, reason)
      }
    },
  };
  ToAsker::Outcome(Outcome { kind: kind.to_owned(), reason: reason.to_owned() })
}

/// Runs what is left to run in `system`, without a tick of its scheduler.
fn settle(system: &WeakActorSystem) {
  while system.run_one() {}
}

struct Run {
  host: Host,
  kit: ActorTestKit,
  time: Option<ManualTime>,
  asker: ActorRef<ToAsker>,
  recipient: ActorRef<ToRecipient>,
  record: SharedRecord,
  running: Receiver<()>,
  requests: Sender<Request>,
  turn_done: Receiver<()>,
  /// The turn of the asker, while the request function runs (hand-driven hosts only).
  turn: Option<JoinHandle<()>>,
  /// Whether an ask request function is currently blocked waiting for `requests`.
  making: bool,
  /// Whether the asker waits for the outcome of the last ask.
  waits: bool,
  /// Whether the ask currently being made was started with a zero timeout.
  untimed: bool,
  /// Whether `stopRecipient` has already been executed in this walk.
  recipient_stopped: bool,
  /// When the reply address that is open ends (pooled hosts only).
  expires: Option<Instant>,
  timeout: Duration,
  patience: Duration,
  grace: Duration,
}

impl Run {
  fn start(host: Host) -> Self {
    let kit = ActorTestKit::with_setup("ContextAskReplay", host.setup());
    let time = (!host.is_pooled()).then(|| ManualTime::from_system(kit.system()));
    let record = SharedRecord::default();
    record.listen(&kit);
    let recipient = kit.spawn(record.recipient(kit.system().dead_letters()));
    let (runs, running) = mpsc::channel();
    let (requests, decided) = mpsc::channel();
    let (done_tx, turn_done) = mpsc::channel();
    let asker = kit.spawn(record.asker(recipient.clone(), runs, decided, done_tx));
    let settings = kit.test_kit_settings();
    let base_timeout = if host.is_pooled() { POOLED_TIMEOUT } else { TIMEOUT };
    let [timeout, patience, grace] = [base_timeout, PATIENCE, GRACE].map(|duration| settings.dilated(duration));
    Self {
      host,
      kit,
      time,
      asker,
      recipient,
      record,
      running,
      requests,
      turn_done,
      turn: None,
      making: false,
      waits: false,
      untimed: false,
      recipient_stopped: false,
      expires: None,
      timeout,
      patience,
      grace,
    }
  }

  fn system(&self) -> WeakActorSystem {
    self.kit.system().classic().downgrade()
  }

  /// Lets the asker ask, and returns while the request function runs.
  fn ask(&mut self, timeout: Duration) -> Result {
    let begins = Instant::now();
    self.untimed = timeout.is_zero();
    if self.host.is_pooled() {
      self.asker.tell(ToAsker::Ask(timeout));
    } else {
      let (asker, system) = (self.asker.clone(), self.system());
      self.turn = Some(thread::spawn(move || {
        asker.tell(ToAsker::Ask(timeout));
        settle(&system);
      }));
    }
    self.running.recv_timeout(self.patience)?;
    self.making = true;
    self.expires = (self.host.is_pooled() && self.record.is_open()).then_some(begins + timeout);
    Ok(())
  }

  /// Lets the request function end, and returns after the turn of the asker.
  fn end(&mut self, request: Request) -> Result {
    let before_outcomes = self.record.outcomes();
    let before_received = self.record.received_len();
    let before_dead = self.record.dead_len();
    self.requests.send(request)?;
    if self.host.is_pooled() {
      self.turn_done.recv_timeout(self.patience)?;
      self.making = false;
      if matches!(request, Request::Sent) {
        let delivered = self.wait_without_driving(self.patience, || {
          self.record.received_len() > before_received || self.record.dead_len() > before_dead
        });
        if !delivered {
          return Err(io::Error::other("pooled request was neither received nor dead-lettered").into());
        }
        if self.untimed || self.recipient_stopped || !self.record.is_open() {
          self.wait_without_driving(self.grace, || self.record.outcomes() > before_outcomes);
        }
      }
    } else {
      let turn = self.turn.take().ok_or_else(|| io::Error::other("no request function runs"))?;
      turn.join().map_err(|_| io::Error::other("the turn of the asker failed"))?;
      self.making = false;
      let _ = self.turn_done.try_recv();
    }
    self.waits = matches!(request, Request::Sent) && self.record.outcomes() == before_outcomes;
    Ok(())
  }

  fn reply(&mut self) -> Result {
    let before = self.record.outcomes();
    let reply_to = self.record.lock().reply_to.clone();
    reply_to.ok_or_else(|| io::Error::other("no request function got a reply address"))?.tell(42);
    if self.host.is_pooled() {
      self.wait_without_driving(self.patience, || !self.record.is_open());
      if self.waits {
        self.wait_without_driving(self.grace, || self.record.outcomes() > before);
      }
    }
    self.expires = None;
    self.waits = false;
    Ok(())
  }

  fn fail_reply(&mut self) -> Result {
    let before = self.record.outcomes();
    let reply_to = self.record.lock().reply_to.clone();
    let classic = reply_to
      .ok_or_else(|| io::Error::other("no request function got a reply address"))?
      .classic_ref()
      .ok_or_else(|| io::Error::other("reply address has no kernel reference"))?;
    classic.tell(Message::new(Status::failure(TestException::new("recipient failure"))), classic.no_sender());
    if self.host.is_pooled() {
      self.wait_without_driving(self.patience, || !self.record.is_open());
      if self.waits {
        self.wait_without_driving(self.grace, || self.record.outcomes() > before);
      }
    }
    self.expires = None;
    self.waits = false;
    Ok(())
  }

  fn stop_recipient(&mut self) -> Result {
    self.recipient_stopped = true;
    self.recipient.tell(ToRecipient::Stop);
    if self.host.is_pooled() {
      let stopped =
        self.wait_without_driving(self.patience, || self.recipient.classic_ref().is_none_or(|c| c.is_terminated()));
      if !stopped {
        return Err(io::Error::other("pooled recipient did not terminate").into());
      }
    }
    Ok(())
  }

  /// Advances the manual clock (or waits on real time for pooled hosts) past
  /// the ask's timeout, then settles the system until the reply address closes
  /// and any waiting asker receives its outcome.
  fn await_timeout(&mut self) -> Result {
    let before = self.record.outcomes();
    if let Some(time) = &self.time {
      time.time_passes(self.timeout + Duration::from_millis(200));
    } else {
      let expires = self.expires.take().ok_or_else(|| io::Error::other("no ask can time out"))?;
      thread::sleep(expires.saturating_duration_since(Instant::now()));
    }
    let closed = if self.host.is_pooled() {
      self.wait_without_driving(self.patience, || !self.record.is_open())
    } else {
      self.runs_until(self.patience, || !self.record.is_open())
    };
    if !closed {
      return Err(io::Error::other("the ask did not time out").into());
    }
    // Without the outcome the walk diverges here.
    if self.waits {
      if self.host.is_pooled() {
        self.wait_without_driving(self.grace, || self.record.outcomes() > before);
      } else {
        self.runs_until(self.grace, || self.record.outcomes() > before);
      }
    }
    self.waits = false;
    Ok(())
  }

  /// Waits for `done` on an autonomously dispatched pooled host without ever
  /// invoking `run_one` or `run_until_idle`.
  fn wait_without_driving(&self, limit: Duration, done: impl Fn() -> bool) -> bool {
    let poll = self.kit.test_kit_settings().dilated(POOLED_POLL);
    let limit = Instant::now() + limit;
    while !done() {
      if Instant::now() > limit {
        return false;
      }
      thread::sleep(poll);
    }
    true
  }

  /// Runs the system for `limit` at most, and returns whether `done` came true.
  fn runs_until(&self, limit: Duration, done: impl Fn() -> bool) -> bool {
    let (system, limit) = (self.system(), Instant::now() + limit);
    while !done() {
      if Instant::now() > limit {
        return false;
      }
      thread::yield_now();
      settle(&system);
    }
    true
  }
}

impl Drop for Run {
  /// A walk may end while a request function runs, which needs its answer
  /// before the system can end.
  fn drop(&mut self) {
    if self.making || self.turn.is_some() {
      self.end(Request::Failed).expect("the request function ends");
    }
  }
}

/// The system in which a walk runs its actors.
#[derive(Clone, Copy, Debug)]
enum Host {
  /// The threads of the walk run the mailboxes.
  Driven,
  /// A default execution context that runs each mailbox on the stack of the
  /// sender.
  CallersStack,
  /// Multi-thread pooled dispatcher that runs actor mailboxes autonomously
  /// without ever calling `run_one` or `run_until_idle`.
  Pooled,
}

impl Host {
  const fn is_pooled(self) -> bool {
    matches!(self, Self::Pooled)
  }

  const fn samples(self) -> usize {
    match self {
      | Self::Driven | Self::CallersStack => SAMPLES,
      | Self::Pooled => POOLED_SAMPLES,
    }
  }

  /// The setup of the system.
  fn setup(self) -> ActorSystemSetup {
    match self {
      | Self::Driven => ManualTime::config(),
      | Self::CallersStack => {
        let context = BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor));
        ManualTime::config().with_setup(std_dispatcher_prerequisites()).with_setup(context)
      },
      | Self::Pooled => {
        let factory = ChannelBoundary::new()
          .default_dispatcher_executor_factory()
          .expect("ChannelBoundary provides default ForkJoinExecutorFactory");
        let dispatchers =
          Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
        ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
      },
    }
  }
}

struct ContextAsk {
  host: Host,
  run: Option<Run>,
  /// What the last step left, read before its pace was checked.
  observed: Observed,
}

impl ContextAsk {
  fn take(&mut self, action: &str) -> Result {
    if action.starts_with("init") {
      self.run = None;
      self.run = Some(Run::start(self.host));
      return Ok(());
    }
    let run = self.run.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "ask" => run.ask(run.timeout),
      | "askWithoutTimeout" => run.ask(Duration::ZERO),
      | "sendRequest" => run.end(Request::Sent),
      | "failRequest" => run.end(Request::Failed),
      | "reply" | "replyWhileMaking" | "replyAfterFailure" => run.reply(),
      | "failReply" | "failReplyWhileMaking" | "failReplyAfterFailure" => run.fail_reply(),
      | "timePasses" | "timePassesWhileMaking" | "timePassesAfterFailure" => run.await_timeout(),
      | "stopRecipient" => run.stop_recipient(),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }
}

impl ReplayDriver for ContextAsk {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.take(step.action_taken())?;
    let run = self.run.as_ref().expect("the step ran");
    if !self.host.is_pooled() {
      settle(&run.system());
    }
    self.observed = Observed { open: run.record.is_open(), ..run.record.lock().observed.clone() };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContextAsk {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ContextAsk> for Observed {
  fn from_driver(driver: &ContextAsk) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(host: Host, init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ContextAsk { host, run: None, observed: Observed::default() });
  let config = Config {
    test_name: format!("context_ask_start {host:?} {init}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some(init.to_owned()),
      step: None,
      max_samples: Some(host.samples()),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
    } else {
      run_test(recorder, config)
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn context_ask_start_matches_quint_spec() {
  let expected = [
    "init",
    "ask",
    "askWithoutTimeout",
    "sendRequest",
    "failRequest",
    "reply",
    "failReply",
    "timePasses",
    "replyWhileMaking",
    "failReplyWhileMaking",
    "timePassesWhileMaking",
    "replyAfterFailure",
    "failReplyAfterFailure",
    "timePassesAfterFailure",
    "stopRecipient",
  ];
  for host in [Host::Driven, Host::CallersStack, Host::Pooled] {
    let walks = replay(host, "init");
    assert!(walks.divergences.is_empty(), "{host:?}: the ask diverges at {:?}", walks.divergences);
    assert_eq!(walks.actions, BTreeSet::from(expected.map(str::to_owned)), "{host:?}: the walks take every action");
  }
}

/// Each broken rule must part from the ask, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn context_ask_start_rejects_each_mutant() {
  let way = |action: &str, field: &str| -> Divergence { (action.to_owned(), vec![field.to_owned()]) };
  let waits_for_tick =
    BTreeSet::from([way("reply", "outcomes"), way("failReply", "outcomes"), way("timePasses", "outcomes")]);
  let ignores_status_failure = BTreeSet::from([
    (String::from("failReply"), vec![String::from("open"), String::from("outcomes")]),
    way("failReplyWhileMaking", "open"),
    way("failReplyAfterFailure", "open"),
  ]);
  let mutants = [
    ("initKeepsTheRequest", BTreeSet::from([way("sendRequest", "dead")])),
    ("initKeepsTheUntimedRequest", BTreeSet::from([way("sendRequest", "received"), way("sendRequest", "dead")])),
    ("initTimeoutForBoth", BTreeSet::from([way("sendRequest", "outcomes")])),
    ("initTimeoutFirst", BTreeSet::from([way("sendRequest", "outcomes")])),
    (
      "initPipesFirst",
      BTreeSet::from([
        way("failRequest", "outcomes"),
        way("reply", "outcomes"),
        way("failReply", "outcomes"),
        way("timePasses", "outcomes"),
      ]),
    ),
    ("initClosesTheAddress", BTreeSet::from([way("failRequest", "open")])),
    ("initWaitsForATick", waits_for_tick.clone()),
    ("initIgnoresStatusFailure", ignores_status_failure.clone()),
  ];
  for (init, expected) in mutants {
    assert_eq!(replay(Host::Driven, init).divergences, expected, "Driven `{init}`");
  }
  // Verify on an autonomously dispatched multi-thread host (never calling
  // `run_one` or `run_until_idle`) that missing outcome scheduling and ignored
  // `Status::failure` are rejected at the exact diverging actions.
  assert_eq!(replay(Host::Pooled, "initWaitsForATick").divergences, waits_for_tick, "Pooled `initWaitsForATick`");
  assert_eq!(
    replay(Host::Pooled, "initIgnoresStatusFailure").divergences,
    ignores_status_failure,
    "Pooled `initIgnoresStatusFailure`"
  );
}
