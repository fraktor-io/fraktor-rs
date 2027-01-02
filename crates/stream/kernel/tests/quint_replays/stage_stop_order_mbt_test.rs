// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `specs/interface/stage_stop_order_contract.qnt` on a real `GraphInterpreter` with a stream supervisor.
//!
//! The brittle code of the user panics for real, and so do the drops of its error and of the elements. Two panics that
//! meet end the test process.

use std::{
  error::Error,
  fmt,
  future::Future,
  panic::panic_any,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, PoisonError,
  },
  task::{Context, Wake, Waker},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Debug, LogEvent, LogLevel},
  },
  event::EventClass,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSink, ActorRefSink, ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SinkStage},
  shape::OutletId,
  stage::{
    callback::AsyncFeedback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
  stage_actor::{StageActorReceive, StreamSupervisor},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/interface/stage_stop_order_contract.qnt";
const CACHE: &str = "stage_stop_order_contract";
const OUT: OutletId = OutletId::new(0);
const LIMIT: usize = 1_000;
const BUFFER: u32 = 2;

const START: &str = "start";
const ANSWER: &str = "answer";
const DONE: &str = "done";
const FAILED: &str = "failed";

const RUNS: &[(&str, usize)] = &[
  ("thePromisesFailTogetherTest", 4),
  ("everyListenerHearsBehindAPanicTest", 5),
  ("aStageWithoutPromisesStopsTest", 2),
  ("theSinkEndsAfterItsLastElementTest", 4),
  ("theTargetHearsOfTheAbruptEndTest", 4),
  ("theTargetHearsOfTheAbruptEndBehindTheBufferTest", 7),
  ("thePlainSinkTellsNothingMoreTest", 3),
  ("theHeadMakesRoomTest", 4),
  ("theBufferMakesRoomTest", 5),
  ("everyElementGoesBehindThePanicOfTheLogTest", 4),
  ("everyElementGoesWithTheTailTest", 4),
  ("everyElementGoesWithTheBufferTest", 4),
];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantPromisesFailFirstTest", "step 3 Stop.settledEarly: expected 2, got 0"),
  ("mutantErrorForEachPromiseTest", "step 3 Stop.errors: expected 2, got 1"),
  ("mutantListenerEndsTheRoundTest", "step 3 Stop.woken: expected 1, got 2"),
  (
    "mutantFlagBeforeTheMessageTest",
    "step 2 Finish.lastWord: expected {\"tag\":\"Completion\"}, got {\"tag\":\"CompletionThenFailure\"}",
  ),
  (
    "mutantPlainFlagBehindTheMessageTest",
    "step 1 Finish.lastWord: expected {\"tag\":\"CompletionThenFailure\"}, got {\"tag\":\"Completion\"}",
  ),
  ("mutantNewElementMeetsThePanicTest", "step 3 Take.released: expected 2, got 3"),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Stage {
  Waiting,
  AcknowledgedSink,
  PlainSink,
  DropHeadSource,
  DropTailSource,
  DropBufferSource,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum LastWord {
  Nothing,
  Completion,
  CompletionThenFailure,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  is_running: bool,
  taken: usize,
  told: usize,
  released: usize,
  last_word: LastWord,
  pending: usize,
  woken: usize,
  errors: usize,
  settled_early: usize,
}

/// An error whose `Drop` panics.
#[derive(Debug)]
struct BrittleError;

impl fmt::Display for BrittleError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("the code of the user breaks (expected)")
  }
}

impl Error for BrittleError {}

impl Drop for BrittleError {
  fn drop(&mut self) {
    panic!("the drop of the error panics (expected)");
  }
}

/// The listener of a promise.
struct Listener {
  woken: Arc<AtomicUsize>,
  is_brittle: bool,
}

impl Wake for Listener {
  fn wake(self: Arc<Self>) {
    self.woken.fetch_add(1, Ordering::SeqCst);
    if self.is_brittle {
      panic_any(StreamError::from_error(BrittleError));
    }
  }
}

/// An element. The source keeps a copy of it, and a brittle copy panics in its `Drop`.
struct Element {
  is_copy: bool,
  is_brittle: bool,
  released: Arc<AtomicUsize>,
}

impl Clone for Element {
  fn clone(&self) -> Self {
    Self { is_copy: true, is_brittle: self.is_brittle, released: Arc::clone(&self.released) }
  }
}

impl Drop for Element {
  fn drop(&mut self) {
    if self.is_copy {
      self.released.fetch_add(1, Ordering::SeqCst);
      assert!(!self.is_brittle, "the drop of the element panics (expected)");
    }
  }
}

type Feedbacks = Arc<Mutex<Vec<AsyncFeedback>>>;

/// Counts the promises that are settled when the behaviour of the stage actor goes.
struct AtTheStop {
  feedbacks: Feedbacks,
  settled: Arc<Mutex<Option<usize>>>,
}

impl Drop for AtTheStop {
  fn drop(&mut self) {
    let feedbacks = self.feedbacks.lock().expect("feedbacks");
    let settled = feedbacks.iter().filter(|feedback| feedback.value().is_some()).count();
    *self.settled.lock().expect("settled") = Some(settled);
  }
}

/// What the target of a sink got.
#[derive(Default)]
struct Mail {
  words: Vec<&'static str>,
  elements: usize,
  stage: Option<ActorRef>,
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// Never asks for an element.
struct Downstream;

impl InHandler for Downstream {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    panic!("nobody asked for an element")
  }
}

struct Running {
  system: ActorSystem,
  graph: GraphInterpreter,
  /// The index of the stage under test.
  stage: usize,
  is_brittle: bool,
  /// The reference that feeds the source.
  feed: Option<ActorRef>,
  taken: usize,
  mail: Arc<Mutex<Mail>>,
  released: Arc<AtomicUsize>,
  feedbacks: Feedbacks,
  woken: Arc<AtomicUsize>,
  settled: Arc<Mutex<Option<usize>>>,
}

fn upstream() -> StageLogic {
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  upstream
}

fn downstream() -> StageLogic {
  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(Downstream));
  downstream
}

fn waiting(at_the_stop: AtTheStop) -> StageLogic {
  let mut stage = StageLogic::new(vec![0], vec![]);
  stage.set_in_handler(0, Box::new(Downstream));
  stage.set_pre_start(move |cx| {
    cx.get_stage_actor(StageActorReceive::new(move |_, _, _| {
      let _kept = &at_the_stop;
      Ok(())
    }))?;
    Ok(())
  });
  stage
}

/// The target runs on the thread of the sink, so that its panic ends the `tell`.
fn target(system: &mut ActorSystem, mail: &Arc<Mutex<Mail>>, is_brittle: bool) -> ActorRef {
  let mail = Arc::clone(mail);
  system.function_ref("target", move |sender, message| {
    let word = [START, DONE, FAILED].into_iter().find(|word| message == *word);
    {
      let mut mail = mail.lock().unwrap_or_else(PoisonError::into_inner);
      match word {
        | Some(START) => mail.stage = sender.cloned(),
        | Some(word) => mail.words.push(word),
        | None => mail.elements += 1,
      }
    }
    assert!(!is_brittle || word != Some(DONE), "the target refuses the completion (expected)");
  })
}

fn sink_logic(sink: Box<dyn SinkStage<Mat = NotUsed>>, supervisor: &StreamSupervisor) -> StageLogic {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty().with_supervisor(supervisor.clone()));
  sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("the sink").0
}

fn overflow_strategy(stage: Stage) -> OverflowStrategy {
  match stage {
    | Stage::DropHeadSource => OverflowStrategy::DropHead,
    | Stage::DropTailSource => OverflowStrategy::DropTail,
    | Stage::DropBufferSource => OverflowStrategy::DropBuffer,
    | Stage::Waiting | Stage::AcknowledgedSink | Stage::PlainSink => panic!("{stage:?} is no source"),
  }
}

/// A subscriber of the event stream runs inside the call that logs.
fn read_the_log(system: &mut ActorSystem, is_brittle: bool) {
  let reader = system.function_ref("reads-the-log", move |_, message| {
    let log = message.downcast_ref::<Debug>().and_then(Debug::message);
    let is_overflow = log.is_some_and(|text| text.contains("buffer is full"));
    assert!(!is_brittle || !is_overflow, "the reader of the log panics (expected)");
  });
  system.event_stream().set_log_level(LogLevel::Debug);
  system.event_stream().subscribe(Some(reader), EventClass::of::<Debug>());
}

impl Running {
  fn start(stage: Stage, is_brittle: bool) -> Self {
    let mut system = ActorSystem::new("StageStopOrder", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    system.run_until_idle();
    let (mail, feedbacks, settled) = (Arc::default(), Feedbacks::default(), Arc::default());
    let mut feed = None;
    let (stages, index) = match stage {
      | Stage::Waiting => {
        let at_the_stop = AtTheStop { feedbacks: Arc::clone(&feedbacks), settled: Arc::clone(&settled) };
        (vec![upstream(), waiting(at_the_stop)], 1)
      },
      | Stage::AcknowledgedSink => {
        let sink = ActorRefBackpressureSink::<usize>::new(
          target(&mut system, &mail, is_brittle),
          |_, element| Message::new(element),
          |_| Message::new(START),
          Some(ANSWER),
          Message::new(DONE),
          |_| Message::new(FAILED),
        );
        (vec![upstream(), sink_logic(Box::new(sink), &supervisor)], 1)
      },
      | Stage::PlainSink => {
        let target = target(&mut system, &mail, is_brittle);
        let sink = ActorRefSink::<usize>::new(target, Message::new(DONE), |_| Message::new(FAILED));
        (vec![upstream(), sink_logic(Box::new(sink), &supervisor)], 1)
      },
      | Stage::DropHeadSource | Stage::DropTailSource | Stage::DropBufferSource => {
        read_the_log(&mut system, is_brittle);
        let (completion, failure) = (CompletionMatcher::empty(), FailureMatcher::empty());
        let source = ActorRefSource::<Element>::new(completion, failure, BUFFER, overflow_strategy(stage));
        let (logic, reference) = source.try_create_logic(0, &Attributes::none(), &supervisor).expect("the source");
        feed = Some(reference);
        (vec![logic, downstream()], 0)
      },
    };
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0)))];
    let mut graph = GraphInterpreter::new(stages, connections).with_supervisor(supervisor);
    graph.init();
    let (released, woken) = (Arc::default(), Arc::default());
    let mut running =
      Self { system, graph, stage: index, is_brittle, feed, taken: 0, mail, released, feedbacks, woken, settled };
    running.pump();
    running
  }

  /// Runs the actors and the stages until nothing is left to do.
  fn pump(&mut self) {
    loop {
      self.system.run_until_idle();
      if self.graph.run_async_inputs(usize::MAX, LIMIT) + self.graph.execute(LIMIT) == 0 {
        break;
      }
    }
  }

  fn invoke(&mut self) {
    let invoked = self.graph.with_stage_context(self.stage, |cx| {
      cx.async_callback(|_, ()| panic!("the stage stops first")).invoke_with_feedback(())
    });
    let mut feedback = invoked.expect("the stage runs");
    let waker = Waker::from(Arc::new(Listener { woken: Arc::clone(&self.woken), is_brittle: self.is_brittle }));
    assert!(Pin::new(&mut feedback).poll(&mut Context::from_waker(&waker)).is_pending());
    self.feedbacks.lock().expect("feedbacks").push(feedback);
  }

  fn take(&mut self) {
    if let Some(feed) = &self.feed {
      let released = Arc::clone(&self.released);
      feed.tell(Element { is_copy: false, is_brittle: self.is_brittle, released }, feed.no_sender());
    } else {
      let pushed = self.graph.with_stage_context(0, |cx| cx.push(OUT, self.taken));
      pushed.expect("the upstream runs").expect("the sink has asked");
    }
    self.taken += 1;
    self.pump();
  }

  fn play(&mut self, action: &str) {
    match action {
      | "Invoke" => self.invoke(),
      | "Stop" => {
        self.graph.finish();
        assert!(self.settled.lock().expect("settled").is_some(), "the stage actor has stopped");
      },
      | "Take" => self.take(),
      | "Acknowledge" => {
        let stage = self.mail.lock().expect("mail").stage.clone().expect("the sink has told its name");
        stage.tell(ANSWER, stage.no_sender());
        self.pump();
      },
      | "Finish" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).expect("the upstream runs");
        self.pump();
      },
      | "Idle" => self.pump(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  /// The promises that wait, and the number of different errors of the others.
  fn promises(&self) -> (usize, usize) {
    let feedbacks = self.feedbacks.lock().expect("feedbacks");
    let mut errors = Vec::<StreamError>::new();
    for outcome in feedbacks.iter().filter_map(AsyncFeedback::value) {
      let error = outcome.expect_err("the stage has stopped");
      if !errors.iter().any(|known| known.same_instance(&error)) {
        errors.push(error);
      }
    }
    (feedbacks.iter().filter(|feedback| feedback.value().is_none()).count(), errors.len())
  }

  fn seen(&self) -> Seen {
    let mail = self.mail.lock().unwrap_or_else(PoisonError::into_inner);
    let (pending, errors) = self.promises();
    Seen {
      is_running: !self.graph.stage(self.stage).is_finalized(),
      taken: self.taken,
      told: mail.elements,
      released: self.released.load(Ordering::SeqCst),
      last_word: match mail.words.as_slice() {
        | [] => LastWord::Nothing,
        | [DONE] => LastWord::Completion,
        | [DONE, FAILED] => LastWord::CompletionThenFailure,
        | other => panic!("the model knows no such end: {other:?}"),
      },
      pending,
      woken: self.woken.load(Ordering::SeqCst),
      errors,
      settled_early: self.settled.lock().expect("settled").unwrap_or(0),
    }
  }
}

#[derive(Default)]
struct StageStopOrder(Option<Running>);

impl ReplayDriver for StageStopOrder {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      self.0 = Some(Running::start(pick(step, "stage"), pick(step, "isBrittle")));
    } else {
      self.0.as_mut().expect("a run starts with `Begin`").play(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for StageStopOrder {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StageStopOrder> for Seen {
  fn from_driver(driver: &StageStopOrder) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_stop_order_replays_the_runs() {
  replay_mbt(SPEC, RUNS, StageStopOrder::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_stop_order_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, StageStopOrder::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stage_stop_order_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, StageStopOrder::default);
}

#[test]
fn stage_stop_order_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, StageStopOrder::default);
}
