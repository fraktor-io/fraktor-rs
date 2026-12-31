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

//! Reads of a materialized value inside of its own `Clone`, on a host that proves its contexts and on one that only
//! names them (#3925).
//!
//! Pekko's `FlowMonitor.state` (`GraphStages.scala:182-187`) and the value of `SinkQueue.pull` (`Sinks.scala:365-374`)
//! never wait. The host of this binary gives every thread the same `ExecutionHost::context_id`, which safe code may do,
//! and a thread proves its context only when the test says so. The replays play `clone_host_boundary.qnt`
//! of the stream kernel.

use std::{
  cell::{Cell, RefCell},
  env, fmt,
  marker::PhantomData,
  mem,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  ptr,
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{
  define_execution_host, execution_host, ExecutionHost, PanicPayload, UniqueContextId, WakeSignal,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  flow_control::{
    monitor::{FlowMonitorState, MonitorFlow},
    queue::QueueSinkStage,
  },
  interpreter::{Connection, GraphInterpreter},
  operators::{basic_sources_sinks::HeadSink, FlowStage, SinkStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

const SPEC: &str = "../../crates/stream/kernel/specs/boundary/clone_host_boundary.qnt";

const CACHE: &str = "clone_host_boundary";
const EVENT_LIMIT: usize = 32;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("monitorOnAProvingHostTest", 6),
  ("pullOnAProvingHostTest", 6),
  ("sinkOnAProvingHostTest", 6),
  ("monitorOnANamingHostTest", 6),
  ("pullOnANamingHostTest", 6),
  ("sinkOnANamingHostTest", 6),
];

const MUTANTS: &[(&str, &str)] = &[
  // A cell that goes by `ExecutionHost::context_id`: whoever has the name of the reader gets the element.
  ("mutantNameLetsAnotherIntoAMonitorTest", "step 2 OtherReads.other: expected Element, got Waits"),
  ("mutantNameLetsAnotherIntoAPullTest", "step 2 OtherReads.other: expected Element, got Waits"),
  // A cell that does not ask for the proof.
  ("mutantProofIsIgnoredByAMonitorTest", "step 2 ReadsInside.answer: expected Waits, got Element"),
  ("mutantProofIsIgnoredByAPullTest", "step 2 ReadsInside.answer: expected Waits, got Element"),
];

thread_local! {
  static PROVES: Cell<bool> = const { Cell::new(false) };
  static ANSWERS: RefCell<Option<Sender<Answer>>> = const { RefCell::new(None) };
}

struct OneNameForAll;

impl ExecutionHost for OneNameForAll {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn unique_context_id(&self) -> Option<UniqueContextId> {
    // SAFETY: a variable of this thread has the address for as long as the thread lives, and nobody else makes a proof.
    let prove = |own: &Cell<bool>| unsafe { UniqueContextId::new(ptr::from_ref(own).addr()) };
    PROVES.with(|proves| proves.get().then(|| prove(proves)))
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  /// A context asks for it when it has found the element with somebody.
  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    ANSWERS.with_borrow(|answers| {
      if let Some(answers) = answers {
        tell(answers, Answer::Waits);
      }
    });
    Some(Box::<Signal>::default())
  }
}

define_execution_host!(OneNameForAll);

#[derive(Default)]
struct Signal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for Signal {
  fn notify(&self) {
    *self.raised.lock().expect("the signal") = true;
    self.wakeup.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let raised = self.raised.lock().expect("the signal");
    let (mut raised, _) = self.wakeup.wait_timeout_while(raised, max, |raised| !*raised).expect("the signal");
    mem::take(&mut *raised)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  Clones,
  Element,
  Waits,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Host {
  Proves,
  Names,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Handle {
  Monitor,
  Pull,
  Sink,
}

type Hook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// An element that is `Send` and not `Sync`, which is all that a stream asks of it. The first `Clone` after the test
/// has set the hook runs it, so a nested one is a plain clone.
struct Element {
  on_clone: Hook,
  not_sync: PhantomData<Cell<()>>,
}

impl Clone for Element {
  fn clone(&self) -> Self {
    let code = self.on_clone.lock().expect("the hook").take();
    if let Some(code) = code {
      code();
    }
    Self { on_clone: Arc::clone(&self.on_clone), not_sync: PhantomData }
  }
}

/// An upstream that the test moves, and a downstream that takes what comes.
struct Ends;

impl OutHandler for Ends {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Ends {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<Element>(IN).map(drop)
  }
}

/// A running graph of an upstream, the stage under test and, behind a flow, a downstream.
struct Stream(GraphInterpreter);

impl Stream {
  fn sink<M>(create: impl FnOnce(&CreateContext<'_>) -> Result<(StageLogic, M), StreamError>) -> (Self, M) {
    let (stage, mat) = Self::create(create);
    (Self::start(vec![stage], vec![]), mat)
  }

  fn flow<M>(create: impl FnOnce(&CreateContext<'_>) -> Result<(StageLogic, M), StreamError>) -> (Self, M) {
    let (stage, mat) = Self::create(create);
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Ends));
    downstream.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    (Self::start(vec![stage, downstream], vec![Connection::new(Some((1, 0)), Some((2, 0)))]), mat)
  }

  fn create<M>(create: impl FnOnce(&CreateContext<'_>) -> Result<(StageLogic, M), StreamError>) -> (StageLogic, M) {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    create(&CreateContext::new(&attributes, &env)).expect("the stage under test")
  }

  fn start(behind: Vec<StageLogic>, mut connections: Vec<Connection>) -> Self {
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Ends));
    connections.insert(0, Connection::new(Some((0, 0)), Some((1, 0))));
    let mut graph = GraphInterpreter::new([upstream].into_iter().chain(behind).collect(), connections);
    graph.init();
    graph.execute(EVENT_LIMIT);
    Self(graph)
  }

  fn push(&mut self, element: Element) {
    self.0.with_stage_context(0, |cx| cx.push(OUT, element).expect("a demand")).expect("a running upstream");
    self.rest();
  }

  /// Handles what the handles of the stage have asked, and every signal that follows.
  fn rest(&mut self) {
    self.0.run_async_inputs(EVENT_LIMIT, EVENT_LIMIT);
    self.0.execute(EVENT_LIMIT);
  }
}

/// Reads the handle, drops the clone, and says whether there was one.
type Read = Arc<dyn Fn() -> bool + Send + Sync>;

impl Handle {
  const ALL: [Self; 3] = [Self::Monitor, Self::Pull, Self::Sink];

  /// The handle of a stream that has got `element`.
  fn with(self, element: Element) -> (Stream, Read) {
    let (mut stream, read): (Stream, Read) = match self {
      | Self::Monitor => {
        let (stream, monitor) =
          Stream::flow(|cx| MonitorFlow::<Element>::new().create_logic_and_materialized_value(0, 1, cx));
        (stream, Arc::new(move || matches!(monitor.state(), FlowMonitorState::Received(_))))
      },
      | Self::Pull => {
        let (stream, queue) =
          Stream::sink(|cx| QueueSinkStage::<Element>::new(1).create_logic_and_materialized_value(0, cx));
        let pull = queue.pull();
        (stream, Arc::new(move || matches!(pull.value(), Some(Ok(Some(_))))))
      },
      | Self::Sink => {
        let (stream, head) = Stream::sink(|cx| HeadSink::<Element>::new().create_logic_and_materialized_value(0, cx));
        (stream, Arc::new(move || matches!(head.value(), Some(Ok(_)))))
      },
    };
    stream.rest();
    stream.push(element);
    (stream, read)
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  answer: Answer,
  other: Answer,
}

/// What the running `Clone` does next. It returns when nobody tells it anything any more.
struct ReadAgain;

/// A context whose `Clone` runs until the test lets it return.
struct Cloning {
  orders: Sender<ReadAgain>,
  answers: Receiver<Answer>,
}

struct HostBench {
  host: Host,
  on_clone: Hook,
  read: Read,
  _stream: Stream,
  cloning: Option<Cloning>,
  waiting: Option<Receiver<Answer>>,
  seen: Seen,
}

impl HostBench {
  fn start(host: Host, handle: Handle) -> Self {
    let on_clone = Hook::default();
    let (stream, read) = handle.with(Element { on_clone: Arc::clone(&on_clone), not_sync: PhantomData });
    let seen = Seen { answer: Answer::NotAsked, other: Answer::NotAsked };
    Self { host, on_clone, read, _stream: stream, cloning: None, waiting: None, seen }
  }

  /// Reads the handle on a thread of its own. A thread that waits for itself never ends, as the spec says, and goes
  /// with the process.
  fn read_on_a_thread(&self, answer: &Sender<Answer>) {
    let (host, read, answer) = (self.host, Arc::clone(&self.read), answer.clone());
    thread::spawn(move || {
      PROVES.set(host == Host::Proves);
      ANSWERS.set(Some(answer.clone()));
      assert!(read(), "the stream has got its element");
      tell(&answer, Answer::Element);
    });
  }

  fn clone_starts(&mut self) {
    let ((orders, told), (answer, answers)) = (channel(), channel());
    let (inner, arrived) = (Arc::clone(&self.read), answer.clone());
    let first = move || {
      tell(&arrived, Answer::Clones);
      while let Ok(ReadAgain) = told.recv() {
        assert!(inner(), "the stream has got its element");
        tell(&arrived, Answer::Element);
      }
    };
    *self.on_clone.lock().expect("the hook") = Some(Box::new(first));
    self.read_on_a_thread(&answer);
    self.seen = Seen { answer: next(&answers), other: Answer::NotAsked };
    self.cloning = Some(Cloning { orders, answers });
  }

  fn reads_inside(&mut self) {
    let cloning = self.cloning.as_ref().expect("a clone runs");
    cloning.orders.send(ReadAgain).expect("the clone listens");
    self.seen.answer = next(&cloning.answers);
  }

  fn other_reads(&mut self) {
    let (answer, answers) = channel();
    self.read_on_a_thread(&answer);
    self.seen.other = next(&answers);
    self.waiting = Some(answers);
  }

  fn clone_returns(&mut self) {
    let Cloning { orders, answers } = self.cloning.take().expect("a clone runs");
    drop(orders);
    self.seen.answer = next(&answers);
    if let Some(waiting) = self.waiting.take() {
      self.seen.other = next(&waiting);
    }
  }
}

/// Says `answer` to the test, which may have ended with the clone still running.
fn tell(answers: &Sender<Answer>, answer: Answer) {
  match answers.send(answer) {
    | Ok(()) | Err(_) => {},
  }
}

/// Scales `limit` by `FRAKTOR_TEST_TIME_FACTOR`.
fn dilated(limit: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|text| text.trim().parse::<f64>().ok());
  limit.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 1.0).unwrap_or(1.0))
}

/// What the context says next. It always says something: that it clones, that it has the element, or that it waits.
fn next(answers: &Receiver<Answer>) -> Answer {
  answers.recv_timeout(dilated(Duration::from_secs(10))).expect("an answer of the context")
}

#[test]
fn a_context_with_a_proof_reads_the_handle_inside_of_its_own_clone() {
  for handle in Handle::ALL {
    let mut bench = HostBench::start(Host::Proves, handle);
    bench.clone_starts();
    bench.reads_inside();
    assert_eq!(bench.seen.answer, Answer::Element, "{handle:?}: the clone waits for its own read");
    bench.other_reads();
    assert_eq!(bench.seen.other, Answer::Waits, "{handle:?}: another context shares the element");
    bench.clone_returns();
    assert_eq!(bench.seen, Seen { answer: Answer::Element, other: Answer::Element }, "{handle:?}");
  }
}

#[test]
fn two_threads_of_one_name_never_share_the_element_of_a_handle() {
  assert_eq!((execution_host().context_id(), execution_host().unique_context_id()), (Some(1), None));
  for handle in Handle::ALL {
    let mut bench = HostBench::start(Host::Names, handle);
    bench.clone_starts();
    bench.other_reads();
    assert_eq!(bench.seen.other, Answer::Waits, "{handle:?}: two threads have an element that is not `Sync`");
    bench.clone_returns();
    assert_eq!(bench.seen, Seen { answer: Answer::Element, other: Answer::Element }, "{handle:?}");
  }
}

#[derive(Default)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

/// The answers of the spec, or those of the handle with the place to write the first difference to.
#[derive(Deserialize)]
#[serde(transparent)]
struct Compared {
  seen: Seen,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.seen.fmt(f)
  }
}

impl PartialEq for Compared {
  /// The state of the spec is on the left.
  fn eq(&self, actual: &Self) -> bool {
    let mut progress = actual.progress.as_ref().expect("the handle's state is on the right").borrow_mut();
    let (want, got) = (&self.seen, &actual.seen);
    let fields = [("answer", want.answer, got.answer), ("other", want.other, got.other)];
    let first = fields.into_iter().find(|(_, want, got)| want != got);
    progress.difference = first.map(|(field, want, got)| {
      format!("step {} {}.{field}: expected {want:?}, got {got:?}", progress.steps - 1, progress.action)
    });
    first.is_none()
  }
}

#[derive(Default)]
struct Hosted {
  bench: Option<HostBench>,
  progress: Rc<RefCell<Progress>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} records {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{}.{name}: {error}", step.action_taken()))
}

impl ReplayDriver for Hosted {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    if step.action_taken() == "Init" {
      self.bench = Some(HostBench::start(pick(step, "host"), pick(step, "handle")));
      return Ok(());
    }
    let bench = self.bench.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "CloneStarts" => bench.clone_starts(),
      | "ReadsInside" => bench.reads_inside(),
      | "OtherReads" => bench.other_reads(),
      | "CloneReturns" => bench.clone_returns(),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let seen = self.bench.as_ref().expect("`Init` comes first").seen.clone();
    Ok(Compared { seen, progress: Some(Rc::clone(&self.progress)) })
  }
}

impl Driver for Hosted {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Hosted> for Compared {
  fn from_driver(driver: &Hosted) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// Replays `run`, and gives its number of states or the first divergence.
fn replay(run: &str, mode: ReplayMode) -> Result<usize, String> {
  let driver = Hosted::default();
  let progress = Rc::clone(&driver.progress);
  let result = match mode {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(env!("CARGO_MANIFEST_DIR").as_ref(), &format!("{CACHE}/{run}"), driver)
    },
    | ReplayMode::Live => {
      let main = Some(CACHE.into());
      let test = TestConfig { spec: SPEC.into(), main, test: run.into(), max_samples: Some(1), seed: "0x739".into() };
      run_test(driver, TestRunner { test_name: run.into(), gen_config: test })
    },
  };
  let mut progress = progress.borrow_mut();
  match (result, progress.difference.take()) {
    | (Ok(()), None) => Ok(progress.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (result, difference) => panic!("{run}: replay status {result:?}, difference {difference:?}"),
  }
}

fn assert_follows_the_runs(mode: ReplayMode) {
  for (run, states) in RUNS {
    assert_eq!(replay(run, mode), Ok(*states), "{run}");
  }
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (run, difference) in MUTANTS {
    assert_eq!(replay(run, mode), Err((*difference).to_owned()), "{run}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clone_host_replays_the_runs() {
  assert_follows_the_runs(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clone_host_rejects_the_mutants() {
  assert_rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn clone_host_follows_the_cached_runs() {
  assert_follows_the_runs(ReplayMode::Cache);
  assert_rejects_each_mutant(ReplayMode::Cache);
}
