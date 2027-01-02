// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runs the streams of `ActorSource` and `ActorSink` on the threads of a real system, which nobody drives.
//!
//! The cases are those of Pekko's
//! `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-176`, which runs on
//! such a system as well. A shutdown of the materializer is not among them: a publisher is the upstream here, and its
//! boundary passes the abort on as a failure (`ActorGraphInterpreter.scala:896-904`), which is not the end that the
//! contract describes.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc::{self, Receiver},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem as ClassicActorSystem},
    logging::LogLevel,
    setup::ActorSystemSetup,
    ActorIdentity, ClassicActorSystemProvider, Identify, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::{classic::ClassicActorRefOps, typed::TypedActorRefOps},
  behavior::Behaviors,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  materializer::{StreamMaterializer, SystemMaterializer},
};
use fraktor_stream_testkit::testkit::{PublisherEvent, SubscriberEvent, TestPublisher, TestSubscriber};
use fraktor_stream_typed_kernel::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::Result as QuintResult;
use serde::Deserialize;

use crate::{
  dilated, init_message, DropTok, Endpoint, Phase, Progress, Sender, SinkObs, SinkTarget, Snapshot, SnkMsg, SrcMsg,
};

/// What a listener hears, each message with its sender.
pub(crate) type Heard<M> = Receiver<(M, Option<ClassicActorRef>)>;

/// How long no actor answers any more before the answers are complete.
const QUIET: Duration = Duration::from_millis(50);

/// How long a step waits for what has to happen.
fn limit() -> Duration {
  dilated(Duration::from_secs(5))
}

/// Waits until `done`, or until the time is up. The comparison with the contract then names what is missing.
fn settle(done: impl Fn() -> bool) {
  let deadline = Instant::now() + limit();
  while !done() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// Makes an actor of `system` that hands each message it gets to the test, and who sent it.
pub(crate) fn listener<M: Clone + Send + Sync + 'static>(
  system: &ClassicActorSystem,
  name: &str,
) -> (ActorRef<M>, Heard<M>) {
  let (sender, receiver) = mpsc::channel();
  let listener = system.downgrade().function_ref(name, move |from, message| {
    let message = message.downcast_ref::<M>().cloned().expect("a message of the protocol");
    // The test may have ended.
    drop(sender.send((message, from.cloned())));
  });
  (listener.to_typed(), receiver)
}

enum Upstream {
  Plain(Arc<TestPublisher<SnkMsg>>),
  Acknowledged(Arc<TestPublisher<()>>),
}

impl Upstream {
  fn send(&self) {
    match self {
      | Self::Plain(upstream) => upstream.send_next(SnkMsg::Plain),
      | Self::Acknowledged(upstream) => upstream.send_next(()),
    }
  }

  fn complete(&self) {
    match self {
      | Self::Plain(upstream) => upstream.send_complete(),
      | Self::Acknowledged(upstream) => upstream.send_complete(),
    }
  }

  fn fail(&self) {
    let error = StreamError::from_message("boom");
    match self {
      | Self::Plain(upstream) => upstream.send_error(error),
      | Self::Acknowledged(upstream) => upstream.send_error(error),
    }
  }

  /// Waits for the cancellation, before which the stream may subscribe and request.
  fn expect_cancellation(&self) {
    loop {
      let event = match self {
        | Self::Plain(upstream) => upstream.expect_event(),
        | Self::Acknowledged(upstream) => upstream.expect_event(),
      };
      if event == PublisherEvent::CancelSubscription {
        return;
      }
    }
  }
}

struct RunningSink {
  upstream: Upstream,
  target: ActorRef<SnkMsg>,
  seen: Heard<SnkMsg>,
  auto_ack: Arc<AtomicBool>,
  failures: Arc<AtomicUsize>,
  obs: Arc<Mutex<SinkObs>>,
}

impl RunningSink {
  fn next(&self) -> SnkMsg {
    self.seen.recv_timeout(limit()).expect("the target gets a message").0
  }

  fn target_has_stopped(&self) -> bool {
    self.target.to_classic().expect("a classic target").is_terminated()
  }
}

struct RunningSource {
  actor: ClassicActorRef,
  downstream: Arc<TestSubscriber<SrcMsg>>,
  acks: Heard<String>,
}

struct RunningHarness {
  system: ActorSystem<()>,
  materializer: StreamMaterializer,
  endpoint: Endpoint,
  phase: Phase,
  offered: usize,
  emitted: usize,
  dropped: Arc<AtomicUsize>,
  source: Option<RunningSource>,
  sink: Option<RunningSink>,
  /// Who sent the last acknowledgement of a source.
  ack_sender: Sender,
  /// The system actors right before the stream runs.
  before: BTreeSet<String>,
}

impl Drop for RunningHarness {
  fn drop(&mut self) {
    drop(self.system.terminate().try_await_result(limit()));
  }
}

impl RunningHarness {
  fn new(endpoint: Endpoint) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let default = boundary.default_dispatcher_executor_factory().expect("threads of its own");
    let internal = boundary.internal_dispatcher_executor_factory().expect("threads of its own");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    // The test harness captures no output of the threads.
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites());
    let setup = setup.with_setup(silent).with_setup(dispatchers);
    let system = ActorSystem::with_setup(Behaviors::empty(), "RunningSourceSink", boundary, setup);
    let materializer =
      SystemMaterializer::get(&system).create_additional_system_materializer().expect("a running materializer");
    let mut harness = Self {
      system,
      materializer,
      endpoint,
      phase: Phase::New,
      offered: 0,
      emitted: 0,
      dropped: Arc::default(),
      ack_sender: Sender::Unheard,
      source: None,
      sink: None,
      before: BTreeSet::new(),
    };
    if endpoint == Endpoint::Direct {
      harness.start_sink(false);
      harness.phase = Phase::Running;
    }
    harness
  }

  /// Returns the paths of the live children of the system guardian, each of which answers an `Identify`.
  fn system_actors(&self) -> BTreeSet<String> {
    let (answers, found) = mpsc::channel();
    let classic = self.system.classic_system();
    let listener = classic.downgrade().function_ref("systemActors", move |_sender, message| {
      let actor = message.downcast_ref::<ActorIdentity>().and_then(ActorIdentity::actor_ref);
      drop(answers.send(actor.map(|actor| actor.path().to_string())));
    });
    classic.actor_selection_from_string("/system/*").tell(Identify::new(()), listener);
    let first = found.recv_timeout(limit()).expect("a system actor answers");
    let mut names = BTreeSet::from_iter(first);
    while let Ok(name) = found.recv_timeout(dilated(QUIET)) {
      names.extend(name);
    }
    names
  }

  fn start_sink(&mut self, init_fails: bool) {
    let (seen_by_target, seen) = listener::<SnkMsg>(self.system.classic_system(), "seen");
    let auto_ack = Arc::new(AtomicBool::new(false));
    let obs = Arc::new(Mutex::new(SinkObs::default()));
    let (auto, shared) = (auto_ack.clone(), obs.clone());
    let props = Props::new(move || SinkTarget {
      auto_ack: Arc::clone(&auto),
      obs: Arc::clone(&shared),
      seen: seen_by_target.clone(),
    });
    let target = self.system.classic_system().downgrade().system_actor_of(props, "sinkTarget").expect("a target");
    let target = target.to_typed::<SnkMsg>();
    self.before = self.system_actors();
    let failures = Arc::new(AtomicUsize::new(0));
    let calls = failures.clone();
    let failed = move |error: StreamError| {
      calls.fetch_add(1, Ordering::AcqRel);
      if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
        SnkMsg::Abrupt
      } else {
        SnkMsg::Failed
      }
    };
    let upstream = if self.endpoint == Endpoint::Direct {
      let upstream = TestPublisher::probe();
      let sink = ActorSink::actor_ref(target.clone(), SnkMsg::Complete, failed);
      Source::from_publisher(upstream.clone()).to(sink).run(&self.materializer).expect("the stream runs");
      Upstream::Plain(upstream)
    } else {
      let upstream = TestPublisher::probe();
      let sink = ActorSink::actor_ref_with_backpressure(
        target.clone(),
        SnkMsg::Elem,
        init_message(init_fails, obs.clone()),
        Some("ACK".to_owned()),
        SnkMsg::Complete,
        failed,
      );
      Source::from_publisher(upstream.clone()).to(sink).run(&self.materializer).expect("the stream runs");
      Upstream::Acknowledged(upstream)
    };
    self.sink = Some(RunningSink { upstream, target, seen, auto_ack, failures, obs });
  }

  fn start_source(&mut self) {
    assert_eq!(self.endpoint, Endpoint::AckSource, "the other sources talk to no actor");
    let (ack_to, acks) = listener::<String>(self.system.classic_system(), "acks");
    self.before = self.system_actors();
    let source = ActorSource::actor_ref_with_backpressure::<SrcMsg, String>(
      ack_to,
      "ACK".into(),
      |message| matches!(message, SrcMsg::Drain).then_some(CompletionStrategy::Draining),
      |_| None,
    );
    let downstream = TestSubscriber::manual_probe();
    let graph = source.to(Sink::from_subscriber(downstream.clone()));
    let actor = graph.run(&self.materializer).expect("the stream runs");
    downstream.expect_subscription();
    self.source = Some(RunningSource { actor: actor.to_classic().expect("the stage"), downstream, acks });
    self.phase = Phase::Running;
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "Create" => self.start_source(),
      | "InitSink" => {
        self.start_sink(false);
        let SnkMsg::Init(_) = self.sink().next() else { panic!("the init message comes first") };
        self.phase = Phase::Waiting;
      },
      | "InitFails" => {
        self.start_sink(true);
        self.receive_terminal();
      },
      | _ if self.source.is_some() => self.source_step(action),
      | _ => self.sink_step(action),
    }
  }

  fn sink(&self) -> &RunningSink {
    self.sink.as_ref().expect("a sink")
  }

  fn sink_step(&mut self, action: &str) {
    match action {
      | "Buffer" | "Send" | "Reentrant" => {
        self.offered += 1;
        let sink = self.sink();
        sink.auto_ack.store(action == "Reentrant", Ordering::Release);
        sink.upstream.send();
        if action != "Buffer" {
          self.receive_element();
        }
        if action == "Reentrant" {
          self.phase = Phase::Running;
        }
      },
      | "Ack" => {
        let (buffered, stage) = {
          let mut obs = self.sink().obs.lock().expect("observations");
          obs.acknowledgements += 1;
          (self.offered > obs.delivered, obs.stage.clone().expect("the stage has sent the init message"))
        };
        stage.to_typed::<String>().tell("ACK".into());
        if buffered {
          self.receive_element();
        } else if self.phase == Phase::Draining {
          self.receive_terminal();
        } else {
          self.phase = Phase::Running;
        }
      },
      | "Defer" => {
        self.sink().upstream.complete();
        self.phase = Phase::Draining;
      },
      | "TargetStops" => {
        let sink = self.sink();
        sink.target.tell(SnkMsg::Stop);
        sink.upstream.expect_cancellation();
        // The target is dead, so only the function of the sink shows the last message.
        settle(|| sink.target_has_stopped() && sink.failures.load(Ordering::Acquire) > 0);
        self.phase = Phase::Cancelled;
      },
      | "Complete" => {
        self.sink().upstream.complete();
        self.receive_terminal();
      },
      | "Fail" => {
        self.sink().upstream.fail();
        self.receive_terminal();
      },
      | _ => panic!("unexpected action {action}"),
    }
  }

  fn receive_element(&mut self) {
    match self.sink().next() {
      | SnkMsg::Plain if self.endpoint == Endpoint::Direct => {},
      | SnkMsg::Elem(_, ()) => {
        if self.phase != Phase::Draining {
          self.phase = Phase::Waiting;
        }
      },
      | message => panic!("expected an element, received {message:?}"),
    }
  }

  fn receive_terminal(&mut self) {
    self.phase = match self.sink().next() {
      | SnkMsg::Complete => Phase::Completed,
      | SnkMsg::Failed => Phase::Failed,
      | SnkMsg::Abrupt => Phase::Abrupt,
      | message => panic!("expected the end, received {message:?}"),
    };
  }

  fn source_step(&mut self, action: &str) {
    let rt = self.source.as_ref().expect("a source");
    match action {
      | "Enqueue" | "BeforeAck" => {
        let offered = action == "Enqueue";
        self.offered += usize::from(offered);
        let token = DropTok(Arc::new(AtomicBool::new(!offered)), self.dropped.clone());
        rt.actor.to_typed().tell(SrcMsg::Data(Arc::new(token)));
        if !offered {
          self.end_source();
        }
      },
      | "Emit" => {
        rt.downstream.request(1);
        rt.downstream.expect_next_pf(|message| {
          let SrcMsg::Data(token) = message else { return None };
          token.0.store(true, Ordering::Release);
          Some(())
        });
        let (message, from) = rt.acks.recv_timeout(limit()).expect("an acknowledgement");
        assert_eq!(message, "ACK");
        self.ack_sender = Sender::of_ack(from.as_ref(), &rt.actor);
        self.emitted += 1;
      },
      | "Drain" => {
        rt.actor.to_typed().tell(SrcMsg::Drain);
        self.end_source();
      },
      | "Cancel" => {
        rt.downstream.cancel();
        self.phase = Phase::Cancelled;
        self.settle_source();
      },
      | _ => panic!("unexpected action {action}"),
    }
  }

  /// Takes the end of the stream from downstream.
  fn end_source(&mut self) {
    let rt = self.source.as_ref().expect("a source");
    self.phase = match rt.downstream.expect_event() {
      | SubscriberEvent::OnComplete => Phase::Completed,
      | SubscriberEvent::OnError(_) => Phase::Failed,
      | SubscriberEvent::OnNext(_) | SubscriberEvent::OnSubscribe(_) => panic!("expected the end of the stream"),
    };
    self.settle_source();
  }

  /// Waits until the stage has stopped and let go of the elements that it still had.
  fn settle_source(&self) {
    let rt = self.source.as_ref().expect("a source");
    settle(|| rt.actor.is_terminated() && self.offered == self.emitted + self.dropped.load(Ordering::Acquire));
  }

  fn observe(&self, progress: Rc<RefCell<Progress>>) -> Snapshot {
    // The quiet time of the census also shows a message too many, so it comes first.
    let intermediaries = if self.source.is_some() || self.sink.is_some() {
      self.system_actors().difference(&self.before).count()
    } else {
      0
    };
    let mut snapshot = Snapshot {
      endpoint: self.endpoint,
      phase: self.phase,
      offered: self.offered,
      delivered: self.emitted,
      pending: self.offered.saturating_sub(self.emitted + self.dropped.load(Ordering::Acquire)),
      terminal_count: 0,
      initialized: false,
      target_alive: true,
      credits: 0,
      source_actor_alive: self.source.as_ref().is_some_and(|rt| !rt.actor.is_terminated()),
      intermediaries,
      sender: self.ack_sender,
      progress: Some(progress),
    };
    if let Some(sink) = &self.sink {
      let obs = sink.obs.lock().expect("observations");
      snapshot.initialized = obs.initialized;
      snapshot.delivered = obs.delivered;
      snapshot.credits = obs.acknowledgements;
      snapshot.pending = self.offered.saturating_sub(obs.delivered);
      snapshot.sender = obs.sender;
      snapshot.target_alive = !sink.target_has_stopped();
      // A dead recipient cannot acknowledge delivery. Observe the failure adapter instead.
      snapshot.terminal_count =
        if snapshot.target_alive { obs.terminals } else { sink.failures.load(Ordering::Acquire) };
    }
    snapshot
  }
}

pub(crate) struct RunningReplay {
  harness: Option<RunningHarness>,
  progress: Rc<RefCell<Progress>>,
}

impl RunningReplay {
  pub(crate) const fn new(progress: Rc<RefCell<Progress>>) -> Self {
    Self { harness: None, progress }
  }
}

impl ReplayDriver for RunningReplay {
  type State = Snapshot;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().into();
    if progress.action == "Start" {
      let endpoint = Endpoint::deserialize(step.nondet_pick("endpoint").expect("endpoint").clone())?;
      self.harness = Some(RunningHarness::new(endpoint));
    } else {
      self.harness.as_mut().expect("start").drive(&progress.action);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Snapshot> {
    Ok(self.harness.as_ref().expect("start").observe(self.progress.clone()))
  }
}
