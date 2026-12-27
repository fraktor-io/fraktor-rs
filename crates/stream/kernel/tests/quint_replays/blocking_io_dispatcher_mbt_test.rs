// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Real-path `quint-connect` replay and named-divergence negative controls for
//! `specs/interface/blocking_io_dispatcher_contract.qnt` (#2790).

use std::{
  env,
  future::ready,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Condvar, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, dispatch_settings::DispatchSettings, setup::ActorSystemSetup},
  bytes::byte_string::ByteString,
  dispatch::{
    Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  io::{FileSinkStage, FileSourceStage, InputStreamSourceStage, IoResultFuture, OutputStreamSinkStage},
  materializer::StreamMaterializer,
  operators::lazy_future_unfold::UnfoldResourceSourceAsync,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_port::{
  file::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions},
  BlockingByteSinkPort, BlockingByteSourcePort, PortIoError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt};

const SPEC: &str = "specs/interface/blocking_io_dispatcher_contract.qnt";
const CUSTOM_IO_DISPATCHER: &str = "custom-blocking-io-dispatcher";

static SYSTEM_COUNTER: AtomicUsize = AtomicUsize::new(1);

const POSITIVE_RUNS: &[(&str, usize)] = &[
  ("fileSourceDefaultAndOverrideTest", 3),
  ("fileSinkDefaultAndOverrideTest", 3),
  ("inputStreamIsolationAndOverrideTest", 3),
  ("outputStreamAndUnfoldResourceDefaultTest", 5),
  ("customAliasRedirectsIoDispatcherTest", 5),
  ("restsAfterTheLastRunTest", 8),
];

const MUTANT_RUNS: &[(&str, &str)] = &[
  (
    "mutantUsesDefaultPoolTest",
    "step 1 MutantUsesDefaultPool.pool: expected {\"tag\":\"DefaultPool\"}, got {\"tag\":\"BlockingIoPool\"}",
  ),
  (
    "mutantIgnoresOverrideTest",
    "step 1 MutantIgnoresOverride.pool: expected {\"tag\":\"BlockingIoPool\"}, got {\"tag\":\"DefaultPool\"}",
  ),
  (
    "mutantIgnoresAliasTest",
    "step 2 MutantIgnoresAlias.pool: expected {\"tag\":\"BlockingIoPool\"}, got {\"tag\":\"CustomIoPool\"}",
  ),
  ("mutantBlocksDownstreamTest", "step 1 MutantBlocksDownstream.emittedWhileBlocked: expected false, got true"),
];

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.parse::<f64>().ok())
    .filter(|value| value.is_finite() && *value > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum AliasTarget {
  BuiltinBlockingIo,
  CustomIo,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  #[serde(rename = "NoOperator")]
  None,
  FileSource,
  FileSink,
  InputStreamSource,
  OutputStreamSink,
  UnfoldResourceAsync,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum ConfiguredDispatcher {
  Unset,
  IoDispatcher,
  DefaultDispatcher,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum ExecutionPool {
  NotRun,
  BlockingIoPool,
  DefaultPool,
  CustomIoPool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  alias_target: AliasTarget,
  operator: Operator,
  configured: ConfiguredDispatcher,
  pool: ExecutionPool,
  is_async: bool,
  blocked_read: bool,
  emitted_while_blocked: bool,
  runs: usize,
}

impl Default for Observation {
  fn default() -> Self {
    Self {
      alias_target: AliasTarget::BuiltinBlockingIo,
      operator: Operator::None,
      configured: ConfiguredDispatcher::Unset,
      pool: ExecutionPool::NotRun,
      is_async: false,
      blocked_read: false,
      emitted_while_blocked: false,
      runs: 0,
    }
  }
}

type CollectedState<T> = Arc<(Mutex<(Vec<T>, bool)>, Condvar)>;

struct CollectingSubscriber<T> {
  state: CollectedState<T>,
}

impl<T: Send + 'static> CollectingSubscriber<T> {
  fn new() -> (Arc<Self>, CollectedState<T>) {
    let state = Arc::new((Mutex::new((Vec::new(), false)), Condvar::new()));
    (Arc::new(Self { state: state.clone() }), state)
  }
}

impl<T: Send + 'static> Subscriber<T> for CollectingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(4)
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    let (lock, cv) = &*self.state;
    lock.lock().expect("collector").0.push(element);
    cv.notify_all();
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    let (lock, cv) = &*self.state;
    lock.lock().expect("collector").1 = true;
    cv.notify_all();
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let (lock, cv) = &*self.state;
    lock.lock().expect("collector").1 = true;
    cv.notify_all();
    Ok(())
  }
}

struct RecordingChannel {
  bytes: Vec<u8>,
  threads: Arc<Mutex<Vec<String>>>,
}

impl FileChannelPort for RecordingChannel {
  fn read_at(&mut self, buffer: &mut [u8], position: u64) -> Result<usize, PortIoError> {
    self.threads.lock().expect("threads").push(current_thread_name());
    let offset = usize::try_from(position).unwrap_or(self.bytes.len());
    if offset >= self.bytes.len() {
      return Ok(0);
    }
    let count = buffer.len().min(self.bytes.len() - offset);
    buffer[..count].copy_from_slice(&self.bytes[offset..offset + count]);
    Ok(count)
  }

  fn write_all(&mut self, _bytes: &[u8]) -> Result<(), PortIoError> {
    self.threads.lock().expect("threads").push(current_thread_name());
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

struct RecordingOpener {
  bytes: Vec<u8>,
  threads: Arc<Mutex<Vec<String>>>,
}

impl FileChannelOpenerPort for RecordingOpener {
  fn open_read(&self, _path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    self.threads.lock().expect("threads").push(current_thread_name());
    Ok(Box::new(RecordingChannel { bytes: self.bytes.clone(), threads: self.threads.clone() }))
  }

  fn open_write(
    &self,
    _path: &str,
    _options: FileWriteOptions,
    _start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    self.threads.lock().expect("threads").push(current_thread_name());
    Ok(Box::new(RecordingChannel { bytes: Vec::new(), threads: self.threads.clone() }))
  }
}

struct RecordingByteSource {
  emitted: bool,
  latch: Option<Arc<(Mutex<bool>, Condvar)>>,
  threads: Arc<Mutex<Vec<String>>>,
}

impl BlockingByteSourcePort for RecordingByteSource {
  fn read(&mut self, buffer: &mut [u8]) -> Result<usize, PortIoError> {
    self.threads.lock().expect("threads").push(current_thread_name());
    if !self.emitted {
      self.emitted = true;
      buffer[0] = b'M';
      Ok(1)
    } else {
      if let Some(latch) = &self.latch {
        let (lock, cv) = &**latch;
        let mut released = lock.lock().expect("latch");
        while !*released {
          released = cv.wait(released).expect("latch wait");
        }
      }
      Ok(0)
    }
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

struct RecordingByteSink {
  threads: Arc<Mutex<Vec<String>>>,
}

impl BlockingByteSinkPort for RecordingByteSink {
  fn write_all(&mut self, _bytes: &[u8]) -> Result<(), PortIoError> {
    self.threads.lock().expect("threads").push(current_thread_name());
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

fn current_thread_name() -> String {
  thread::current().name().unwrap_or("<unnamed>").to_owned()
}

fn classify_configured(attributes: &Attributes) -> ConfiguredDispatcher {
  match attributes.get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher) {
    | Some(DispatcherAttribute::IO_DISPATCHER) => ConfiguredDispatcher::IoDispatcher,
    | Some(DispatcherAttribute::DEFAULT_DISPATCHER) => ConfiguredDispatcher::DefaultDispatcher,
    | _ => ConfiguredDispatcher::Unset,
  }
}

fn classify_pool(system_name: &str, thread_names: &[String]) -> ExecutionPool {
  assert!(!thread_names.is_empty(), "expected stage execution to record at least one thread name");
  let blocking_prefix = format!("{system_name}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-");
  let default_prefix = format!("{system_name}-{DEFAULT_DISPATCHER_ID}-");
  let custom_prefix = format!("{system_name}-{CUSTOM_IO_DISPATCHER}-");
  if thread_names.iter().all(|name| name.starts_with(&blocking_prefix)) {
    ExecutionPool::BlockingIoPool
  } else if thread_names.iter().all(|name| name.starts_with(&default_prefix)) {
    ExecutionPool::DefaultPool
  } else if thread_names.iter().all(|name| name.starts_with(&custom_prefix)) {
    ExecutionPool::CustomIoPool
  } else {
    panic!("unexpected executing thread names for {system_name}: {thread_names:?}");
  }
}

fn await_io_result(future: &IoResultFuture) {
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while !future.is_completed() {
    assert!(Instant::now() < deadline, "timed out waiting for IoResultFuture");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}

fn await_count<T>(state: &CollectedState<T>, min_items: usize, expect_complete: bool) -> bool {
  let (lock, cv) = &**state;
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  let mut guard = lock.lock().expect("collector");
  while guard.0.len() < min_items || (expect_complete && !guard.1) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
      return false;
    }
    let (next, _) = cv.wait_timeout(guard, remaining).expect("collector wait");
    guard = next;
  }
  true
}

fn start_system(alias_target: AliasTarget) -> (String, ActorSystem, StreamMaterializer) {
  let id = SYSTEM_COUNTER.fetch_add(1, Ordering::Relaxed);
  let system_name = format!("BlockingIoMbt{id}");
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default executor");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
  let mut dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default.clone(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let mut settings = DispatchSettings::new();
  if alias_target == AliasTarget::CustomIo {
    dispatchers = dispatchers.with_executor(CUSTOM_IO_DISPATCHER, default, Throughput::new(1));
    settings.alias_dispatcher(DispatcherAttribute::IO_DISPATCHER, CUSTOM_IO_DISPATCHER);
  }
  let setup =
    ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(settings);
  let mut system = ActorSystem::with_setup(&system_name, boundary, setup);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  system.run_until_idle();
  (system_name, system, materializer)
}

#[derive(Default)]
struct BlockingIoDriver {
  state: Observation,
}

impl BlockingIoDriver {
  fn execute_operator(&mut self, op: Operator, override_default: bool, blocking_isolation: bool) {
    let (system_name, system, materializer) = start_system(self.state.alias_target);
    let threads = Arc::new(Mutex::new(Vec::new()));
    let (configured, is_async, emitted_while_blocked) = match op {
      | Operator::FileSource => {
        let opener: Arc<dyn FileChannelOpenerPort> =
          Arc::new(RecordingOpener { bytes: b"hi".to_vec(), threads: threads.clone() });
        let mut source = FileSourceStage::new(opener, "virtual", 2, 0).expect("a positive chunk size").into_source();
        if override_default {
          source = source.add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
        }
        let configured = classify_configured(source.attributes());
        let is_async = source.attributes().is_async();
        let (sub, collected) = CollectingSubscriber::new();
        source.run_with(&Sink::from_subscriber(sub), &materializer).expect("run file source");
        assert!(await_count(&collected, 1, true), "file source did not complete");
        (configured, is_async, false)
      },
      | Operator::FileSink => {
        let opener: Arc<dyn FileChannelOpenerPort> =
          Arc::new(RecordingOpener { bytes: Vec::new(), threads: threads.clone() });
        let mut sink = FileSinkStage::new(opener, "virtual", FileWriteOptions::overwrite(), 0).into_sink();
        if override_default {
          sink = sink.add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
        }
        let configured = classify_configured(sink.attributes());
        let is_async = sink.attributes().is_async();
        let future =
          Source::single(ByteString::from_string("hi")).run_with(&sink, &materializer).expect("run file sink");
        await_io_result(&future);
        (configured, is_async, false)
      },
      | Operator::InputStreamSource => {
        let latch = blocking_isolation.then(|| Arc::new((Mutex::new(false), Condvar::new())));
        let latch_for_source = latch.clone();
        let threads_for_source = threads.clone();
        let mut source = InputStreamSourceStage::new(
          move || {
            Ok(Box::new(RecordingByteSource {
              emitted: false,
              latch: latch_for_source.clone(),
              threads: threads_for_source.clone(),
            }) as Box<dyn BlockingByteSourcePort>)
          },
          1,
        )
        .expect("a positive chunk size")
        .into_source();
        if override_default {
          source = source.add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
        }
        let configured = classify_configured(source.attributes());
        let is_async = source.attributes().is_async();
        let (sub, collected) = CollectingSubscriber::new();
        source.run_with(&Sink::from_subscriber(sub), &materializer).expect("run input stream source");
        let emitted_before_unblock = await_count(&collected, 1, !blocking_isolation);
        if let Some(latch) = latch {
          let (lock, cv) = &*latch;
          *lock.lock().expect("latch") = true;
          cv.notify_all();
          assert!(await_count(&collected, 1, true), "input stream source did not complete after unblock");
        }
        (configured, is_async, blocking_isolation && emitted_before_unblock)
      },
      | Operator::OutputStreamSink => {
        let threads_for_sink = threads.clone();
        let mut sink =
          OutputStreamSinkStage::new(
            move || {
              Ok(Box::new(RecordingByteSink { threads: threads_for_sink.clone() }) as Box<dyn BlockingByteSinkPort>)
            },
            false,
          )
          .into_sink();
        if override_default {
          sink = sink.add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
        }
        let configured = classify_configured(sink.attributes());
        let is_async = sink.attributes().is_async();
        let future =
          Source::single(ByteString::from_string("hi")).run_with(&sink, &materializer).expect("run output stream sink");
        await_io_result(&future);
        (configured, is_async, false)
      },
      | Operator::UnfoldResourceAsync => {
        let threads_create = threads.clone();
        let threads_read = threads.clone();
        let mut source = UnfoldResourceSourceAsync::new(
          move || {
            threads_create.lock().expect("threads").push(current_thread_name());
            Box::pin(ready(Ok(1_u8)))
          },
          move |_: &u8| {
            threads_read.lock().expect("threads").push(current_thread_name());
            Box::pin(ready(Ok(None::<ByteString>)))
          },
          |_| Box::pin(ready(Ok(()))),
        )
        .into_source();
        if override_default {
          source = source.add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
        }
        let configured = classify_configured(source.attributes());
        let is_async = source.attributes().is_async();
        let (sub, collected) = CollectingSubscriber::new();
        source.run_with(&Sink::from_subscriber(sub), &materializer).expect("run unfold resource async");
        assert!(await_count(&collected, 0, true), "unfold resource async did not complete");
        (configured, is_async, false)
      },
      | Operator::None => panic!("cannot run NoOperator"),
    };
    let pool = classify_pool(&system_name, &threads.lock().expect("threads"));
    materializer.shutdown();
    system.terminate();
    self.state = Observation {
      alias_target: self.state.alias_target,
      operator: op,
      configured,
      pool,
      is_async,
      blocked_read: blocking_isolation,
      emitted_while_blocked,
      runs: self.state.runs + 1,
    };
  }
}

impl ReplayDriver for BlockingIoDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.state = Observation::default(),
      | "SetCustomAlias" => self.state.alias_target = AliasTarget::CustomIo,
      | "RunDefault" => {
        let op: Operator = pick(step, "op");
        self.execute_operator(op, false, false);
      },
      | "RunOverridden" => {
        let op: Operator = pick(step, "op");
        self.execute_operator(op, true, false);
      },
      | "RunBlockingIsolation" | "MutantBlocksDownstream" => {
        self.execute_operator(Operator::InputStreamSource, false, true);
      },
      | "MutantUsesDefaultPool" => {
        self.execute_operator(Operator::FileSource, false, false);
      },
      | "MutantIgnoresOverride" => {
        self.execute_operator(Operator::FileSink, true, false);
      },
      | "MutantIgnoresAlias" => {
        self.execute_operator(Operator::OutputStreamSink, false, false);
      },
      // The trace has used up its runs: nothing runs, and the last observation is compared again.
      | "Idle" => {},
      | other => panic!("unknown action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.state.clone())
  }
}

impl Driver for BlockingIoDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<BlockingIoDriver> for Observation {
  fn from_driver(driver: &BlockingIoDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn blocking_io_dispatcher_replays_all_runs() {
  replay_mbt(SPEC, POSITIVE_RUNS, BlockingIoDriver::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn blocking_io_dispatcher_follows_the_cached_runs() {
  replay_cached_runs("blocking_io_dispatcher_contract", POSITIVE_RUNS, BlockingIoDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn blocking_io_dispatcher_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANT_RUNS, BlockingIoDriver::default);
}
