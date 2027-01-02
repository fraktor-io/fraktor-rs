// SPDX-License-Identifier: Apache-2.0
//! The latency of single requests. `TailLoad.scala` is the same for the JVM.
//!
//! One thread sends a request every [`Plan::interval`], whether or not the earlier ones are answered.
//! A latency counts from the moment at which the request was due, so that a pause delays every request
//! that falls into it, and not only the one that is under way.

use std::{
  collections::{BTreeMap, VecDeque},
  hint::spin_loop,
  mem::take,
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Sender},
    Arc,
  },
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::DispatcherExecutorFactory;
use serde_json::{json, Value};

use super::{
  plan::Plan,
  process_usage::ProcessUsage,
  protocol::{await_reply, TIMEOUT},
  thread_cpu::thread_cpu,
};

/// How many requests a batch of the warm-up has.
const BATCH: usize = 200;

/// A latency that was never recorded.
const MISSING: u64 = u64::MAX;

/// What a request carries, and for how long its response stays in use.
#[derive(Clone, Copy, Debug)]
pub(super) struct Load {
  /// The 64-bit words in the payload of a request and of its response, both allocated for it alone.
  pub words: usize,
  /// How many of the latest responses the handler keeps, as a session or a cache would.
  pub retained: usize,
}

impl Load {
  pub fn named(name: &str) -> Option<Self> {
    match name {
      | "tail_steady" => Some(Self { words: 0, retained: 0 }),
      | "tail_alloc_heavy" => Some(Self { words: 512, retained: 4_096 }),
      | _ => None,
    }
  }

  /// A new payload for the request `index`.
  pub fn payload(self, index: usize) -> Arc<[u64]> {
    (0..self.words).map(|word| (index + word) as u64).collect()
  }

  /// The sum of the indices of `requests` responses and of the words in them.
  pub fn checksum(self, requests: usize) -> u64 {
    let (requests, words) = (requests as u64, self.words as u64);
    requests * requests.saturating_sub(1) / 2 * (1 + words) + requests * (words * (words + 1) / 2)
  }
}

pub(super) struct Request {
  index: usize,
  due: Instant,
  payload: Arc<[u64]>,
}

struct Response {
  index: usize,
  due: Instant,
  payload: Arc<[u64]>,
}

/// Starts a new recording of so many requests.
struct Begin(usize, Sender<()>);

/// Asks for the recording of everything sent before.
struct Finish(Sender<Recording>);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Recording {
  /// In nanoseconds, by the index of the request.
  pub latencies: Vec<u64>,
  pub count: usize,
  pub checksum: u64,
}

impl Recording {
  /// Checks that each request was answered once, with the payload that belongs to it.
  pub fn check(self, load: Load, name: &str) -> Result<Vec<u64>, String> {
    let requests = self.latencies.len();
    if self.count != requests {
      return Err(format!("{name}: {} responses instead of {requests}", self.count));
    }
    if let Some(index) = self.latencies.iter().position(|latency| *latency == MISSING) {
      return Err(format!("{name}: no response to request {index}"));
    }
    if self.checksum != load.checksum(requests) {
      return Err(format!("{name}: checksum {} instead of {}", self.checksum, load.checksum(requests)));
    }
    Ok(self.latencies)
  }
}

/// Computes the payload of the response, or returns `None` to lose the request.
pub(super) type Answer = fn(&Request) -> Option<Arc<[u64]>>;

pub(super) fn answer(request: &Request) -> Option<Arc<[u64]>> {
  Some(request.payload.iter().map(|word| word + 1).collect())
}

struct Handler {
  recorder: ActorRef,
  answer: Answer,
  kept: VecDeque<Arc<[u64]>>,
  retained: usize,
}

impl Actor for Handler {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<Request>() {
      if let Some(payload) = (self.answer)(request) {
        self.kept.push_back(Arc::clone(&payload));
        if self.kept.len() > self.retained {
          self.kept.pop_front();
        }
        let response = Response { index: request.index, due: request.due, payload };
        self.recorder.tell(response, self.recorder.no_sender());
      }
    } else if let Some(Finish(reply)) = message.downcast_ref() {
      self.recorder.tell(Finish(reply.clone()), self.recorder.no_sender());
    }
    Ok(())
  }
}

#[derive(Default)]
struct Recorder(Recording);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(response) = message.downcast_ref::<Response>() {
      let latency = response.due.elapsed().as_nanos() as u64;
      self.0.count += 1;
      self.0.checksum += response.index as u64 + response.payload.iter().sum::<u64>();
      self.0.latencies[response.index] = latency;
    } else if let Some(Begin(requests, ready)) = message.downcast_ref() {
      self.0 = Recording { latencies: vec![MISSING; *requests], ..Recording::default() };
      ready.send(()).expect("begin receiver disappeared");
    } else if let Some(Finish(reply)) = message.downcast_ref() {
      reply.send(take(&mut self.0)).expect("recording receiver disappeared");
    }
    Ok(())
  }
}

/// The two actors of a tail trial, on one dispatcher thread as in every other suite.
pub(super) struct Service {
  system: ActorSystem,
  handler: ActorRef,
  recorder: ActorRef,
  load: Load,
}

impl Service {
  pub fn start(load: Load, answer: Answer) -> Self {
    let executor: Arc<dyn DispatcherExecutorFactory> = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, executor, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("CompareTail", Arc::new(ChannelBoundary::new()), setup);
    let recorder = system.actor_of(Props::new(Recorder::default));
    let target = recorder.clone();
    let handler = system.actor_of(Props::new(move || Handler {
      recorder: target.clone(),
      answer,
      kept: VecDeque::new(),
      retained: load.retained,
    }));
    Self { system, handler, recorder, load }
  }

  /// Sends one request every `interval` and returns what was recorded and how long it took.
  pub fn run(&self, requests: usize, interval: Duration) -> (Recording, Duration) {
    let (ready, started) = channel();
    self.recorder.tell(Begin(requests, ready), self.recorder.no_sender());
    await_reply(&started, "begin");
    let start = Instant::now();
    for index in 0..requests {
      let due = start + interval * index as u32;
      while Instant::now() < due {
        spin_loop();
      }
      let request = Request { index, due, payload: self.load.payload(index) };
      self.handler.tell(request, self.handler.no_sender());
    }
    let (reply, finished) = channel();
    self.handler.tell(Finish(reply), self.handler.no_sender());
    (await_reply(&finished, "finish"), start.elapsed())
  }

  pub fn shutdown(mut self) {
    self.system.terminate_and_run().await_result(TIMEOUT);
  }
}

/// How often each latency occurred, in rising order. Only the 8 highest bits of a latency are kept,
/// so that it is at most 0.8% too low.
pub(super) fn histogram(latencies: &[u64]) -> Vec<(u64, u64)> {
  let mut counts = BTreeMap::new();
  for latency in latencies {
    let dropped = (u64::BITS - latency.leading_zeros()).saturating_sub(8);
    *counts.entry(latency >> dropped << dropped).or_insert(0) += 1;
  }
  counts.into_iter().collect()
}

/// Measures the scenario `name` and returns the histogram of its latencies and its figures.
pub(super) fn measure(name: &str, plan: &Plan, progress: &dyn Fn()) -> Result<(Value, Value), String> {
  let load = Load::named(name).ok_or_else(|| format!("unknown trial {name:?}"))?;
  let service = Service::start(load, answer);
  progress();
  let warm_up = Instant::now();
  for _ in 0..plan.warm_up_batches {
    service.run(BATCH, plan.interval).0.check(load, name)?;
    progress();
  }
  let warm_up = warm_up.elapsed();
  let (before, generator) = (ProcessUsage::read(), thread_cpu());
  let (recording, wall) = service.run(plan.requests, plan.interval);
  let (generator, after) = (thread_cpu() - generator, ProcessUsage::read());
  let latencies = recording.check(load, name)?;
  progress();
  service.shutdown();
  let figures = json!({
    "measured_requests": plan.requests,
    "wall_ns": wall.as_nanos() as f64,
    "cpu_user_ns": (after.user - before.user).as_nanos() as f64,
    "cpu_system_ns": (after.system - before.system).as_nanos() as f64,
    "generator_cpu_ns": generator.as_nanos() as f64,
    "warm_up_ms": warm_up.as_millis() as f64,
  });
  Ok((json!(histogram(&latencies)), figures))
}

#[cfg(test)]
#[path = "tail_test.rs"]
mod tests;
