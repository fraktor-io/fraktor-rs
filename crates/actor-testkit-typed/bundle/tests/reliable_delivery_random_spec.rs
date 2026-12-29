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

//! Pekko v2.0.0 ReliableDeliveryRandomSpec: lost messages and a durable queue that fails. Each case
//! runs with whole and with chunked messages (`ReliableDeliveryRandomSpec.scala:224-229`).
//!
//! Upstream seeds its generator with the current time and runs in real time. Here the seeds are
//! fixed and only the test moves the time, so every run takes the same path.

mod reliable_delivery_durable_queue;

use std::{
  collections::BTreeSet,
  fmt::Debug,
  result::Result as StdResult,
  sync::{
    mpsc::{channel, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, supervision::ActorError};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
  delivery::{
    durable_producer_queue::State, Confirmed, ConsumerController, ConsumerControllerSettings, Delivery,
    ProducerController, ProducerControllerSettings, RequestNext,
  },
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};
use reliable_delivery_durable_queue::{state_holder, test_durable_producer_queue};

const SEEDS: u64 = 8;
const PRODUCER_ID: &str = "p-1";
/// Until the first message is confirmed, two controllers send it and requests for it in a circle
/// (ConsumerControllerImpl.scala:341-342, 732, ProducerControllerImpl.scala:481-483), and each step
/// runs a limited part of that. A shorter step makes a run with a failed queue take seconds.
const STEP: Duration = Duration::from_millis(10);
/// `ReliableDeliveryRandomSpec.scala:147`, in the time of [`ManualTime`].
const PATIENCE: Duration = Duration::from_secs(120);
/// `TestConsumer.scala:108-112` ignores the length of a delay that is not zero.
const CONFIRM_DELAY: Duration = Duration::from_millis(10);

/// The SplitMix64 generator.
struct Random(u64);

impl Random {
  fn next(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut mixed = self.0;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
  }

  /// A number from zero up to, but not including, one.
  fn fraction(&mut self) -> f64 {
    (self.next() >> 11) as f64 / (1_u64 << 53) as f64
  }

  /// `rnd.nextInt(40).millis`.
  fn delay(&mut self) -> Duration {
    Duration::from_millis(self.next() % 40)
  }
}

/// How a failure of the durable queue is named among the lost commands.
const QUEUE_FAILED: &str = "DurableProducerQueue";
const RESEND: &str = "ProducerController(Resend {";

/// The names of the commands that the network lost.
type Lost = Arc<Mutex<Vec<&'static str>>>;

/// `RandomFlakyNetwork` (`ReliableDeliveryRandomSpec.scala:45-63`). The protocol between the
/// controllers is private, so a command is known by the start of its debug text.
struct RandomFlakyNetwork {
  random: Arc<Mutex<Random>>,
  drop_probability: f64,
  droppable: &'static [&'static str],
  lost: Lost,
}

impl<M: Debug + Send + 'static> BehaviorInterceptor<M> for RandomFlakyNetwork {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: M,
    target: &ReceiveTarget<'_, M>,
  ) -> StdResult<PartialReceive<M>, ActorError> {
    let text = format!("{message:?}");
    if let Some(name) = self.droppable.iter().find(|name| text.starts_with(**name)) {
      if self.random.lock().expect("random").fraction() < self.drop_probability {
        self.lost.lock().expect("lost").push(name);
        return Ok(PartialReceive::Handled(Behaviors::same()));
      }
    }
    target.apply(ctx, message)
  }
}

#[derive(Debug)]
struct Collected {
  producer_ids: BTreeSet<String>,
  /// Sequence number and content of every delivery.
  jobs: Vec<(u64, String)>,
}

/// What a test actor reports: the end of the run, or what upstream throws for.
type Report = Sender<StdResult<Collected, String>>;

#[derive(Clone, Debug)]
enum TestProducerCommand {
  RequestNext(ActorRef<String>),
  Tick,
}

/// `TestProducer.scala:31-86`.
fn test_producer(
  delay: Duration,
  report: Report,
  controller: ActorRef<ProducerController<String>>,
) -> Behavior<TestProducerCommand> {
  Behaviors::setup(move |ctx| {
    let request_next =
      ctx.message_adapter(|request: RequestNext<String>| TestProducerCommand::RequestNext(request.send_next_to));
    controller.tell(ProducerController::start(request_next));
    if delay.is_zero() {
      return producer_without_delay(1);
    }
    let report = report.clone();
    Behaviors::with_timers(move |timers| {
      timers.start_timer_with_fixed_delay("tick", TestProducerCommand::Tick, delay).expect("start the tick timer");
      producer_idle(0, report.clone())
    })
  })
}

fn producer_idle(n: u64, report: Report) -> Behavior<TestProducerCommand> {
  Behaviors::receive_message(move |command| match command {
    | TestProducerCommand::Tick => Behaviors::same(),
    | TestProducerCommand::RequestNext(send_to) => producer_active(n + 1, send_to, report.clone()),
  })
}

fn producer_active(n: u64, send_to: ActorRef<String>, report: Report) -> Behavior<TestProducerCommand> {
  Behaviors::receive_message(move |command| match command {
    | TestProducerCommand::Tick => {
      send_to.tell(job(n));
      producer_idle(n, report.clone())
    },
    | TestProducerCommand::RequestNext(_) => {
      report.send(Err(format!("unexpected RequestNext before sending {n}"))).expect("the test listens");
      Behaviors::stopped()
    },
  })
}

fn producer_without_delay(n: u64) -> Behavior<TestProducerCommand> {
  Behaviors::receive_message(move |command| match command {
    | TestProducerCommand::RequestNext(send_to) => {
      send_to.tell(job(n));
      producer_without_delay(n + 1)
    },
    | TestProducerCommand::Tick => Behaviors::unhandled(),
  })
}

fn job(n: u64) -> String {
  format!("msg-{n}")
}

#[derive(Clone, Debug)]
enum TestConsumerCommand {
  JobDelivery(Delivery<String>),
  SomeAsyncJob(Delivery<String>),
}

/// `TestConsumer.scala:75-131`.
fn test_consumer(
  delay: Duration,
  number_of_messages: u64,
  report: Report,
  controller: ActorRef<ConsumerController<String>>,
) -> Behavior<TestConsumerCommand> {
  Behaviors::setup(move |ctx| {
    let deliver_to = ctx.message_adapter(TestConsumerCommand::JobDelivery);
    controller.tell(ConsumerController::start(deliver_to));
    consumer_active(delay, number_of_messages, report.clone(), BTreeSet::new(), Vec::new())
  })
}

fn consumer_active(
  delay: Duration,
  number_of_messages: u64,
  report: Report,
  processed: BTreeSet<(String, u64)>,
  jobs: Vec<(u64, String)>,
) -> Behavior<TestConsumerCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | TestConsumerCommand::JobDelivery(delivery) => {
      let (self_ref, job) = (ctx.self_ref(), TestConsumerCommand::SomeAsyncJob(delivery));
      if delay.is_zero() {
        self_ref.tell(job);
      } else {
        ctx.schedule_once(CONFIRM_DELAY, &self_ref, job);
      }
      Behaviors::same()
    },
    | TestConsumerCommand::SomeAsyncJob(delivery) => {
      let (mut processed, mut jobs) = (processed.clone(), jobs.clone());
      if delivery.seq_nr == 1 {
        processed.retain(|(producer_id, _)| *producer_id != delivery.producer_id);
      }
      let key = (delivery.producer_id, delivery.seq_nr);
      if processed.contains(&key) {
        report.send(Err(format!("received duplicate {key:?}"))).expect("the test listens");
        return Behaviors::stopped();
      }
      delivery.confirm_to.tell(Confirmed);
      processed.insert(key);
      jobs.push((delivery.seq_nr, delivery.message));
      if delivery.seq_nr >= number_of_messages {
        let producer_ids = processed.into_iter().map(|(producer_id, _)| producer_id).collect();
        report.send(Ok(Collected { producer_ids, jobs })).expect("the test listens");
        return Behaviors::stopped();
      }
      consumer_active(delay, number_of_messages, report.clone(), processed, jobs)
    },
  })
}

/// One case of the spec.
#[derive(Clone, Copy)]
struct Case {
  number_of_messages: u64,
  /// The lowest drop probability, and how far the probabilities of messages and of commands to the
  /// producer controller reach above it.
  drop: (f64, f64, f64),
  /// Whether the producer controller has a durable queue that fails with a probability from 0.1
  /// up to 0.2.
  durable: bool,
  resend_lost: bool,
}

/// One run of `ReliableDeliveryRandomSpec.scala:82-152`.
struct FlakyRun {
  seed: u64,
  chunk_size: u32,
  case: Case,
}

impl FlakyRun {
  fn producer_controller(
    &self,
    durable_delay: Duration,
    fail_probability: f64,
    random: &Arc<Mutex<Random>>,
    lost: &Lost,
  ) -> Behavior<ProducerController<String>> {
    let settings = ProducerControllerSettings { chunk_large_messages_bytes: self.chunk_size, ..Default::default() };
    if !self.case.durable {
      return ProducerController::with_settings(PRODUCER_ID, settings);
    }
    let (random, lost) = (Arc::clone(random), Arc::clone(lost));
    let queue = test_durable_producer_queue(durable_delay, state_holder(State::empty()), move |_| {
      let fails = random.lock().expect("random").fraction() < fail_probability;
      if fails {
        lost.lock().expect("lost").push(QUEUE_FAILED);
      }
      fails
    });
    ProducerController::with_durable_queue(PRODUCER_ID, queue, settings)
  }

  /// Returns what the consumer got, and the names of the lost commands.
  fn run(&self) -> (Collected, Vec<&'static str>) {
    let mut random = Random(self.seed);
    let Case { number_of_messages, drop: (lowest, consumer_spread, producer_spread), durable, resend_lost } = self.case;
    let consumer_drop_probability = lowest + random.fraction() * consumer_spread;
    let producer_drop_probability = lowest + random.fraction() * producer_spread;
    let fail_probability = if durable { 0.1 + random.fraction() * 0.1 } else { 0.0 };
    let (consumer_delay, producer_delay) = (random.delay(), random.delay());
    let durable_delay = if durable { random.delay() } else { Duration::ZERO };
    let (random, lost) = (Arc::new(Mutex::new(random)), Lost::default());
    let network = |drop_probability, droppable| {
      let (random, lost) = (Arc::clone(&random), Arc::clone(&lost));
      move || RandomFlakyNetwork { random: Arc::clone(&random), drop_probability, droppable, lost: Arc::clone(&lost) }
    };

    let mut kit = ActorTestKit::with_setup("ReliableDeliveryRandom", ManualTime::config());
    // The queue fails on purpose, and every failure would print a stack.
    kit.system().classic().event_stream().set_log_level(LogLevel::Off);
    let time = ManualTime::from_system(kit.system());
    let (report, reports) = channel();
    let consumer_controller = kit.spawn(Behaviors::intercept(
      network(consumer_drop_probability, &["ConsumerController(Sequenced("]),
      ConsumerController::with_settings(ConsumerControllerSettings {
        flow_control_window: 20,
        resend_interval_min: Duration::from_millis(500),
        resend_interval_max: Duration::from_secs(2),
        only_flow_control: !resend_lost,
      }),
    ));
    kit.spawn(test_consumer(consumer_delay, number_of_messages, report.clone(), consumer_controller.clone()));
    let producer_controller = kit.spawn(Behaviors::intercept(
      network(producer_drop_probability, &["ProducerController(Request {", RESEND, "ProducerController(Register("]),
      self.producer_controller(durable_delay, fail_probability, &random, &lost),
    ));
    let producer = kit.spawn(test_producer(producer_delay, report, producer_controller.clone()));
    consumer_controller.tell(ConsumerController::register_to_producer_controller(producer_controller.clone()));

    let mut passed = Duration::ZERO;
    let collected = loop {
      if let Ok(outcome) = reports.try_recv() {
        break outcome.unwrap_or_else(|violation| panic!("seed {}: {violation}", self.seed));
      }
      assert!(passed < PATIENCE, "seed {}: no end after {PATIENCE:?}, lost {:?}", self.seed, lost.lock());
      time.time_passes(STEP);
      passed += STEP;
    };

    kit.stop(&producer);
    kit.stop(&producer_controller);
    kit.stop(&consumer_controller);
    kit.shutdown_test_kit();
    let lost = lost.lock().expect("lost").clone();
    (collected, lost)
  }
}

/// Runs every seed with whole messages and with chunks of one byte, and checks that some seed lost
/// each of `expected_losses`.
fn test(case: Case, expected_losses: &[&str]) {
  for chunk_size in [0, 1] {
    let mut losses = BTreeSet::new();
    for seed in 0..SEEDS {
      let (collected, lost) = FlakyRun { seed, chunk_size, case }.run();
      let at = format!("seed {seed}, chunk size {chunk_size}");
      assert_eq!(collected.producer_ids, BTreeSet::from([PRODUCER_ID.to_owned()]), "{at}");
      let jobs = collected.jobs;
      assert!(jobs.is_sorted_by(|(left, _), (right, _)| left < right), "{at}: out of order: {jobs:?}");
      let complete = (1..).zip(&jobs).all(|(n, (_, content))| *content == job(n));
      assert_eq!(complete, case.resend_lost, "{at}: every message arrives only if lost ones are sent again: {jobs:?}");
      losses.extend(lost);
    }
    let missing: Vec<_> = expected_losses.iter().filter(|name| !losses.contains(*name)).collect();
    assert!(missing.is_empty(), "chunk size {chunk_size}: never lost {missing:?}");
    assert_eq!(losses.contains(QUEUE_FAILED), case.durable, "chunk size {chunk_size}");
    assert!(case.resend_lost || !losses.contains(RESEND), "chunk size {chunk_size}: asked for lost messages");
  }
}

// ReliableDeliveryRandomSpec.scala:156-170
// under "ReliableDelivery with random failures must"
// "work with flaky network"
#[test]
fn work_with_flaky_network() {
  test(
    Case { number_of_messages: 63, drop: (0.1, 0.2, 0.2), durable: false, resend_lost: true },
    &["ConsumerController(Sequenced(", "ProducerController(Register(", "ProducerController(Request {", RESEND],
  );
}

// ReliableDeliveryRandomSpec.scala:172-185
// under "ReliableDelivery with random failures must"
// "work with flaky DurableProducerQueue"
#[test]
fn work_with_flaky_durable_producer_queue() {
  test(Case { number_of_messages: 31, drop: (0.0, 0.0, 0.0), durable: true, resend_lost: true }, &[QUEUE_FAILED]);
}

// ReliableDeliveryRandomSpec.scala:187-202
// under "ReliableDelivery with random failures must"
// "work with flaky network and flaky DurableProducerQueue"
#[test]
fn work_with_flaky_network_and_flaky_durable_producer_queue() {
  test(
    Case { number_of_messages: 17, drop: (0.1, 0.1, 0.1), durable: true, resend_lost: true },
    &["ConsumerController(Sequenced(", QUEUE_FAILED, "ProducerController(Request {", RESEND],
  );
}

// ReliableDeliveryRandomSpec.scala:204-218
// under "ReliableDelivery with random failures must"
// "work with flaky network without resending"
//
// Nothing asks for a lost message again. A message that lost a chunk is delivered without it
// (ConsumerControllerImpl.scala:376, 499-505, 535-547).
#[test]
fn work_with_flaky_network_without_resending() {
  test(
    Case { number_of_messages: 63, drop: (0.1, 0.4, 0.3), durable: false, resend_lost: false },
    &["ConsumerController(Sequenced(", "ProducerController(Register(", "ProducerController(Request {"],
  );
}
