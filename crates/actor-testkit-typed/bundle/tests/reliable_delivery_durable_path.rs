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

//! A producer controller with a durable queue between two sides that the test plays itself.

use std::{
  any::Any,
  iter::from_fn,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, bytes::byte_string::ByteString, executor::ShardBoundary, serialization::SerializerId,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
  delivery::{
    durable_producer_queue::{Command, State},
    ChunkedMessage, Confirmed, ConsumerController, ConsumerControllerSettings, Delivery, ProducerController,
    ProducerControllerSettings, RequestNext,
  },
};
use fraktor_testkit::manual_scheduler::ManualScheduler;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use super::{
  reliable_delivery_durable_queue::{state_holder, test_durable_producer_queue},
  reliable_delivery_path::{hear, settings, watch, Heard, Inbox, NEVER, RETRY, TICK},
  reliable_delivery_retry_test::{settle, ManualClock},
  reliable_delivery_threads::Threads,
};

type Producer = ProducerController<String>;
type Consumer = ConsumerController<String>;

enum Drive {
  Manual(Arc<ManualClock>),
  Workers { threads: Threads, clock: ManualScheduler },
}

impl Drive {
  fn kit(name: &str, workers: bool) -> (ActorTestKit, Self) {
    if !workers {
      let (kit, clock) = ManualClock::kit(name);
      return (kit, Self::Manual(clock));
    }
    let pool = ChannelBoundary::new().blocking_io_dispatcher_executor_factory().expect("a thread pool");
    let threads = Threads::new(pool);
    let kit = ActorTestKit::with_setup(name, threads.setup());
    // ManualTime::time_passes also drives the mailboxes. Only advance the scheduler here.
    let scheduler = kit.system().scheduler().to_classic();
    let clock = (scheduler.as_ref() as &dyn Any).downcast_ref::<ManualScheduler>().expect("a manual clock").clone();
    (kit, Self::Workers { threads, clock })
  }

  fn workers(&self) -> bool {
    matches!(self, Self::Workers { .. })
  }

  fn wait(&self, kit: &ActorTestKit) {
    match self {
      | Self::Manual(_) => settle(kit),
      | Self::Workers { threads, .. } => {
        threads.wait_for_rest(kit.test_kit_settings().dilated(Duration::from_secs(10)))
      },
    }
  }

  fn elapse(&self, kit: &ActorTestKit, duration: Duration) {
    match self {
      | Self::Manual(clock) => clock.elapse(kit, duration),
      | Self::Workers { clock, .. } => {
        self.wait(kit);
        clock.time_passes(duration);
      },
    }
    self.wait(kit);
  }
}

pub(super) fn chunk(text: &str, first_chunk: bool, last_chunk: bool) -> ChunkedMessage {
  let serialized = ByteString::from_string(text);
  ChunkedMessage { serialized, first_chunk, last_chunk, serializer_id: SerializerId::new(20), manifest: "".into() }
}

/// The producer and the consumer controller are inboxes of the test.
pub(super) struct DurablePath {
  pub(super) kit: ActorTestKit,
  drive: Drive,
  settings: ProducerControllerSettings,
  controller: ActorRef<Producer>,
  stopped: Arc<AtomicBool>,
  pub(super) requests: Inbox<RequestNext<String>>,
  wire: Inbox<Consumer>,
  replacement: bool,
}

impl DurablePath {
  /// Starts a controller that no side is connected to.
  pub(super) fn new(name: &str, queue: Behavior<Command<String>>, settings: ProducerControllerSettings) -> Self {
    Self::start(name, queue, settings, false)
  }

  pub(super) fn start(
    name: &str,
    queue: Behavior<Command<String>>,
    settings: ProducerControllerSettings,
    workers: bool,
  ) -> Self {
    let (kit, drive) = Drive::kit(name, workers);
    let (controller, stopped) = spawn(&kit, queue, settings);
    let (requests, wire) = (Inbox::new(&kit), Inbox::new(&kit));
    drive.wait(&kit);
    Self { kit, drive, settings, controller, stopped, requests, wire, replacement: false }
  }

  /// Starts a controller, a producer and a consumer controller.
  pub(super) fn connected(name: &str, queue: Behavior<Command<String>>, settings: ProducerControllerSettings) -> Self {
    let path = Self::new(name, queue, settings);
    path.start_producer();
    path.register_consumer();
    path
  }

  /// Stops the controller, and starts a new one that no side is connected to.
  pub(super) fn replace(&mut self, queue: Behavior<Command<String>>) {
    self.kit.stop(&self.controller);
    (self.requests, self.wire) = (Inbox::new(&self.kit), Inbox::new(&self.kit));
    self.replacement = false;
    (self.controller, self.stopped) = spawn(&self.kit, queue, self.settings);
    self.drive.wait(&self.kit);
  }

  pub(super) fn start_producer(&self) {
    self.tell(ProducerController::start(self.requests.actor_ref.clone()));
  }

  pub(super) fn register_consumer(&self) {
    self.tell(ProducerController::register_consumer(self.wire.actor_ref.clone()));
  }

  pub(super) fn replace_consumer(&mut self) {
    self.wire = Inbox::new(&self.kit);
    self.replacement = true;
    self.register_consumer();
  }

  pub(super) fn hears_previous(&self, command: &Heard) {
    self.tell(consumer_command(command, false, self.drive.workers()));
  }

  pub(super) fn tell(&self, command: Producer) {
    self.controller.tell(command);
    self.drive.wait(&self.kit);
  }

  /// Hands `command` over as a consumer controller does.
  pub(super) fn hears(&self, command: &Heard) {
    self.hears_all(&[command]);
  }

  /// Hands `commands` over before the controller handles the first one.
  pub(super) fn hears_all(&self, commands: &[&Heard]) {
    let commands: Vec<_> =
      commands.iter().map(|command| consumer_command(command, self.replacement, self.drive.workers())).collect();
    for command in commands {
      self.controller.tell(command);
    }
    self.drive.wait(&self.kit);
  }

  pub(super) fn elapse(&self, duration: Duration) {
    self.drive.elapse(&self.kit, duration);
  }

  pub(super) fn demand(&self) -> RequestNext<String> {
    self.requests.take().expect("the producer was asked for a message")
  }

  pub(super) fn send(&self, message: &str) {
    self.demand().send_next_to.tell(message.to_owned());
    self.drive.wait(&self.kit);
  }

  /// Takes what the controller sent since the last call.
  pub(super) fn sent(&self) -> Vec<Consumer> {
    from_fn(|| self.wire.take()).collect()
  }

  pub(super) fn has_stopped(&self) -> bool {
    self.stopped.load(Ordering::SeqCst)
  }
}

impl Drop for DurablePath {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

fn spawn(
  kit: &ActorTestKit,
  queue: Behavior<Command<String>>,
  settings: ProducerControllerSettings,
) -> (ActorRef<Producer>, Arc<AtomicBool>) {
  let controller = kit.spawn(ProducerController::with_durable_queue("p", queue, settings));
  let stopped = watch(kit, &controller);
  (controller, stopped)
}

/// Keeps every command of a consumer controller, whose type is private.
///
/// A retry goes no further. The producer controller would answer it with the first chunk, which the
/// consumer controller answers with the next retry, without an end (`ConsumerControllerImpl.scala:341-342`).
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<(Heard, Producer)>>>);

impl BehaviorInterceptor<Producer> for Kept {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Producer>,
    message: Producer,
    target: &ReceiveTarget<'_, Producer>,
  ) -> StdResult<PartialReceive<Producer>, ActorError> {
    if let Some(heard) = hear(&format!("{message:?}")) {
      let is_retry = matches!(heard, Heard::Request { via_timeout: true, .. });
      self.0.lock().expect("commands").push((heard, message.clone()));
      if is_retry {
        return Ok(PartialReceive::Handled(Behaviors::same()));
      }
    }
    target.apply(ctx, message)
  }
}

/// `wanted`, as a real consumer controller sends it.
///
/// Its first request after the message `first` is up to `first - 1 + window`
/// (`ConsumerControllerImpl.scala:379, 567`). A retry repeats that, or goes up to `first + window / 2`
/// without resending (`:726`). It has confirmed nothing while `first` lacks a chunk.
pub(super) fn consumer_command(wanted: &Heard, replacement: bool, workers: bool) -> Producer {
  let (first, window, only_flow_control, is_complete) = match *wanted {
    | Heard::Ack(seq_nr) => (seq_nr, 1, false, true),
    | Heard::Request { confirmed: 0, through, support_resend, .. } => (through, 1, !support_resend, false),
    | Heard::Request { confirmed, through, support_resend: false, via_timeout: true } => {
      (confirmed, (2 * (through - confirmed)).max(1), true, true)
    },
    | Heard::Request { confirmed, through, support_resend, .. } => {
      (confirmed, through - confirmed + 1, !support_resend, true)
    },
    | Heard::Register(_) | Heard::Resend(_) => panic!("{wanted:?} is not made here"),
  };
  let settings = settings(u32::try_from(window).expect("a small window"), only_flow_control);
  let commands = commands_of_a_consumer(first, is_complete, settings, replacement, workers);
  let command = commands.iter().find(|(heard, _)| heard == wanted);
  command.unwrap_or_else(|| panic!("no {wanted:?} among {commands:?}")).1.clone()
}

/// What a consumer controller sends that gets the message `first`, or only the first chunk of it, waits
/// for more and stops.
fn commands_of_a_consumer(
  first: u64,
  is_complete: bool,
  settings: ConsumerControllerSettings,
  replacement: bool,
  workers: bool,
) -> Vec<(Heard, Producer)> {
  let (mut kit, drive) = Drive::kit("ReliableDeliveryDurableCommands", workers);
  let loaded = State { current_seq_nr: first, highest_confirmed_seq_nr: first - 1, ..State::empty() };
  let silent_after_first =
    move |command: &Command<String>| matches!(command, Command::StoreMessageSent { sent, .. } if sent.seq_nr > first);
  let queue = test_durable_producer_queue(Duration::ZERO, state_holder(loaded), silent_after_first);
  let producer_settings =
    ProducerControllerSettings { chunk_large_messages_bytes: 1, resend_first_interval: NEVER, ..Default::default() };
  let kept = Kept::default();
  let log = kept.clone();
  let producer = kit.spawn(Behaviors::intercept(
    move || log.clone(),
    ProducerController::with_durable_queue("p", queue, producer_settings),
  ));
  let (requests, deliveries) = (Inbox::<RequestNext<String>>::new(&kit), Inbox::<Delivery<String>>::new(&kit));
  producer.tell(ProducerController::start(requests.actor_ref.clone()));
  if replacement {
    producer.tell(ProducerController::register_consumer(Inbox::new(&kit).actor_ref));
    drive.wait(&kit);
  }
  let consumer = kit.spawn(ConsumerController::with_settings(settings));
  consumer.tell(ConsumerController::start(deliveries.actor_ref.clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer));
  drive.wait(&kit);
  let message = if is_complete { "a" } else { "ab" };
  requests.take().expect("the producer was asked for a message").send_next_to.tell(message.to_owned());
  drive.wait(&kit);
  if let Some(delivery) = deliveries.take() {
    delivery.confirm_to.tell(Confirmed);
  }
  drive.wait(&kit);
  drive.elapse(&kit, RETRY + TICK);
  // A consumer controller that stops repeats its last confirmation.
  kit.stop(&consumer);
  drive.wait(&kit);
  kit.shutdown_test_kit();
  let commands = kept.0.lock().expect("commands").clone();
  commands
}

/// Every request and confirmation of the contract is one that a consumer controller can send.
#[test]
fn consumer_controllers_send_every_command_of_the_contract() {
  for confirmed in 0..=9 {
    for through in confirmed.max(1)..=10 {
      for (support_resend, via_timeout) in [(false, false), (false, true), (true, false), (true, true)] {
        consumer_command(&Heard::Request { confirmed, through, support_resend, via_timeout }, false, false);
      }
    }
  }
  for seq_nr in 1..=9 {
    consumer_command(&Heard::Ack(seq_nr), false, false);
  }
}
