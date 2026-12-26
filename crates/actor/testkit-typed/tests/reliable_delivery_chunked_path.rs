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

//! A producer controller that sends chunks, a consumer controller, and a path between them that
//! passes or loses one chunk at a time.

use std::{
  mem::take,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  delivery::{
    Confirmed, ConsumerController, ConsumerControllerSettings, Delivery, MessageWithConfirmation, ProducerController,
    ProducerControllerSettings, RequestNext,
  },
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

use super::{
  reliable_delivery_path::{
    field, number, recorded_producer, settings, watch, Asked, Inbox, Record, NEVER, RETRY, TICK,
  },
  reliable_delivery_retry_test::{settle, ManualClock},
  reliable_delivery_threads::Threads,
};

const PATIENCE: Duration = Duration::from_secs(10);

/// A chunk on its way to the consumer controller.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub(super) struct Sent {
  pub(super) seq: u64,
  /// The mark of the first message of a producer controller.
  pub(super) mark: bool,
  pub(super) begins: bool,
  pub(super) ends: bool,
}

pub(super) const fn sent(seq: u64, begins: bool, ends: bool) -> Sent {
  Sent { seq, mark: seq == 1, begins, ends }
}

fn read(message: &ConsumerController<String>) -> Sent {
  let text = format!("{message:?}");
  let chunk = text.split("ChunkedMessage(").nth(1).unwrap_or_else(|| panic!("no chunk in {text}"));
  let flags: Vec<&str> = chunk.split(',').collect();
  Sent {
    seq: number(&text, "seq_nr: "),
    mark: field(&text, " first: ") == "true",
    begins: flags[1] == "true",
    ends: flags[2] == "true",
  }
}

pub(super) struct ChunkedPath {
  pub(super) kit: ActorTestKit,
  clock: Arc<ManualClock>,
  /// The worker threads that run the actors, or none when the test thread runs them.
  threads: Option<Threads>,
  chunk_size: u32,
  settings: ConsumerControllerSettings,
  producer: ActorRef<ProducerController<String>>,
  consumer: ActorRef<ConsumerController<String>>,
  requests: Inbox<RequestNext<String>>,
  deliveries: Inbox<Delivery<String>>,
  /// What the producer controller sent and the consumer controller has not received.
  wire: Inbox<ConsumerController<String>>,
  stopped: Arc<AtomicBool>,
  record: Arc<Mutex<Record>>,
}

fn spawn_producer(
  kit: &ActorTestKit,
  record: &Arc<Mutex<Record>>,
  chunk_size: u32,
) -> (ActorRef<ProducerController<String>>, Inbox<RequestNext<String>>) {
  let settings = ProducerControllerSettings { resend_first_interval: NEVER, chunk_large_messages_bytes: chunk_size };
  let controller = ProducerController::with_settings("p", settings);
  let producer = kit.spawn(recorded_producer(Arc::clone(record), Arc::default(), controller));
  let requests = Inbox::new(kit);
  producer.tell(ProducerController::start(requests.actor_ref.clone()));
  (producer, requests)
}

impl ChunkedPath {
  /// Connects a producer controller that sends chunks of `chunk_size` bytes to a started consumer
  /// controller.
  pub(super) fn new(name: &str, chunk_size: u32, settings: ConsumerControllerSettings) -> Self {
    Self::start(ManualClock::kit(name), None, chunk_size, settings)
  }

  /// The same path, whose actors run on worker threads. The test only waits for them.
  pub(super) fn on_threads(name: &str, chunk_size: u32, settings: ConsumerControllerSettings) -> Self {
    let threads = Threads::new();
    Self::start(ManualClock::kit_with_setup(name, threads.setup()), Some(threads), chunk_size, settings)
  }

  fn start(
    (kit, clock): (ActorTestKit, Arc<ManualClock>),
    threads: Option<Threads>,
    chunk_size: u32,
    settings: ConsumerControllerSettings,
  ) -> Self {
    let record = Arc::default();
    let (producer, requests) = spawn_producer(&kit, &record, chunk_size);
    let consumer = kit.spawn(ConsumerController::with_settings(settings));
    let stopped = watch(&kit, &consumer);
    let deliveries = Inbox::new(&kit);
    let wire = Inbox::new(&kit);
    let path = Self {
      kit,
      clock,
      threads,
      chunk_size,
      settings,
      producer,
      consumer,
      requests,
      deliveries,
      wire,
      stopped,
      record,
    };
    path.connect();
    path
  }

  /// Waits until the actors have nothing left to do.
  fn settle(&self) {
    match &self.threads {
      | Some(threads) => threads.wait_for_rest(self.kit.test_kit_settings().dilated(PATIENCE)),
      | None => settle(&self.kit),
    }
  }

  fn connect(&self) {
    self.consumer.tell(ConsumerController::start(self.deliveries.actor_ref.clone()));
    self.producer.tell(ProducerController::register_consumer(self.wire.actor_ref.clone()));
    self.settle();
  }

  /// Stops the producer controller, and connects a new one. What is on its way is lost.
  pub(super) fn restart_producer(&mut self) {
    self.kit.stop(&self.producer);
    self.wire = Inbox::new(&self.kit);
    (self.producer, self.requests) = spawn_producer(&self.kit, &self.record, self.chunk_size);
    self.connect();
  }

  /// Stops the consumer controller, and connects a new one. What is on its way is lost.
  pub(super) fn replace_consumer(&mut self) {
    self.kit.stop(&self.consumer);
    self.wire = Inbox::new(&self.kit);
    self.deliveries = Inbox::new(&self.kit);
    self.consumer = self.kit.spawn(ConsumerController::with_settings(self.settings));
    self.stopped = watch(&self.kit, &self.consumer);
    self.connect();
  }

  pub(super) fn command(&self, command: ConsumerController<String>) {
    self.consumer.tell(command);
    self.settle();
  }

  pub(super) fn has_stopped(&self) -> bool {
    self.settle();
    self.stopped.load(Ordering::SeqCst)
  }

  /// The next request for a message, if the producer was asked for one.
  pub(super) fn demand(&self) -> Option<RequestNext<String>> {
    self.requests.take()
  }

  /// Whether the producer was asked for a message and has not answered.
  pub(super) fn is_asked(&self) -> bool {
    !self.requests.read(|_| ()).is_empty()
  }

  pub(super) fn send(&self, message: &str) {
    self.demand().expect("the producer was asked for a message").send_next_to.tell(message.to_owned());
    self.settle();
  }

  pub(super) fn ask(&self, message: &str, reply_to: ActorRef<u64>) {
    let request = self.demand().expect("the producer was asked for a message");
    request.ask_next_to.tell(MessageWithConfirmation { message: message.to_owned(), reply_to });
    self.settle();
  }

  pub(super) fn wire(&self) -> Vec<Sent> {
    self.wire.read(read)
  }

  /// Hands the oldest `count` chunks to the consumer controller, one by one.
  pub(super) fn pass(&self, count: usize) {
    for _ in 0..count {
      self.command(self.wire.take().expect("a chunk on its way"));
    }
  }

  pub(super) fn lose(&self) {
    self.wire.take().expect("a chunk on its way");
  }

  /// The next delivery, if there is one.
  pub(super) fn delivery(&self) -> Option<Delivery<String>> {
    self.deliveries.take()
  }

  pub(super) fn receive(&self, seq_nr: u64, message: &str) -> Delivery<String> {
    let delivery = self.delivery().unwrap_or_else(|| panic!("no delivery of {seq_nr}"));
    assert_eq!((delivery.seq_nr, delivery.message.as_str()), (seq_nr, message), "delivered sequence and message");
    delivery
  }

  pub(super) fn confirm(&self, delivery: &Delivery<String>) {
    delivery.confirm_to.tell(Confirmed);
    self.settle();
  }

  /// Lets the `Retry` timer fire once.
  pub(super) fn retry(&self) {
    let mut passed = Duration::ZERO;
    let quiet = || self.record.lock().expect("record").is_quiet();
    assert!(quiet(), "take the requests before the retry");
    while passed < RETRY + TICK && quiet() {
      self.clock.elapse(&self.kit, TICK);
      self.settle();
      passed += TICK;
    }
  }

  /// The requests since the last call. Forgets the `Resend`s, whose effect is on the wire.
  pub(super) fn take_requests(&self) -> Vec<Asked> {
    let mut record = self.record.lock().expect("record");
    record.resends.clear();
    record.take_requests(&self.settings)
  }

  pub(super) fn take_acks(&self) -> Vec<u64> {
    take(&mut self.record.lock().expect("record").acks)
  }
}

impl Drop for ChunkedPath {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

/// One chunk for each letter.
pub(super) fn letters(name: &str, window: u32) -> ChunkedPath {
  ChunkedPath::new(name, 1, settings(window, false))
}
