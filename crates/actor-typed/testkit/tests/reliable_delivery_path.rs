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

//! A real producer controller and consumer controller with a path between them that can lose
//! messages, and a record of the commands that reach the producer controller.

use std::{
  collections::VecDeque,
  fmt::Debug,
  iter::from_fn,
  mem::take,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  delivery::{
    Confirmed, ConsumerController, ConsumerControllerSettings, Delivery, MessageWithConfirmation, ProducerController,
    RequestNext,
  },
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

use super::reliable_delivery_retry_test::{settle, DebugFilter, ManualClock};

/// The interval of the `Retry` timer. It does not grow, so that a walk knows when it fires.
pub(super) const RETRY: Duration = Duration::from_millis(100);
pub(super) const TICK: Duration = Duration::from_millis(10);
/// Far beyond any interval, so that the producer controller sends nothing by itself.
pub(super) const NEVER: Duration = Duration::from_secs(3600);

/// A `Request` that reached the producer controller.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Asked {
  pub(super) confirmed: u64,
  pub(super) through: u64,
  pub(super) via_timeout: bool,
}

/// What reached the producer controller since it was last taken.
#[derive(Default)]
pub(super) struct Record {
  requests: Vec<Asked>,
  /// `support_resend` of every request.
  supports: Vec<bool>,
  pub(super) acks: Vec<u64>,
  /// First sequence of every `Resend`.
  pub(super) resends: Vec<u64>,
}

/// An actor that keeps its messages. Once the actors are at rest, an empty inbox means that
/// nothing was sent, without waiting.
impl Record {
  pub(super) fn is_quiet(&self) -> bool {
    self.requests.is_empty() && self.resends.is_empty()
  }

  /// The requests since the last call, whose `support_resend` follows from `settings`.
  pub(super) fn take_requests(&mut self, settings: &ConsumerControllerSettings) -> Vec<Asked> {
    let expected = !settings.only_flow_control;
    assert!(self.supports.drain(..).all(|support| support == expected), "support_resend must be {expected}");
    take(&mut self.requests)
  }
}

pub(super) struct Inbox<M: Send + 'static> {
  pub(super) actor_ref: ActorRef<M>,
  messages: Arc<Mutex<VecDeque<M>>>,
}

impl<M: Send + 'static> Inbox<M> {
  pub(super) fn new(kit: &ActorTestKit) -> Self {
    let messages = Arc::new(Mutex::new(VecDeque::new()));
    let kept = Arc::clone(&messages);
    let actor_ref = kit.spawn(Behaviors::receive_message(move |message| {
      kept.lock().expect("inbox").push_back(message);
      Behaviors::same()
    }));
    Self { actor_ref, messages }
  }

  pub(super) fn take(&self) -> Option<M> {
    self.messages.lock().expect("inbox").pop_front()
  }

  /// What `read` finds in each message that is still kept.
  pub(super) fn read<R>(&self, read: impl Fn(&M) -> R) -> Vec<R> {
    self.messages.lock().expect("inbox").iter().map(read).collect()
  }
}

pub(super) const fn asked(confirmed: u64, through: u64, via_timeout: bool) -> Asked {
  Asked { confirmed, through, via_timeout }
}

/// A path whose started consumer controller does not ask for lost messages again.
pub(super) fn flow_control_path(name: &str, window: u32) -> DeliveryPath {
  let path = DeliveryPath::new(name, settings(window, true));
  path.start();
  path
}

pub(super) struct DeliveryPath {
  pub(super) kit: ActorTestKit,
  clock: Arc<ManualClock>,
  /// Settings of the current consumer controller, and of the next replacement.
  pub(super) settings: ConsumerControllerSettings,
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: Inbox<RequestNext<u64>>,
  deliveries: Inbox<Delivery<u64>>,
  /// Whether the current consumer controller has stopped.
  stopped: Arc<AtomicBool>,
  record: Arc<Mutex<Record>>,
  lose_message: Arc<AtomicBool>,
  lose_ack: Arc<AtomicBool>,
}

pub(super) fn settings(window: u32, only_flow_control: bool) -> ConsumerControllerSettings {
  ConsumerControllerSettings {
    flow_control_window: window,
    resend_interval_min: RETRY,
    resend_interval_max: RETRY,
    only_flow_control,
  }
}

/// Reads the value of `name` in the debug text of a command.
pub(super) fn field<'a>(text: &'a str, name: &str) -> &'a str {
  let start = text.find(name).unwrap_or_else(|| panic!("no `{name}` in {text}")) + name.len();
  text[start..].split([',', ' ', ')', '}']).next().expect("a value")
}

pub(super) fn number(text: &str, name: &str) -> u64 {
  field(text, name).parse().expect("a number")
}

/// `controller`, with a record of the commands that reach it.
pub(super) fn recorded_producer<T: Clone + Debug + Send + Sync + 'static>(
  record: Arc<Mutex<Record>>,
  lose_ack: Arc<AtomicBool>,
  controller: Behavior<ProducerController<T>>,
) -> Behavior<ProducerController<T>> {
  Behaviors::intercept(
    move || {
      let (record, lose_ack) = (Arc::clone(&record), Arc::clone(&lose_ack));
      DebugFilter(move |message: &str| {
        let mut record = record.lock().expect("record");
        if message.contains("Request {") {
          record.supports.push(field(message, "support_resend: ") == "true");
          record.requests.push(Asked {
            confirmed: number(message, "confirmed: "),
            through: number(message, "through: "),
            via_timeout: field(message, "via_timeout: ") == "true",
          });
        } else if message.contains("Ack {") {
          record.acks.push(number(message, "seq_nr: "));
          return !lose_ack.swap(false, Ordering::SeqCst);
        } else if message.contains("Resend {") {
          record.resends.push(number(message, "from_seq_nr: "));
        }
        true
      })
    },
    controller,
  )
}

/// Returns a flag that is set when `consumer` stops.
pub(super) fn watch<T: Clone + Send + Sync + 'static>(
  kit: &ActorTestKit,
  consumer: &ActorRef<ConsumerController<T>>,
) -> Arc<AtomicBool> {
  let stopped = Arc::new(AtomicBool::new(false));
  let (flag, consumer) = (Arc::clone(&stopped), consumer.clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    ctx.watch(&consumer);
    let flag = Arc::clone(&flag);
    Behaviors::receive_signal(move |_, signal| {
      if matches!(signal, Signal::Terminated(_)) {
        flag.store(true, Ordering::SeqCst);
      }
      Behaviors::same()
    })
  }));
  stopped
}

impl DeliveryPath {
  /// Connects the two controllers. The consumer has not sent `Start` yet.
  pub(super) fn new(name: &str, settings: ConsumerControllerSettings) -> Self {
    let (kit, clock) = ManualClock::kit(name);
    let requests = Inbox::new(&kit);
    let deliveries = Inbox::new(&kit);
    let record = Arc::new(Mutex::new(Record::default()));
    let lose_ack = Arc::new(AtomicBool::new(false));
    let lose_message = Arc::new(AtomicBool::new(false));
    let producer = kit.spawn(recorded_producer(
      Arc::clone(&record),
      Arc::clone(&lose_ack),
      ProducerController::with_resend_first_interval("p", NEVER),
    ));
    producer.tell(ProducerController::start(requests.actor_ref.clone()));
    let consumer = kit.spawn(ConsumerController::with_settings(settings));
    let stopped = watch(&kit, &consumer);
    let path =
      Self { kit, clock, settings, producer, consumer, requests, deliveries, stopped, record, lose_message, lose_ack };
    path.register();
    path
  }

  fn register(&self) {
    let (consumer, lose) = (self.consumer.clone(), Arc::clone(&self.lose_message));
    let proxy = self.kit.spawn(Behaviors::receive_message(move |message: ConsumerController<u64>| {
      if !lose.swap(false, Ordering::SeqCst) {
        consumer.tell(message);
      }
      Behaviors::same()
    }));
    self.producer.tell(ProducerController::register_consumer(proxy));
    settle(&self.kit);
  }

  pub(super) fn start(&self) {
    self.command(ConsumerController::start(self.deliveries.actor_ref.clone()));
  }

  pub(super) fn command(&self, command: ConsumerController<u64>) {
    self.consumer.tell(command);
    settle(&self.kit);
  }

  /// Stops the consumer controller and connects a new one with the same settings.
  pub(super) fn replace(&mut self) {
    self.kit.stop(&self.consumer);
    self.consumer = self.kit.spawn(ConsumerController::with_settings(self.settings));
    self.stopped = watch(&self.kit, &self.consumer);
    self.deliveries = Inbox::new(&self.kit);
    self.start();
    self.register();
  }

  /// The next request for a message, if the producer was asked for one.
  pub(super) fn demand(&self) -> Option<RequestNext<u64>> {
    settle(&self.kit);
    self.requests.take()
  }

  /// Sends the message `seq_nr`, which the path loses when `lost` is true.
  pub(super) fn send(&self, seq_nr: u64, lost: bool) {
    let request = self.demand().unwrap_or_else(|| panic!("no demand for {seq_nr}"));
    self.answer(&request, seq_nr, lost, |request| request.send_next_to.tell(seq_nr));
  }

  /// Sends the message `seq_nr` for a reply after its confirmation.
  pub(super) fn ask(&self, seq_nr: u64, lost: bool, reply_to: ActorRef<u64>) {
    let request = self.demand().unwrap_or_else(|| panic!("no demand for {seq_nr}"));
    self.answer(&request, seq_nr, lost, |request| {
      request.ask_next_to.tell(MessageWithConfirmation { message: seq_nr, reply_to });
    });
  }

  pub(super) fn answer(
    &self,
    request: &RequestNext<u64>,
    seq_nr: u64,
    lost: bool,
    send: impl FnOnce(&RequestNext<u64>),
  ) {
    assert_eq!(request.current_seq_nr, seq_nr, "sequence requested next");
    self.lose_message.store(lost, Ordering::SeqCst);
    send(request);
    settle(&self.kit);
    assert!(!self.lose_message.load(Ordering::SeqCst), "message {seq_nr} did not reach the path");
  }

  pub(super) fn lose_next_ack(&self) {
    self.lose_ack.store(true, Ordering::SeqCst);
  }

  /// The next delivery, if there is one.
  pub(super) fn delivery(&self) -> Option<Delivery<u64>> {
    settle(&self.kit);
    self.deliveries.take()
  }

  pub(super) fn receive(&self, seq_nr: u64) -> Delivery<u64> {
    let delivery = self.delivery().unwrap_or_else(|| panic!("no delivery of {seq_nr}"));
    assert_eq!((delivery.seq_nr, delivery.message), (seq_nr, seq_nr), "delivered sequence and message");
    delivery
  }

  pub(super) fn confirm(&self, delivery: &Delivery<u64>) {
    delivery.confirm_to.tell(Confirmed);
    settle(&self.kit);
  }

  /// Lets one interval of the `Retry` timer pass, up to the first request that it causes.
  pub(super) fn retry(&self) {
    self.record.lock().expect("record").requests.clear();
    let mut passed = Duration::ZERO;
    while passed < RETRY + TICK && self.record.lock().expect("record").requests.is_empty() {
      self.clock.elapse(&self.kit, TICK);
      settle(&self.kit);
      passed += TICK;
    }
  }

  /// Whether the current consumer controller has stopped.
  pub(super) fn has_stopped(&self) -> bool {
    settle(&self.kit);
    self.stopped.load(Ordering::SeqCst)
  }

  pub(super) fn take_requests(&self) -> Vec<Asked> {
    self.record.lock().expect("record").take_requests(&self.settings)
  }

  pub(super) fn take_acks(&self) -> Vec<u64> {
    take(&mut self.record.lock().expect("record").acks)
  }
}

impl Drop for DeliveryPath {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

/// A command that reached a producer controller from outside, in the order of arrival.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Heard {
  /// The debug text of a `RegisterConsumer`.
  Register(String),
  Request {
    confirmed: u64,
    through: u64,
    support_resend: bool,
    via_timeout: bool,
  },
  Ack(u64),
  Resend(u64),
}

/// A request of a consumer controller that asks for lost messages again.
pub(super) const fn request(confirmed: u64, through: u64, via_timeout: bool) -> Heard {
  Heard::Request { confirmed, through, support_resend: true, via_timeout }
}

pub(super) fn registration(consumer: &ConsumerEnd) -> Heard {
  Heard::Register(format!("{:?}", ProducerController::register_consumer(consumer.controller.clone())))
}

fn hear(text: &str) -> Option<Heard> {
  if text.contains("Request {") {
    Some(Heard::Request {
      confirmed: number(text, "confirmed: "),
      through: number(text, "through: "),
      support_resend: field(text, "support_resend: ") == "true",
      via_timeout: field(text, "via_timeout: ") == "true",
    })
  } else if text.contains("Ack {") {
    Some(Heard::Ack(number(text, "seq_nr: ")))
  } else if text.contains("Resend {") {
    Some(Heard::Resend(number(text, "from_seq_nr: ")))
  } else {
    text.contains("(Register(").then(|| Heard::Register(text.to_owned()))
  }
}

/// A message that a producer controller sent. It stays on the wire until a test passes it on, so
/// a test can lose it, repeat it, or change the order.
#[derive(Clone, Debug)]
pub(super) struct Wired(ConsumerController<u64>);

impl Wired {
  /// The sequence, the mark of the first message, and whether an `Ack` is wanted.
  pub(super) fn read(&self) -> (u64, bool, bool) {
    let text = format!("{:?}", self.0);
    (number(&text, "seq_nr: "), field(&text, " first: ") == "true", field(&text, " ack: ") == "true")
  }
}

pub(super) fn read_all(messages: &[Wired]) -> Vec<(u64, bool, bool)> {
  messages.iter().map(Wired::read).collect()
}

/// A system whose controllers are connected only by what a test passes on.
pub(super) struct Ends {
  pub(super) kit: ActorTestKit,
  clock: Arc<ManualClock>,
}

impl Ends {
  pub(super) fn new(name: &str) -> Self {
    let (kit, clock) = ManualClock::kit(name);
    Self { kit, clock }
  }

  pub(super) fn elapse(&self, duration: Duration) {
    self.clock.elapse(&self.kit, duration);
    settle(&self.kit);
  }

  /// A started producer controller that is connected to a wire.
  pub(super) fn producer(&self, resend_first_interval: Duration) -> ProducerEnd<'_> {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let connecting = Arc::new(AtomicBool::new(false));
    let lose_ack = Arc::new(AtomicBool::new(false));
    let (log, passes, loses) = (Arc::clone(&heard), Arc::clone(&connecting), Arc::clone(&lose_ack));
    let controller = self.kit.spawn(Behaviors::intercept(
      move || {
        let (log, passes, loses) = (Arc::clone(&log), Arc::clone(&passes), Arc::clone(&loses));
        DebugFilter(move |text: &str| match hear(text) {
          // Only the wire is registered. The registration of a consumer controller is lost.
          | Some(Heard::Register(_)) if passes.swap(false, Ordering::SeqCst) => true,
          | Some(command) => {
            let lost = match command {
              | Heard::Register(_) => true,
              | Heard::Ack(_) => loses.swap(false, Ordering::SeqCst),
              | Heard::Request { .. } | Heard::Resend(_) => false,
            };
            log.lock().expect("commands").push(command);
            !lost
          },
          | None => true,
        })
      },
      ProducerController::with_resend_first_interval("p", resend_first_interval),
    ));
    let requests = Inbox::new(&self.kit);
    controller.tell(ProducerController::start(requests.actor_ref.clone()));
    let wire = Inbox::new(&self.kit);
    let mut end = ProducerEnd { ends: self, controller, connecting, lose_ack, requests, wire, heard };
    end.reconnect();
    end
  }

  /// A producer controller whose first `confirmed` messages another consumer has confirmed. The
  /// next message is the first one for the consumer that comes next.
  pub(super) fn producer_after(&self, confirmed: u64) -> ProducerEnd<'_> {
    let mut producer = self.producer(NEVER);
    let previous = self.consumer(settings(20, false));
    previous.start();
    for seq_nr in 1..=confirmed {
      producer.send(seq_nr);
      previous.pass(&producer.sent());
      previous.confirm(&previous.receive(seq_nr));
    }
    self.kit.stop(&previous.controller);
    settle(&self.kit);
    assert_eq!(producer.heard().last(), Some(&Heard::Ack(confirmed)), "everything is confirmed");
    producer.reconnect();
    producer
  }

  /// A consumer controller that has not received `Start`.
  pub(super) fn consumer(&self, settings: ConsumerControllerSettings) -> ConsumerEnd<'_> {
    let controller = self.kit.spawn(ConsumerController::with_settings(settings));
    let stopped = watch(&self.kit, &controller);
    settle(&self.kit);
    ConsumerEnd { ends: self, controller, deliveries: Inbox::new(&self.kit), stopped }
  }
}

impl Drop for Ends {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

pub(super) struct ProducerEnd<'a> {
  ends: &'a Ends,
  pub(super) controller: ActorRef<ProducerController<u64>>,
  connecting: Arc<AtomicBool>,
  lose_ack: Arc<AtomicBool>,
  requests: Inbox<RequestNext<u64>>,
  wire: Inbox<ConsumerController<u64>>,
  heard: Arc<Mutex<Vec<Heard>>>,
}

impl ProducerEnd<'_> {
  /// Registers a new wire, as a new consumer controller does.
  pub(super) fn reconnect(&mut self) {
    self.wire = Inbox::new(&self.ends.kit);
    self.connecting.store(true, Ordering::SeqCst);
    self.controller.tell(ProducerController::register_consumer(self.wire.actor_ref.clone()));
    settle(&self.ends.kit);
  }

  /// Starts a new producer, and forgets the requests of the previous one.
  pub(super) fn restart(&mut self) {
    self.requests = Inbox::new(&self.ends.kit);
    self.controller.tell(ProducerController::start(self.requests.actor_ref.clone()));
    settle(&self.ends.kit);
  }

  pub(super) fn demand(&self) -> RequestNext<u64> {
    self.requests.take().expect("the producer was asked for a message")
  }

  pub(super) fn send(&self, seq_nr: u64) {
    let request = self.demand();
    assert_eq!(request.current_seq_nr, seq_nr, "sequence requested next");
    request.send_next_to.tell(seq_nr);
    settle(&self.ends.kit);
  }

  pub(super) fn ask(&self, seq_nr: u64, reply_to: &ActorRef<u64>) {
    let request = self.demand();
    assert_eq!(request.current_seq_nr, seq_nr, "sequence requested next");
    request.ask_next_to.tell(MessageWithConfirmation { message: seq_nr, reply_to: reply_to.clone() });
    settle(&self.ends.kit);
  }

  pub(super) fn lose_next_ack(&self) {
    self.lose_ack.store(true, Ordering::SeqCst);
  }

  /// Takes what the controller sent since the last call off the wire.
  pub(super) fn sent(&self) -> Vec<Wired> {
    from_fn(|| self.wire.take()).map(Wired).collect()
  }

  /// The commands of consumer controllers since the last call.
  pub(super) fn heard(&self) -> Vec<Heard> {
    take(&mut self.heard.lock().expect("commands"))
  }
}

pub(super) struct ConsumerEnd<'a> {
  ends: &'a Ends,
  pub(super) controller: ActorRef<ConsumerController<u64>>,
  deliveries: Inbox<Delivery<u64>>,
  stopped: Arc<AtomicBool>,
}

impl ConsumerEnd<'_> {
  pub(super) fn command(&self, command: ConsumerController<u64>) {
    self.controller.tell(command);
    settle(&self.ends.kit);
  }

  pub(super) fn start(&self) {
    self.command(ConsumerController::start(self.deliveries.actor_ref.clone()));
  }

  pub(super) fn pass(&self, messages: &[Wired]) {
    for Wired(message) in messages {
      self.command(message.clone());
    }
  }

  pub(super) fn is_idle(&self) -> bool {
    self.deliveries.read(|_| ()).is_empty()
  }

  pub(super) fn receive(&self, seq_nr: u64) -> Delivery<u64> {
    let delivery = self.deliveries.take().unwrap_or_else(|| panic!("no delivery of {seq_nr}"));
    assert_eq!((delivery.seq_nr, delivery.message), (seq_nr, seq_nr), "delivered sequence and message");
    delivery
  }

  pub(super) fn confirm(&self, delivery: &Delivery<u64>) {
    delivery.confirm_to.tell(Confirmed);
    settle(&self.ends.kit);
  }

  /// Stops the consumer, but not its controller.
  pub(super) fn stop_destination(&self) {
    self.ends.kit.stop(&self.deliveries.actor_ref);
    settle(&self.ends.kit);
  }

  pub(super) fn has_stopped(&self) -> bool {
    self.stopped.load(Ordering::SeqCst)
  }
}
