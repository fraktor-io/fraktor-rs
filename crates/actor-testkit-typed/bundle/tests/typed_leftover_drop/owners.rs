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

//! Actors of the typed kernel that keep messages of the user in buffers of their own: the
//! controllers of reliable delivery, a restarting supervisor, and a new group router (#3899), the
//! scope of an effector, and a guardian that starts (#3906).
//!
//! The messages come to them over the public protocol of each actor.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_actor_typed_kernel::delivery::durable_producer_queue::{Command, MessageSent, State};
use fraktor_actor_typed_kernel::delivery::work_pulling_producer_controller::{
  RequestNext as WorkRequest, Settings, WorkPullingProducerController,
};
use fraktor_actor_typed_kernel::delivery::{
  ConsumerController, ConsumerControllerSettings, ProducerController, ProducerControllerSettings, RequestNext,
};
use fraktor_actor_typed_kernel::receptionist::{Receptionist, ServiceKey};
use fraktor_actor_typed_kernel::routing::Routers;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use super::set_aside::{asking_an_effector, StartingGuardian};
use super::stage::{Holder, Notes, Order, NEVER};

/// Fails on `Hold` and keeps what comes during the backoff in the stash of its supervisor.
pub(super) fn backing_off() -> Behavior<Order> {
  Behaviors::supervise(failing_on_hold()).on_failure_any(SupervisorStrategy::restart_with_backoff(NEVER, NEVER, 0.0))
}

fn failing_on_hold() -> Behavior<Order> {
  Behaviors::receive_message(|order| match order {
    | Order::Hold(_) => panic!("the actor fails (expected)"),
    | Order::End => Behaviors::stopped(),
    | _ => Behaviors::same(),
  })
}

/// Fails on `Hold` and restarts once its child has stopped. What comes until then waits in the
/// stash of its supervisor.
pub(super) fn restarting() -> Behavior<Order> {
  let with_child = Behaviors::setup(|ctx| {
    ctx.spawn_anonymous(Behaviors::ignore::<Order>());
    failing_on_hold()
  });
  Behaviors::supervise(with_child).on_failure_any(SupervisorStrategy::restart())
}

/// Sends two messages to a new group and ends before the group hears of its routees.
///
/// The end comes back from another actor. So the group has put the messages aside by then, and
/// gets its own end before the answer of the receptionist.
pub(super) fn hasty_user_of_a_group(notes: &Notes, holder: Holder) -> Behavior<Order> {
  let notes = notes.clone();
  Behaviors::setup(move |ctx| {
    let group = ctx.spawn(Routers::group(ServiceKey::<Order>::new("leftover")).into(), "group");
    notes.values(holder).into_iter().for_each(|value| group.tell(Order::Keep(value)));
    let echo = ctx.spawn_anonymous(Behaviors::receive_message(|user: ActorRef<Order>| {
      user.tell(Order::End);
      Behaviors::same()
    }));
    echo.tell(ctx.self_ref());
    Behaviors::receive_message(|_| Behaviors::stopped())
  })
}

/// Starts and watches an owner, and stops it when it is told to.
fn keeper<T: Send + 'static>(
  notes: &Notes,
  holder: Holder,
  owner: Behavior<T>,
  started: &Arc<Mutex<Option<ActorRef<T>>>>,
) -> Behavior<()> {
  let (notes, started) = (notes.clone(), Arc::clone(started));
  Behaviors::setup(move |ctx| {
    let owner = ctx.spawn(owner.clone(), "owner");
    ctx.watch(&owner);
    *started.lock().expect("one start") = Some(owner.clone());
    let notes = notes.clone();
    Behaviors::receive_with_signal(
      move |ctx, ()| {
        ctx.stop(&owner);
        Behaviors::same()
      },
      move |_, signal| {
        if matches!(signal, Signal::Terminated(_)) {
          notes.tell_end_of(holder);
        }
        Behaviors::same()
      },
    )
  })
}

/// An actor that keeps its messages.
struct Inbox<M: 'static> {
  actor_ref: ActorRef<M>,
  messages: Arc<Mutex<Vec<M>>>,
}

impl<M: Send + 'static> Inbox<M> {
  fn new(kit: &ActorTestKit) -> Self {
    let messages = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&messages);
    let actor_ref = kit.spawn(Behaviors::receive_message(move |message| {
      kept.lock().expect("inbox").push(message);
      Behaviors::same()
    }));
    Self { actor_ref, messages }
  }

  fn take(&self) -> M {
    self.messages.lock().expect("inbox").pop().expect("a message has come")
  }
}

fn producer_settings() -> ProducerControllerSettings {
  ProducerControllerSettings {
    resend_first_interval: NEVER,
    durable_queue_request_timeout: NEVER,
    ..Default::default()
  }
}

fn worker_key() -> ServiceKey<ConsumerController<Order>> {
  ServiceKey::new("leftover-worker")
}

/// A durable queue with two messages that nobody has confirmed. It never answers a store.
fn silent_queue(notes: &Notes) -> Behavior<Command<Order>> {
  let [first, second] = notes.values(Holder::Storing).map(Order::Keep);
  let state = State::empty()
    .add_message_sent(MessageSent::new(1, first, false, "", 0))
    .add_message_sent(MessageSent::new(2, second, false, "", 0));
  let state = Arc::new(Mutex::new(Some(state)));
  Behaviors::receive_message(move |command| {
    if let Command::LoadState { reply_to } = command {
      reply_to.tell(state.lock().expect("state").take().expect("one load"));
    }
    Behaviors::same()
  })
}

/// The owners that have started, each with the actor that stops it.
pub(super) struct Owners {
  kit: Arc<ActorTestKit>,
  notes: Notes,
  keepers: BTreeMap<Holder, ActorRef<()>>,
  guardian: Option<StartingGuardian>,
}

impl Owners {
  pub(super) const fn new(kit: Arc<ActorTestKit>, notes: Notes) -> Self {
    Self { kit, notes, keepers: BTreeMap::new(), guardian: None }
  }

  fn run(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  fn start<T: Send + 'static>(&mut self, holder: Holder, owner: Behavior<T>) -> ActorRef<T> {
    let started = Arc::default();
    self.keepers.insert(holder, self.kit.spawn(keeper(&self.notes, holder, owner, &started)));
    self.run();
    let owner = started.lock().expect("one start").clone();
    owner.expect("the owner has started")
  }

  /// Starts the owner of `holder`, and leaves two values there. A new group knows its routees too
  /// soon to wait in, so its owner starts, gets its values and ends in [`Self::end`].
  pub(super) fn hold(&mut self, holder: Holder) {
    match holder {
      | Holder::Unconfirmed => self.leave_unconfirmed(),
      | Holder::Undelivered => self.leave_undelivered(),
      | Holder::Assigned => drop(self.assign(holder)),
      | Holder::Unassigned => {
        let worker = self.assign(holder);
        self.kit.stop(&worker);
        self.run();
      },
      | Holder::Storing => self.leave_storing(),
      | Holder::Backoff => {
        let owner = self.start(holder, backing_off());
        owner.tell(Order::Hold(holder));
        self.notes.values(holder).into_iter().for_each(|value| owner.tell(Order::Keep(value)));
        self.run();
      },
      | Holder::Effector => {
        let owner = self.start(holder, asking_an_effector(&self.notes));
        owner.tell(Order::Hold(holder));
        self.run();
      },
      | Holder::Guardian => self.guardian = Some(StartingGuardian::new(&self.notes, holder)),
      | Holder::Mailbox | Holder::Stash | Holder::Adapters | Holder::Timers | Holder::Group => {},
    }
  }

  /// Ends the owner of `holder`. The guardian fails by itself, once its system runs.
  pub(super) fn end(&mut self, holder: Holder) {
    match holder {
      | Holder::Group => drop(self.start(holder, hasty_user_of_a_group(&self.notes, holder))),
      | Holder::Guardian => {
        if self.guardian.take().expect("the guardian has started").fails() {
          self.notes.tell_end_of(holder);
        }
      },
      | _ => self.keepers[&holder].tell(()),
    }
    self.run();
  }

  /// Sends a message that a request of `requests` allows, and then the two values of `holder`.
  fn send<R>(&self, holder: Holder, requests: &Inbox<R>, send_next_to: impl Fn(R) -> ActorRef<Order>)
  where
    R: Send + 'static,
  {
    let values = self.notes.values(holder).map(Order::Keep);
    for order in [Order::Ping].into_iter().chain(values) {
      self.run();
      send_next_to(requests.take()).tell(order);
    }
    self.run();
  }

  /// A consumer controller whose consumer confirms nothing.
  fn consumer(only_flow_control: bool) -> Behavior<ConsumerController<Order>> {
    let settings = ConsumerControllerSettings {
      resend_interval_min: NEVER,
      resend_interval_max: NEVER,
      only_flow_control,
      ..Default::default()
    };
    ConsumerController::with_settings(settings)
  }

  fn connect_consumer(&self, consumer: &ActorRef<ConsumerController<Order>>) {
    consumer.tell(ConsumerController::start(Inbox::new(&self.kit).actor_ref));
  }

  /// A line to a new consumer controller that loses every message but the first one. So the
  /// sender alone has what comes behind it.
  fn lossy_line(&self) -> ActorRef<ConsumerController<Order>> {
    let consumer = self.kit.spawn(Self::consumer(false));
    self.connect_consumer(&consumer);
    let is_used = AtomicBool::new(false);
    self.kit.spawn(Behaviors::receive_message(move |message| {
      if !is_used.swap(true, Ordering::Relaxed) {
        consumer.tell(message);
      }
      Behaviors::same()
    }))
  }

  fn leave_unconfirmed(&mut self) {
    let requests = Inbox::<RequestNext<Order>>::new(&self.kit);
    let line = self.lossy_line();
    let producer = self.start(Holder::Unconfirmed, ProducerController::with_settings("p", producer_settings()));
    producer.tell(ProducerController::register_consumer(line));
    producer.tell(ProducerController::start(requests.actor_ref.clone()));
    self.send(Holder::Unconfirmed, &requests, |request| request.send_next_to);
  }

  /// The producer controller keeps nothing for a consumer that only uses flow control.
  fn leave_undelivered(&mut self) {
    let requests = Inbox::<RequestNext<Order>>::new(&self.kit);
    let producer = self.kit.spawn(ProducerController::with_settings("p", producer_settings()));
    let consumer = self.start(Holder::Undelivered, Self::consumer(true));
    self.connect_consumer(&consumer);
    producer.tell(ProducerController::register_consumer(consumer));
    producer.tell(ProducerController::start(requests.actor_ref.clone()));
    self.send(Holder::Undelivered, &requests, |request| request.send_next_to);
  }

  fn work_settings() -> Settings {
    Settings { internal_ask_timeout: NEVER, producer_controller_settings: producer_settings(), ..Default::default() }
  }

  fn register_worker(&self, worker: &ActorRef<ConsumerController<Order>>) {
    self.kit.system().receptionist().tell(Receptionist::register(&worker_key(), worker.clone()));
    self.run();
  }

  /// Starts a work pulling controller, whose only worker gets the values and is returned.
  fn assign(&mut self, holder: Holder) -> ActorRef<ConsumerController<Order>> {
    let requests = Inbox::<WorkRequest<Order>>::new(&self.kit);
    let key = ServiceKey::new(format!("leftover-worker-{holder:?}"));
    let behavior = WorkPullingProducerController::with_settings("w", key.clone(), Self::work_settings());
    let controller = self.start(holder, behavior);
    controller.tell(WorkPullingProducerController::start(requests.actor_ref.clone()));
    let worker = self.lossy_line();
    self.kit.system().receptionist().tell(Receptionist::register(&key, worker.clone()));
    self.send(holder, &requests, |request| request.send_next_to);
    worker
  }

  /// Two workers have demand, and the durable queue stores a message for each of them.
  fn leave_storing(&mut self) {
    let requests = Inbox::<WorkRequest<Order>>::new(&self.kit);
    let queue = silent_queue(&self.notes);
    let behavior = WorkPullingProducerController::with_durable_queue("w", worker_key(), queue, Self::work_settings());
    let controller = self.start(Holder::Storing, behavior);
    controller.tell(WorkPullingProducerController::start(requests.actor_ref));
    for _ in 0..2 {
      self.register_worker(&self.kit.spawn(Behaviors::ignore()));
    }
  }
}
