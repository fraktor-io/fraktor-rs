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

//! Pekko v2.0.0 WorkPullingSpec: a producer whose messages go to several workers.

use std::{collections::BTreeSet, time::Duration};

use fraktor_actor_kernel::kernel::Done;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  delivery::{
    work_pulling_producer_controller::{RequestNext, WorkPullingProducerController},
    Confirmed, ConsumerController, ConsumerControllerSettings, Delivery,
  },
};

use super::{
  reliable_delivery_path::{request, Heard},
  work_pulling_path::{worker_service_key, WorkPulling},
};

#[derive(Clone)]
enum JobProducer {
  Tick,
  RequestNext(ActorRef<String>),
}

/// `TestProducerWorkPulling.scala:29-73`.
fn job_producer(delay: Duration, controller: ActorRef<WorkPullingProducerController<String>>) -> Behavior<JobProducer> {
  Behaviors::setup(move |ctx| {
    let requests = ctx.message_adapter(|next: RequestNext<String>| JobProducer::RequestNext(next.send_next_to));
    controller.tell(WorkPullingProducerController::start(requests));
    Behaviors::with_timers(move |timers| {
      timers.start_timer_with_fixed_delay("tick", JobProducer::Tick, delay).expect("start the tick timer");
      idle(0)
    })
  })
}

fn idle(n: u64) -> Behavior<JobProducer> {
  Behaviors::receive_message(move |command| match command {
    | JobProducer::Tick => Behaviors::same(),
    | JobProducer::RequestNext(send_to) => active(n + 1, send_to),
  })
}

fn active(n: u64, send_to: ActorRef<String>) -> Behavior<JobProducer> {
  Behaviors::receive_message(move |command| match command {
    | JobProducer::Tick => {
      send_to.tell(format!("msg-{n}"));
      idle(n)
    },
    | JobProducer::RequestNext(_) => panic!("Unexpected RequestNext, already got one."),
  })
}

/// The producers of the messages of a consumer, and the number of its messages.
type Collected = (BTreeSet<String>, usize);

#[derive(Clone)]
enum Consumer {
  JobDelivery(Delivery<String>),
  SomeAsyncJob(Delivery<String>),
}

/// `TestConsumer.scala:75-131`: confirms each message 10 ms after it came, and ends with `end_seq_nr`.
fn consumer(
  end_seq_nr: u64,
  end: ActorRef<Collected>,
  controller: ActorRef<ConsumerController<String>>,
) -> Behavior<Consumer> {
  Behaviors::setup(move |ctx| {
    controller.tell(ConsumerController::start(ctx.message_adapter(Consumer::JobDelivery)));
    consuming(end_seq_nr, end.clone(), BTreeSet::new())
  })
}

fn consuming(end_seq_nr: u64, end: ActorRef<Collected>, processed: BTreeSet<(String, u64)>) -> Behavior<Consumer> {
  Behaviors::receive(move |ctx, command| match command {
    | Consumer::JobDelivery(delivery) => {
      let self_ref = ctx.self_ref();
      ctx.schedule_once(Duration::from_millis(10), &self_ref, Consumer::SomeAsyncJob(delivery));
      Behaviors::same()
    },
    | Consumer::SomeAsyncJob(delivery) => {
      let mut processed = processed.clone();
      assert!(processed.insert((delivery.producer_id, delivery.seq_nr)), "Received duplicate {}", delivery.seq_nr);
      delivery.confirm_to.tell(Confirmed);
      if delivery.seq_nr < end_seq_nr {
        return consuming(end_seq_nr, end.clone(), processed);
      }
      let count = processed.len();
      end.tell((processed.into_iter().map(|(producer_id, _)| producer_id).collect(), count));
      Behaviors::stopped()
    },
  })
}

// WorkPullingSpec.scala:60-91
// under "ReliableDelivery with work-pulling must"
// "illustrate work-pulling usage"
#[test]
fn illustrate_work_pulling_usage() {
  let path = WorkPulling::new("WorkPullingUsage", None);
  let producer = path.kit.spawn(job_producer(Duration::from_millis(20), path.controller.clone()));
  let settings = ConsumerControllerSettings { flow_control_window: 20, ..Default::default() };
  let mut workers = Vec::new();
  let mut ends = Vec::new();
  for _ in 0..2 {
    let end = path.kit.create_test_probe::<Collected>();
    let worker = path.kit.spawn(ConsumerController::with_service_key(worker_service_key(), settings));
    path.kit.spawn(consumer(42, end.actor_ref().clone(), worker.clone()));
    workers.push(worker);
    ends.push(end);
  }

  let collected = ends.iter().map(|end| end.receive_message_within(Duration::from_secs(10)));
  let producers = collected.map(|(producers, count)| {
    assert_eq!((producers.len(), count), (1, 42), "a worker gets every message of its producer controller once");
    producers
  });
  assert_eq!(producers.collect::<BTreeSet<_>>().len(), 2, "each worker has a producer controller of its own");

  for worker in &workers {
    path.kit.stop(worker);
  }
  path.await_workers_registered(0);
  path.kit.stop(&producer);
}

// WorkPullingSpec.scala:93-145
// under "ReliableDelivery with work-pulling must"
// "resend unconfirmed to other if worker dies"
#[test]
fn resend_unconfirmed_to_other_if_worker_dies() {
  let path = WorkPulling::new("WorkPullingResend", None);
  let producer = path.producer();
  let worker1 = path.worker(1);

  producer.send("msg-1");
  worker1.receive_text("msg-1").answer(&request(1, 10, false));
  for message in ["msg-2", "msg-3"] {
    producer.send(message);
    worker1.receive_text(message);
  }

  let worker2 = path.worker(2);
  worker1.stop();
  path.await_workers_registered(1);

  // msg-2 and msg-3 were not confirmed.
  let message = worker2.receive_text("msg-2");
  assert_eq!(message.seq_nr, 1);
  message.answer(&request(1, 10, false));
  worker2.receive_text("msg-3");

  producer.send("msg-4");
  worker2.receive_text("msg-4");

  worker2.stop();
  path.await_workers_registered(0);
}

// WorkPullingSpec.scala:147-187
// under "ReliableDelivery with work-pulling must"
// "reply to MessageWithConfirmation"
#[test]
fn reply_to_message_with_confirmation() {
  let path = WorkPulling::new("WorkPullingReply", None);
  let producer = path.producer();
  let worker = path.worker(1);
  let replies = path.kit.create_test_probe::<Done>();

  producer.ask("msg-1", &replies);
  let first = worker.receive_text("msg-1");
  assert!(first.ack);
  first.answer(&request(1, 10, false));
  replies.receive_message();

  producer.ask("msg-2", &replies);
  let second = worker.receive_text("msg-2");
  assert!(second.ack);
  // No reply until the confirmation.
  replies.expect_no_message();
  second.answer(&Heard::Ack(2));
  replies.receive_message();

  for message in ["msg-3", "msg-4"] {
    producer.ask(message, &replies);
  }
  for message in ["msg-3", "msg-4"] {
    worker.receive_text(message);
  }
  second.answer(&Heard::Ack(4));
  replies.receive_messages(2);

  worker.stop();
  path.await_workers_registered(0);
}

// WorkPullingSpec.scala:189-242
// under "ReliableDelivery with work-pulling must"
// "reply to MessageWithConfirmation also when worker dies"
#[test]
fn reply_to_message_with_confirmation_also_when_worker_dies() {
  let path = WorkPulling::new("WorkPullingReplyOther", None);
  let producer = path.producer();
  let worker1 = path.worker(1);
  let replies = path.kit.create_test_probe::<Done>();

  producer.ask("msg-1", &replies);
  let first = worker1.receive_text("msg-1");
  first.answer(&request(1, 10, false));
  replies.receive_message();
  producer.ask("msg-2", &replies);
  worker1.receive_text("msg-2");
  first.answer(&Heard::Ack(2));
  replies.receive_message();
  for message in ["msg-3", "msg-4"] {
    producer.ask(message, &replies);
  }
  for message in ["msg-3", "msg-4"] {
    worker1.receive_text(message);
  }

  let worker2 = path.worker(2);
  worker1.stop();
  path.await_workers_registered(1);
  replies.expect_no_message();

  // msg-3 and msg-4 were not confirmed.
  let third = worker2.receive_text("msg-3");
  assert_eq!(third.seq_nr, 1);
  third.answer(&request(1, 10, false));
  replies.receive_message();
  worker2.receive_text("msg-4");
  third.answer(&Heard::Ack(2));
  replies.receive_message();

  worker2.stop();
  path.await_workers_registered(0);
}

// WorkPullingSpec.scala:244-283
// under "ReliableDelivery with work-pulling must"
// "allow restart of producer"
#[test]
fn allow_restart_of_producer() {
  let path = WorkPulling::new("WorkPullingRestart", None);
  let producer = path.producer();
  let worker = path.worker(1);

  producer.send("msg-1");
  worker.receive_text("msg-1").answer(&request(1, 10, false));
  producer.send("msg-2");
  worker.receive_text("msg-2");
  producer.is_asked();

  // The new producer gets the open request.
  let restarted = path.producer();
  for message in ["msg-3", "msg-4"] {
    restarted.send(message);
    worker.receive_text(message);
  }
}
