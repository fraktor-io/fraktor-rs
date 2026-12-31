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

//! Pekko v2.0.0 DurableWorkPullingSpec: work pulling with a durable queue.

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, Done};
use fraktor_actor_typed_kernel::delivery::durable_producer_queue::{MessageSent, State, NO_QUALIFIER};

use super::{
  reliable_delivery_durable_queue::{state_holder, TEST_TIMESTAMP},
  reliable_delivery_path::{request, Heard},
  work_pulling_path::WorkPulling,
};

/// An unconfirmed message whose qualifier is not compared.
fn sent(seq_nr: u64, message: &str, ack: bool) -> MessageSent<String> {
  MessageSent::new(seq_nr, message.to_owned(), ack, NO_QUALIFIER, TEST_TIMESTAMP)
}

/// A state whose confirmations by qualifier are not compared.
fn state(current_seq_nr: u64, highest_confirmed_seq_nr: u64, unconfirmed: Vec<MessageSent<String>>) -> State<String> {
  let unconfirmed = DropOneByOne(unconfirmed);
  State { current_seq_nr, highest_confirmed_seq_nr, confirmed_seq_nr: BTreeMap::new(), unconfirmed }
}

// DurableWorkPullingSpec.scala:78-117
// under "ReliableDelivery with work-pulling and durable queue must"
// "load initial state and resend unconfirmed"
#[test]
fn load_initial_state_and_resend_unconfirmed() {
  let mut loaded = state(5, 2, vec![sent(3, "msg-3", false), sent(4, "msg-4", false)]);
  loaded.confirmed_seq_nr.insert(NO_QUALIFIER.to_owned(), (2, TEST_TIMESTAMP));
  let path = WorkPulling::new("DurableWorkPullingLoad", Some(&state_holder(loaded)));
  let producer = path.producer();
  let worker = path.worker(1);

  // The queue has unconfirmed messages to begin with.
  producer.is_not_asked();
  worker.receive_text("msg-3").answer(&request(1, 10, false));
  worker.receive_text("msg-4");
  producer.send("msg-5");

  worker.stop();
  path.await_workers_registered(0);
}

// DurableWorkPullingSpec.scala:119-160
// under "ReliableDelivery with work-pulling and durable queue must"
// "reply to MessageWithConfirmation after storage"
#[test]
fn reply_to_message_with_confirmation_after_storage() {
  let path = WorkPulling::new("DurableWorkPullingReply", Some(&state_holder(State::empty())));
  let producer = path.producer();
  let worker = path.worker(1);
  let replies = path.kit.create_test_probe::<Done>();

  producer.ask("msg-1", &replies);
  let first = worker.receive_text("msg-1");
  assert!(first.ack);
  first.answer(&request(1, 10, false));
  replies.receive_message();

  producer.ask("msg-2", &replies);
  // The reply does not wait for the confirmation of the worker.
  replies.receive_message();
  let second = worker.receive_text("msg-2");
  assert!(second.ack);
  second.answer(&Heard::Ack(2));

  for message in ["msg-3", "msg-4"] {
    producer.ask(message, &replies);
  }
  replies.receive_messages(2);
  for message in ["msg-3", "msg-4"] {
    worker.receive_text(message);
  }
  second.answer(&Heard::Ack(4));

  worker.stop();
  path.await_workers_registered(0);
}

// DurableWorkPullingSpec.scala:162-283
// under "ReliableDelivery with work-pulling and durable queue must"
// "store confirmations"
#[test]
fn store_confirmations() {
  let holder = state_holder(State::empty());
  let path = WorkPulling::new("DurableWorkPullingConfirm", Some(&holder));
  let producer = path.producer();
  let worker1 = path.worker(1);

  producer.send("msg-1");
  path.await_state(&holder, &state(2, 0, vec![sent(1, "msg-1", false)]));
  let first = worker1.receive_text("msg-1");
  first.answer(&request(1, 5, false));
  path.await_state(&holder, &state(2, 1, Vec::new()));

  let replies = path.kit.create_test_probe::<Done>();
  producer.ask("msg-2", &replies);
  producer.send("msg-3");
  producer.ask("msg-4", &replies);
  producer.send("msg-5");
  for message in ["msg-2", "msg-3", "msg-4"] {
    worker1.receive_text(message);
  }
  assert_eq!(worker1.receive_text("msg-5").seq_nr, 5);

  // No more demand, because 5 messages are sent without an `Ack`.
  producer.is_not_asked();
  let to_worker1 =
    vec![sent(2, "msg-2", true), sent(3, "msg-3", false), sent(4, "msg-4", true), sent(5, "msg-5", false)];
  path.await_state(&holder, &state(6, 1, to_worker1.clone()));

  let worker2 = path.worker(2);
  producer.send("msg-6");
  let with_sixth = [to_worker1.clone(), vec![sent(6, "msg-6", false)]].concat();
  path.await_state(&holder, &state(7, 1, with_sixth));
  let sixth = worker2.receive_text("msg-6");
  assert_eq!(sixth.seq_nr, 1, "each worker has a producer controller of its own");
  sixth.answer(&request(1, 5, false));
  path.await_state(&holder, &state(7, 6, to_worker1.clone()));

  first.answer(&Heard::Ack(3));
  path.await_state(&holder, &state(7, 6, to_worker1[2..].to_vec()));

  worker1.stop();
  worker2.stop();
  path.await_workers_registered(0);
}

// DurableWorkPullingSpec.scala:285-404
// under "ReliableDelivery with work-pulling and durable queue must"
// "hand over, and resend unconfirmed when worker is unregistered"
#[test]
fn hand_over_and_resend_unconfirmed_when_worker_is_unregistered() {
  let holder = state_holder(State::empty());
  let path = WorkPulling::new("DurableWorkPullingHandOver", Some(&holder));
  let producer = path.producer();
  let worker1 = path.worker(1);

  producer.send("msg-1");
  path.await_state(&holder, &state(2, 0, vec![sent(1, "msg-1", false)]));
  worker1.receive_text("msg-1").answer(&request(1, 5, false));
  let texts = ["msg-2", "msg-3", "msg-4", "msg-5"];
  for message in texts {
    producer.send(message);
  }
  for message in texts {
    worker1.receive_text(message);
  }

  // No more demand, because 5 messages are sent without an `Ack`.
  producer.is_not_asked();
  let to_worker1: Vec<_> = (2..).zip(texts).map(|(seq_nr, message)| sent(seq_nr, message, false)).collect();
  path.await_state(&holder, &state(6, 1, to_worker1.clone()));

  let worker2 = path.worker(2);
  producer.send("msg-6");
  // It requests only 3.
  worker2.receive_text("msg-6").answer(&request(1, 3, false));
  path.await_state(&holder, &state(7, 6, to_worker1));

  worker1.stop();
  path.await_workers_registered(1);

  // The first worker did not confirm msg-2 to msg-5, so the second one gets them.
  worker2.receive_text("msg-2");
  let eighth = worker2.receive_text("msg-3");
  assert_eq!(eighth.seq_nr, 3);
  worker2.receive_nothing();
  eighth.answer(&request(3, 10, false));
  let ninth = worker2.receive_text("msg-4");
  worker2.receive_text("msg-5");

  ninth.answer(&Heard::Ack(ninth.seq_nr));
  // The message has another sequence number than before.
  path.await_state(&holder, &state(11, 9, vec![sent(10, "msg-5", false)]));

  worker1.stop();
  worker2.stop();
  path.await_workers_registered(0);
}
