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

//! Pekko v2.0.0 DurableProducerControllerSpec: a producer controller with a durable queue.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::delivery::{
  durable_producer_queue::{MessageSent, State, NO_QUALIFIER},
  MessageOrChunk, MessageWithConfirmation, ProducerControllerSettings,
};

use super::{
  reliable_delivery_chunked_path::{read, Sent},
  reliable_delivery_durable_path::{chunk, DurablePath},
  reliable_delivery_durable_queue::{state_holder, test_durable_producer_queue, StateHolder, TEST_TIMESTAMP},
  reliable_delivery_path::{field, number, request, Heard, Inbox},
};

/// A connected controller whose queue starts with the state in `holder`.
fn connected(name: &str, holder: &StateHolder<String>, chunk_large_messages_bytes: u32) -> DurablePath {
  let queue = test_durable_producer_queue(Duration::ZERO, Arc::clone(holder), |_| false);
  let settings = ProducerControllerSettings { chunk_large_messages_bytes, ..Default::default() };
  DurablePath::connected(name, queue, settings)
}

fn state(current_seq_nr: u64, highest_confirmed_seq_nr: u64, unconfirmed: Vec<MessageSent<String>>) -> State<String> {
  let confirmed = (highest_confirmed_seq_nr, TEST_TIMESTAMP);
  let confirmed_seq_nr = if highest_confirmed_seq_nr == 0 {
    BTreeMap::new()
  } else {
    BTreeMap::from([(NO_QUALIFIER.to_owned(), confirmed)])
  };
  State { current_seq_nr, highest_confirmed_seq_nr, confirmed_seq_nr, unconfirmed: DropOneByOne(unconfirmed) }
}

fn stored(seq_nr: u64, ack: bool) -> MessageSent<String> {
  MessageSent::new(seq_nr, format!("msg-{seq_nr}"), ack, NO_QUALIFIER, TEST_TIMESTAMP)
}

/// Sequence, content, mark of the first message, and whether an `Ack` is wanted.
fn whole_messages(path: &DurablePath) -> Vec<(u64, String, bool, bool)> {
  let read = |message| {
    let text = format!("{message:?}");
    let content = field(&text, "Message(\"").trim_end_matches('"').to_owned();
    (number(&text, "seq_nr: "), content, field(&text, " first: ") == "true", field(&text, " ack: ") == "true")
  };
  path.sent().into_iter().map(read).collect()
}

fn message(seq_nr: u64, first: bool, ack: bool) -> (u64, String, bool, bool) {
  (seq_nr, format!("msg-{seq_nr}"), first, ack)
}

fn chunks(path: &DurablePath) -> Vec<Sent> {
  path.sent().iter().map(read).collect()
}

// DurableProducerControllerSpec.scala:57-90
// under "ProducerController with durable queue must"
// "load initial state and resend unconfirmed"
#[test]
fn load_initial_state_and_resend_unconfirmed() {
  let holder = state_holder(state(5, 2, vec![stored(3, false), stored(4, false)]));
  let path = connected("ReliableDeliveryDurableLoad", &holder, 0);
  assert!(path.requests.take().is_none(), "no request to the producer, because messages are unconfirmed");
  assert_eq!(whole_messages(&path), vec![message(3, true, false)]);

  path.hears(&request(3, 13, false));
  assert_eq!(whole_messages(&path), vec![message(4, false, false)]);
  path.send("msg-5");
  assert_eq!(whole_messages(&path), vec![message(5, false, false)]);
}

// DurableProducerControllerSpec.scala:92-145
// under "ProducerController with durable queue must"
// "store confirmations"
#[test]
fn store_confirmations() {
  let holder = state_holder(State::empty());
  let path = connected("ReliableDeliveryDurableConfirm", &holder, 0);
  let holds = |expected: State<String>| assert_eq!(*holder.lock().expect("state"), expected);
  path.send("msg-1");
  assert_eq!(whole_messages(&path), vec![message(1, true, false)]);
  holds(state(2, 0, vec![stored(1, false)]));
  path.hears(&request(1, 10, false));
  holds(state(2, 1, Vec::new()));

  let replies = Inbox::<u64>::new(&path.kit);
  for seq_nr in 2..=4 {
    path
      .demand()
      .ask_next_to
      .tell(MessageWithConfirmation { message: format!("msg-{seq_nr}"), reply_to: replies.actor_ref.clone() });
    path.elapse(Duration::ZERO);
    assert_eq!(whole_messages(&path), vec![message(seq_nr, false, true)]);
  }
  path.hears(&Heard::Ack(3));
  holds(state(5, 3, vec![stored(4, true)]));
}

// DurableProducerControllerSpec.scala:147-174
// under "ProducerController with durable queue must"
// "reply to MessageWithConfirmation after storage"
#[test]
fn reply_to_message_with_confirmation_after_storage() {
  let path = connected("ReliableDeliveryDurableReply", &state_holder(State::empty()), 0);
  let replies = Inbox::<u64>::new(&path.kit);
  let ask = |seq_nr: u64| {
    path
      .demand()
      .ask_next_to
      .tell(MessageWithConfirmation { message: format!("msg-{seq_nr}"), reply_to: replies.actor_ref.clone() });
    path.elapse(Duration::ZERO);
    assert_eq!(replies.take(), Some(seq_nr), "the reply comes before any confirmation");
  };
  ask(1);
  assert_eq!(whole_messages(&path), vec![message(1, true, true)]);
  path.hears(&request(1, 10, false));
  assert!(replies.take().is_none(), "the confirmation sends no second reply");
  ask(2);
}

// DurableProducerControllerSpec.scala:176-227
// under "ProducerController with durable queue must"
// "store chunked messages"
#[test]
fn store_chunked_messages() {
  let holder = state_holder(State::empty());
  let path = connected("ReliableDeliveryDurableChunks", &holder, 1);
  let holds = |current_seq_nr: u64, unconfirmed: usize| {
    let state = holder.lock().expect("state");
    assert_eq!((state.current_seq_nr, state.unconfirmed.len()), (current_seq_nr, unconfirmed));
    assert!(matches!(state.unconfirmed[0].message, MessageOrChunk::Chunk(_)), "chunks are stored");
  };
  path.send("abc");
  assert_eq!(chunks(&path), vec![Sent { seq: 1, mark: true, begins: true, ends: false }]);
  holds(2, 1);

  path.hears(&request(0, 10, false));
  assert_eq!(
    chunks(&path),
    vec![
      Sent { seq: 2, mark: false, begins: false, ends: false },
      Sent { seq: 3, mark: false, begins: false, ends: true },
    ]
  );
  holds(4, 3);
}

// DurableProducerControllerSpec.scala:229-292
// under "ProducerController with durable queue must"
// "load initial state but don't resend partially stored chunked messages"
#[test]
fn load_initial_state_but_dont_resend_partially_stored_chunked_messages() {
  let part = |seq_nr, text, first, last| {
    MessageSent::from_chunked(seq_nr, chunk(text, first, last), false, NO_QUALIFIER, TEST_TIMESTAMP)
  };
  // The last chunk is missing.
  let unconfirmed = vec![part(3, "abc", true, true), part(4, "d", true, false), part(5, "e", false, false)];
  let path = connected("ReliableDeliveryDurablePartial", &state_holder(state(5, 2, unconfirmed)), 1);
  assert_eq!(chunks(&path), vec![Sent { seq: 3, mark: true, begins: true, ends: true }]);

  path.hears(&request(0, 10, false));
  assert!(path.sent().is_empty(), "4 and 5 are discarded");
  path.send("g");
  assert_eq!(chunks(&path), vec![Sent { seq: 4, mark: false, begins: true, ends: true }]);
}

// DurableProducerControllerSpec.scala:294-324
// under "ProducerController with durable queue must"
// "resume correctly after restart with empty unconfirmed buffer"
#[test]
fn resume_correctly_after_restart_with_empty_unconfirmed_buffer() {
  let path = connected("ReliableDeliveryDurableResume", &state_holder(state(5, 4, Vec::new())), 0);
  let request = path.demand();
  assert_eq!(request.current_seq_nr, 5);
  request.send_next_to.tell("msg-5".to_owned());
  path.elapse(Duration::ZERO);
  assert_eq!(whole_messages(&path), vec![message(5, true, false)]);
}
