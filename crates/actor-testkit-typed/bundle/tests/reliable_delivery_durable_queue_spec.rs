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

//! Pekko v2.0.0 DurableProducerQueueSpec: the state of a durable queue.

use fraktor_actor_typed_kernel::delivery::{
  durable_producer_queue::{MessageSent, State, NO_QUALIFIER},
  MessageOrChunk,
};

use super::reliable_delivery_durable_path::chunk;

fn message(seq_nr: u64, text: &str) -> MessageSent<String> {
  MessageSent::new(seq_nr, text.to_owned(), false, NO_QUALIFIER, 0)
}

fn part(seq_nr: u64, text: &str, first: bool, last: bool) -> MessageSent<String> {
  MessageSent::from_chunked(seq_nr, chunk(text, first, last), false, NO_QUALIFIER, 0)
}

/// The next sequence number, and the texts of the unconfirmed messages and chunks.
fn read(state: &State<String>) -> (u64, String) {
  let text = |sent: &MessageSent<String>| match &sent.message {
    | MessageOrChunk::Message(message) => message.clone(),
    | MessageOrChunk::Chunk(chunk) => String::from_utf8(chunk.serialized.to_vec()).expect("a text"),
  };
  (state.current_seq_nr, state.unconfirmed.iter().map(text).collect())
}

// DurableProducerQueueSpec.scala:29-39
// under "DurableProducerQueue.State must"
// "addMessageSent"
#[test]
fn add_message_sent() {
  let state = State::empty().add_message_sent(message(1, "a"));
  assert_eq!(read(&state), (2, "a".to_owned()));
  let state = state.add_message_sent(message(2, "b"));
  assert_eq!(read(&state), (3, "ab".to_owned()));
}

// DurableProducerQueueSpec.scala:41-49
// under "DurableProducerQueue.State must"
// "confirm"
#[test]
fn confirm() {
  let state = State::empty().add_message_sent(message(1, "a")).add_message_sent(message(2, "b"));
  assert_eq!(read(&state.confirmed(1, NO_QUALIFIER, 0)), (3, "b".to_owned()));
}

// DurableProducerQueueSpec.scala:51-98
// under "DurableProducerQueue.State must"
// "filter partially stored chunked messages"
#[test]
fn filter_partially_stored_chunked_messages() {
  // The last chunk was never stored.
  let partial = State::empty()
    .add_message_sent(part(1, "a", true, true))
    .add_message_sent(part(2, "b", true, false))
    .add_message_sent(part(3, "c", false, false));
  assert_eq!(read(&partial.clone().cleanup_partial_chunked_messages()), (2, "a".to_owned()));

  let complete = partial.add_message_sent(part(2, "d", true, false)).add_message_sent(part(3, "e", false, true));
  assert_eq!(read(&complete.clone().cleanup_partial_chunked_messages()), (4, "ade".to_owned()));

  let partial_again = complete
    .add_message_sent(part(4, "f", true, false))
    .add_message_sent(part(5, "g", false, false))
    .add_message_sent(part(4, "h", true, true))
    .add_message_sent(part(5, "i", true, false))
    .add_message_sent(part(6, "j", false, false));
  assert_eq!(read(&partial_again.cleanup_partial_chunked_messages()), (5, "adeh".to_owned()));
}
