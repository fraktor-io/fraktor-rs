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

//! Messages that a producer controller splits and a consumer controller puts together again (#433).

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{
  behavior::{Behaviors, SupervisorStrategy},
  delivery::{
    Confirmed, ConsumerController, Delivery, DeliveryStateError, ProducerController, ProducerControllerSettings,
    RequestNext,
  },
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

use super::{
  reliable_delivery_chunked_path::{letters, sent, ChunkedPath},
  reliable_delivery_path::{asked, settings},
};

// ProducerControllerImpl.scala:358-373: the last chunk has the rest, and a message that fits is one chunk.
#[test]
fn a_chunk_holds_as_many_bytes_as_the_setting_allows() {
  let path = ChunkedPath::new("ReliableDeliveryChunkSize", 2, settings(20, false));
  path.send("abcde");
  path.pass(3);
  path.confirm(&path.receive(3, "abcde"));
  for (seq_nr, message) in [(4, "ab"), (5, "a"), (6, "")] {
    path.send(message);
    assert_eq!(path.wire(), vec![sent(seq_nr, true, true)], "`{message}` fits in one chunk");
    path.pass(1);
    path.confirm(&path.receive(seq_nr, message));
  }
}

// ProducerControllerImpl.scala:457-461
#[test]
fn a_message_before_the_remaining_chunks_fails_the_producer_controller() {
  let path = letters("ReliableDeliveryMessageBetweenChunks", 20);
  let request = path.demand().expect("a request");
  LoggingTestKit::error_cause::<DeliveryStateError>()
    .with_message_contains("Received unexpected message before sending remaining [2] chunks.")
    .expect(path.kit.system(), || {
      request.send_next_to.tell("abc".to_owned());
      request.send_next_to.tell("d".to_owned());
    });
}

// ProducerControllerImpl.scala:351-354: a message without a serializer fails the producer controller.
#[test]
fn a_message_that_cannot_be_serialized_fails_the_producer_controller() {
  let mut kit = ActorTestKit::new("ReliableDeliveryNotSerializable");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let settings = ProducerControllerSettings { chunk_large_messages_bytes: 1, ..Default::default() };
  let producer = kit.spawn(ProducerController::with_settings("p", settings));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let consumer = kit.spawn(ConsumerController::create());
  producer.tell(ProducerController::register_consumer(consumer));
  let request = requests.receive_message();
  LoggingTestKit::error_cause::<SerializationError>()
    .with_message_contains("No configured serialization-bindings")
    .expect(kit.system(), || {
      request.send_next_to.tell(1);
      requests.expect_terminated(&producer);
    });
  kit.shutdown_test_kit();
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Order(pub(super) Vec<u8>);

/// The bytes that an [`OrderSerializer`] fails to read once.
pub(super) type UnreadableOnce = Arc<Mutex<Option<Vec<u8>>>>;

/// Reads an [`Order`] only when the type hint names it.
#[derive(Default)]
struct OrderSerializer {
  unreadable_once: UnreadableOnce,
}

/// Serialization of an [`Order`] that fails once to read what `unreadable_once` holds.
pub(super) fn order_serialization(unreadable_once: UnreadableOnce) -> SerializationSetup {
  SerializationSetup::new(move |cx| {
    let order = cx.types().register::<Order>("example.Order");
    let serializer = OrderSerializer { unreadable_once: Arc::clone(&unreadable_once) };
    vec![SerializerDetails::new("order", Arc::new(serializer), vec![order])]
  })
}

impl Serializer for OrderSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(433)
  }

  fn class_name(&self) -> &str {
    "example.OrderSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(message.downcast_ref::<Order>().expect("an order").0.clone())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    if self.unreadable_once.lock().expect("unreadable bytes").take_if(|unreadable| unreadable == bytes).is_some() {
      return Err(SerializationError::new(SerializationErrorKind::NotSerializable, "unreadable once".to_owned()));
    }
    match manifest.map(SerializableType::name) {
      | Some("example.Order") => Ok(Message::new(Order(bytes.to_vec()))),
      | hint => Err(SerializationError::new(SerializationErrorKind::NotSerializable, format!("type hint {hint:?}"))),
    }
  }
}

// ConsumerControllerImpl.scala:535-549, Serialization.scala:213-235: the serializer gets the type that
// the manifest of the last chunk names.
#[test]
fn a_serializer_with_a_class_manifest_reads_the_chunks() {
  let setup = order_serialization(UnreadableOnce::default());
  let mut kit = ActorTestKit::with_setup("ReliableDeliveryManifest", ActorSystemSetup::empty().with_setup(setup));
  let requests = kit.create_test_probe::<RequestNext<Order>>();
  let deliveries = kit.create_test_probe::<Delivery<Order>>();
  let settings = ProducerControllerSettings { chunk_large_messages_bytes: 1, ..Default::default() };
  let producer = kit.spawn(ProducerController::with_settings("p", settings));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let consumer = kit.spawn(ConsumerController::create());
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer));
  requests.receive_message().send_next_to.tell(Order(vec![1, 2, 3]));
  let delivery = deliveries.receive_message();
  assert_eq!((delivery.seq_nr, delivery.message), (3, Order(vec![1, 2, 3])));
  kit.shutdown_test_kit();
}

/// Sends `orders` in chunks of two bytes to a consumer controller that resumes after a failure, and
/// expects every order although the serializer fails once to read `unreadable`.
fn every_order_arrives_after_a_failed_reading(name: &str, unreadable: &[u8], orders: &[&[u8]]) {
  let setup = order_serialization(Arc::new(Mutex::new(Some(unreadable.to_vec()))));
  let mut kit = ActorTestKit::with_setup(name, ActorSystemSetup::empty().with_setup(setup));
  let requests = kit.create_test_probe::<RequestNext<Order>>();
  let deliveries = kit.create_test_probe::<Delivery<Order>>();
  let settings = ProducerControllerSettings { chunk_large_messages_bytes: 2, ..Default::default() };
  let producer = kit.spawn(ProducerController::with_settings("p", settings));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let retry = Duration::from_millis(50);
  let controller = ConsumerController::with_retry_intervals(20, retry, retry);
  let consumer = kit.spawn(Behaviors::supervise(controller).on_failure_any(SupervisorStrategy::resume()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer));
  for bytes in orders {
    requests.receive_message().send_next_to.tell(Order(bytes.to_vec()));
  }
  // The producer controller asks again after it has sent the last order, so the consumer controller
  // takes that order before the first confirmation.
  requests.receive_message();
  for bytes in orders {
    let delivery = deliveries.receive_message();
    assert_eq!(delivery.message, Order(bytes.to_vec()));
    delivery.confirm_to.tell(Confirmed);
  }
  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:322, 498-504: the state with the new sequence number only counts once
// the chunks have given a message, so the last chunk is still expected after the failure.
#[test]
fn a_message_that_cannot_be_read_leaves_the_state_as_it_was() {
  every_order_arrives_after_a_failed_reading("ReliableDeliveryUnreadableOnce", &[1, 2, 3], &[&[1, 2, 3]]);
}

// ConsumerControllerImpl.scala:601-604, StashBufferImpl.scala:211: the confirmation counts before the
// stashed message is taken, so a failure of that message does not undo it.
#[test]
fn a_stashed_message_that_cannot_be_read_keeps_the_confirmation() {
  every_order_arrives_after_a_failed_reading("ReliableDeliveryStashUnreadableOnce", &[2], &[&[1], &[2]]);
}

// ConsumerControllerImpl.scala:335-336, 499: without resending, a message is put together from the
// chunks that arrived, and a new first chunk drops the chunks of a message that lost its last one.
#[test]
fn flow_control_without_resending_does_not_notice_a_lost_chunk() {
  let path = ChunkedPath::new("ReliableDeliveryLostChunk", 1, settings(20, true));
  path.send("abc");
  path.pass(1);
  path.lose();
  path.pass(1);
  path.confirm(&path.receive(3, "ac"));
  assert_eq!(path.take_requests(), vec![asked(0, 20, false), asked(3, 22, false)]);

  path.send("def");
  path.pass(2);
  path.lose();
  path.send("gh");
  path.pass(2);
  path.receive(8, "gh");
}

// ConsumerControllerImpl.scala:594, 700-709: the message that is being collected is still delivered.
#[test]
fn a_graceful_stop_waits_for_the_remaining_chunks() {
  let path = letters("ReliableDeliveryStopBetweenChunks", 20);
  path.send("abc");
  path.pass(2);
  path.command(ConsumerController::deliver_then_stop());
  assert!(!path.has_stopped(), "the message is not complete");
  path.pass(1);
  path.confirm(&path.receive(3, "abc"));
  assert!(path.has_stopped(), "the controller stops");
  assert_eq!(path.take_acks(), vec![0, 3]);
}

// ProducerControllerImpl.scala:481-484, 645-653, 696-712: a new consumer controller first receives
// the first unconfirmed chunk, and cannot confirm it. Its retry asks for the others.
#[test]
fn a_new_consumer_controller_receives_every_chunk_again() {
  let mut path = letters("ReliableDeliveryReplacedBetweenChunks", 20);
  path.send("abc");
  path.pass(2);
  path.replace_consumer();
  assert_eq!(path.wire(), vec![sent(1, true, false)], "only the first unconfirmed chunk");
  path.pass(1);
  path.take_requests();

  path.retry();
  assert_eq!(path.take_requests(), vec![asked(0, 20, true)]);
  assert_eq!(path.wire(), vec![sent(1, true, false), sent(2, false, false), sent(3, false, true)]);
  path.lose();
  path.lose();
  path.pass(1);
  assert_eq!(path.wire(), vec![sent(2, false, false), sent(3, false, true)], "the gap is sent again");
  path.pass(2);
  path.confirm(&path.receive(3, "abc"));
  path.send("d");
  path.pass(1);
  path.receive(4, "d");
}

// ConsumerControllerImpl.scala:323-332: the remaining chunks go to a new consumer controller too, and
// show it the gap after the first unconfirmed chunk.
#[test]
fn a_new_consumer_controller_receives_chunks_that_were_not_sent_yet() {
  let mut path = letters("ReliableDeliveryReplacedBeforeChunks", 4);
  path.send("abcdefg");
  path.pass(1);
  assert_eq!(path.wire().len(), 3, "the window allows 4 chunks");
  path.replace_consumer();
  path.pass(1);
  assert_eq!(path.wire(), Vec::new(), "the limit is the same");
  path.take_requests();
  path.retry();
  path.lose();
  path.pass(3);
  assert_eq!(path.wire(), vec![sent(5, false, false), sent(6, false, false), sent(7, false, true)]);
  path.pass(3);
  path.confirm(&path.receive(7, "abcdefg"));
}

// ReliableDeliverySpec.scala:218-223: ReliableDeliveryChunkedSpec repeats its cases with chunks of one byte.
#[test]
fn point_to_point_usage_with_chunks_of_one_byte() {
  let mut kit = ActorTestKit::new("ReliableDeliveryChunkedUsage");
  let requests = kit.create_test_probe::<RequestNext<String>>();
  let deliveries = kit.create_test_probe::<Delivery<String>>();
  let settings = ProducerControllerSettings { chunk_large_messages_bytes: 1, ..Default::default() };
  let producer = kit.spawn(ProducerController::with_settings("p", settings));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let consumer = kit.spawn(ConsumerController::with_window(20));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer));
  let mut last = 0;
  for n in 1..=42 {
    let message = format!("msg-{n}");
    last += message.len() as u64;
    requests.receive_message().send_next_to.tell(message.clone());
    let delivery = deliveries.receive_message();
    assert_eq!((delivery.seq_nr, delivery.message), (last, message));
    delivery.confirm_to.tell(Confirmed);
  }
  kit.shutdown_test_kit();
}
