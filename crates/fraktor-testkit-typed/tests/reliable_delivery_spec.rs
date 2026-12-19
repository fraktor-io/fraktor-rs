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

//! Pekko v2.0.0 ReliableDeliverySpec, illustrate point-to-point usage.

use fraktor_actor_typed::delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn illustrate_point_to_point_usage() {
  let mut kit = ActorTestKit::new("ReliableDelivery");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  let consumer = kit.spawn(ConsumerController::with_window(20));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  requests.expect_no_message();
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  for n in 1..=42 {
    let request = requests.receive_message();
    assert_eq!(request.producer_id, "p-1");
    assert_eq!(request.current_seq_nr, n);
    assert!(request.confirmed_seq_nr < n);
    request.send_next_to.tell(n * 3);
    if n == 20 {
      requests.expect_no_message();
      let first = deliveries.receive_message();
      assert_eq!((first.seq_nr, first.message), (1, 3));
      deliveries.expect_no_message();
      first.confirm_to.tell(Confirmed);
      for i in 2..=20 {
        let delivery = deliveries.receive_message();
        assert_eq!(delivery.producer_id, "p-1");
        assert_eq!((delivery.seq_nr, delivery.message), (i, i * 3));
        delivery.confirm_to.tell(Confirmed);
      }
    } else if n > 20 {
      let delivery = deliveries.receive_message();
      assert_eq!((delivery.seq_nr, delivery.message), (n, n * 3));
      delivery.confirm_to.tell(Confirmed);
    }
  }
  kit.stop(&producer);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}
