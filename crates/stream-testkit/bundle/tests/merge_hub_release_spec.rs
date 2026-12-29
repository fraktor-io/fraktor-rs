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

//! What a long-lived `MergeHub` lets go: elements that wait when it ends, and producers that have left.

extern crate fraktor_actor;

use std::{
  fmt,
  sync::{Arc, Weak},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  hub::merge::{MergeHub, MergeHubSink},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal};

/// An element that uses the hub that it went through when it is dropped. That never returns while the
/// hub holds its lock.
#[derive(Clone)]
struct Element {
  held: Arc<()>,
  hub: MergeHubSink<Element>,
}

impl Element {
  fn new(hub: &MergeHubSink<Self>) -> (Self, Weak<()>) {
    let held = Arc::new(());
    let weak = Arc::downgrade(&held);
    (Self { held, hub: hub.clone() }, weak)
  }
}

impl Drop for Element {
  fn drop(&mut self) {
    drop(attach(&self.hub));
  }
}

impl PartialEq for Element {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.held, &other.held)
  }
}

impl fmt::Debug for Element {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Element")
  }
}

type ProducerProbe = LinearStreamProbe<Element, Element>;

fn attach(sink: &MergeHubSink<Element>) -> ProducerProbe {
  LinearStreamProbe::manual_to_sink(vec![], sink, &Attributes::none()).0
}

#[test]
fn an_ended_hub_drops_what_waits_outside_its_lock() {
  let hub = MergeHub::new(2).expect("a valid buffer size");
  let (mut consumer, sink) = LinearStreamProbe::<(), Element>::from_source_stage(&hub, vec![], &Attributes::none());
  let mut producer = attach(&sink);
  let (waits, first) = Element::new(&sink);
  producer.send_next(waits);
  assert!(first.upgrade().is_some(), "the element waits for the consumer");
  consumer.cancel(None);
  assert!(first.upgrade().is_none(), "an ended hub keeps an element");

  // The producer has not heard of the end yet.
  let (late, second) = Element::new(&sink);
  producer.send_next(late);
  assert!(second.upgrade().is_none(), "an ended hub takes an element");
}

/// #2559. A producer that the hub still knew would keep it from completing.
#[test]
fn a_hub_forgets_the_producers_that_have_left() {
  let hub = MergeHub::<i32>::new(1).expect("a valid buffer size").with_draining();
  let (mut consumer, (sink, control)) =
    LinearStreamProbe::<(), i32>::from_source_stage(&hub, vec![], &Attributes::none());
  for round in 0..100 {
    let (mut producer, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(vec![], &sink, &Attributes::none());
    producer.send_next(round).send_complete();
    consumer.request(1);
    consumer.run_async_inputs();
    consumer.expect_next(round);
  }
  control.drain_and_complete();
  consumer.request(1);
  consumer.run_async_inputs();
  assert!(matches!(consumer.poll_signal(), Some(ProbeSignal::Complete)), "the hub still waits for a producer");
}
