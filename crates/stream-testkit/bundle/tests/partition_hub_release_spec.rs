// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a long-lived `PartitionHub` lets go: elements that wait for a consumer that leaves or for a hub
//! that stops, and consumers that have left.

extern crate fraktor_actor;

use std::{
  fmt,
  sync::{Arc, Weak},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::partition::{PartitionHub, PartitionHubSource},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal};

/// An element that can also hold a source of the hub that it went through.
#[derive(Clone)]
struct Element {
  held: Arc<()>,
  _hub: Option<PartitionHubSource<Element>>,
}

impl Element {
  fn new(hub: Option<&PartitionHubSource<Self>>) -> (Self, Weak<()>) {
    let held = Arc::new(());
    let weak = Arc::downgrade(&held);
    (Self { held, _hub: hub.cloned() }, weak)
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

type HubProbe = LinearStreamProbe<Element, Element>;
type ConsumerProbe = LinearStreamProbe<(), Element>;

fn hub(buffer: usize) -> (HubProbe, PartitionHubSource<Element>) {
  LinearStreamProbe::manual_to_sink(
    vec![],
    &PartitionHub::new(|_, _| Ok(Some(0)), 0, buffer).expect("a valid buffer size"),
    &Attributes::none(),
  )
}

fn attach(source: &PartitionHubSource<Element>) -> ConsumerProbe {
  LinearStreamProbe::from_source_stage(source, vec![], &Attributes::none()).0
}

fn settle(hub: &mut HubProbe, consumer: &mut ConsumerProbe) {
  while hub.run_async_inputs() + consumer.run_async_inputs() > 0 {}
}

#[test]
fn a_hub_releases_what_waits_for_a_consumer_that_leaves() {
  let (mut hub, source) = hub(2);
  let mut consumer = attach(&source);
  settle(&mut hub, &mut consumer);
  let (element, held) = Element::new(None);
  hub.send_next(element);
  assert!(held.upgrade().is_some(), "the element waits for the consumer");
  consumer.cancel(None);
  settle(&mut hub, &mut consumer);
  assert!(held.upgrade().is_none(), "the hub keeps an element that nobody can get");
}

#[test]
fn an_ended_hub_releases_what_waits() {
  for (fails, has_consumer) in [(false, false), (true, false), (true, true)] {
    let (mut hub, source) = hub(4);
    let mut consumer = has_consumer.then(|| attach(&source));
    if let Some(consumer) = &mut consumer {
      settle(&mut hub, consumer);
    }
    let (element, held) = Element::new(Some(&source));
    hub.send_next(element);
    assert!(held.upgrade().is_some(), "the element waits for a consumer");
    if fails {
      hub.send_error(StreamError::from_message("failed"));
    } else {
      hub.send_complete();
    }
    if let Some(consumer) = &mut consumer {
      settle(&mut hub, consumer);
      assert!(matches!(consumer.poll_signal(), Some(ProbeSignal::Error(_))));
    }
    drop(hub);
    assert!(held.upgrade().is_none(), "an ended hub keeps an element (failed: {fails}, consumer: {has_consumer})");
    drop(source);
  }
}

/// #2559. The partitioner would still see a consumer that the hub counts, and the hub would not end.
#[test]
fn a_hub_forgets_the_consumers_that_have_left() {
  let (mut hub, source) = hub(2);
  for round in 0..100 {
    let mut reader = attach(&source);
    reader.request(1);
    settle(&mut hub, &mut reader);
    hub.send_next(Element::new(None).0);
    settle(&mut hub, &mut reader);
    assert!(matches!(reader.poll_signal(), Some(ProbeSignal::Next(_))), "round {round}");
    reader.cancel(None);
    settle(&mut hub, &mut reader);
  }
  hub.send_complete();
  let mut late = attach(&source);
  assert!(matches!(late.poll_signal(), Some(ProbeSignal::Complete)), "the hub still waits for a consumer");
}
