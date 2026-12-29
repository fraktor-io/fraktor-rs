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

//! What a long-lived `BroadcastHub` lets go: elements that everybody has read, elements that wait
//! when it stops, and consumers that have left.

extern crate fraktor_actor;

use std::{
  fmt,
  sync::{Arc, Weak},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::broadcast::{BroadcastHub, BroadcastHubSource},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal};

/// An element that can also hold a source of the hub that it went through.
#[derive(Clone)]
struct Element {
  held: Arc<()>,
  _hub: Option<BroadcastHubSource<Element>>,
}

impl Element {
  fn new(hub: Option<&BroadcastHubSource<Self>>) -> (Self, Weak<()>) {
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

fn hub(buffer: usize) -> (HubProbe, BroadcastHubSource<Element>) {
  LinearStreamProbe::manual_to_sink(
    vec![],
    &BroadcastHub::new(buffer).expect("a valid buffer size"),
    &Attributes::none(),
  )
}

fn attach(source: &BroadcastHubSource<Element>) -> ConsumerProbe {
  LinearStreamProbe::from_source_stage(source, vec![], &Attributes::none()).0
}

fn settle(hub: &mut HubProbe, consumer: &mut ConsumerProbe) {
  while hub.run_async_inputs() + consumer.run_async_inputs() > 0 {}
}

#[test]
fn a_hub_releases_what_everybody_has_read() {
  let (mut hub, source) = hub(2);
  let mut consumer = attach(&source);
  settle(&mut hub, &mut consumer);
  let (element, held) = Element::new(None);
  hub.send_next(element);
  assert!(held.upgrade().is_some(), "the element waits for the consumer");
  consumer.request(2);
  settle(&mut hub, &mut consumer);
  assert!(matches!(consumer.poll_signal(), Some(ProbeSignal::Next(_))));
  assert!(held.upgrade().is_none(), "the hub keeps an element that everybody has read");
}

#[test]
fn an_ended_hub_releases_what_waits() {
  for fails in [false, true] {
    let (mut hub, source) = hub(4);
    let (element, held) = Element::new(Some(&source));
    hub.send_next(element);
    assert!(held.upgrade().is_some(), "the element waits for a consumer");
    if fails {
      hub.send_error(StreamError::from_message("failed"));
    } else {
      hub.send_complete();
    }
    drop(hub);
    assert!(held.upgrade().is_none(), "the source of an ended hub keeps an element (failed: {fails})");
    drop(source);
  }
}

/// #2559. A consumer that the hub still counted would keep it from ending, and one that it still
/// knew the place of would hold the buffer back.
#[test]
fn a_hub_forgets_the_consumers_that_have_left() {
  let (mut hub, source) = hub(2);
  for round in 0..100 {
    let mut unheard = attach(&source);
    unheard.cancel(None);
    settle(&mut hub, &mut unheard);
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
