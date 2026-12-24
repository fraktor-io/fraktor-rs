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

use super::*;

/// An element that holds a producer of its own hub: the state holds the element, and the element the state.
struct OwnProducer(MergeHubProducer<Self>);

impl Drop for OwnProducer {
  fn drop(&mut self) {
    assert!(matches!(self.0.status(), HubPeerStatus::Completed));
  }
}

#[test]
fn a_dropped_hub_frees_its_state_with_the_last_handle() {
  let hub = MergeHub::new(1, 0);
  let (producer, own) = (hub.producer(), hub.producer());
  assert!(hub.process_registration());
  assert!(producer.push(OwnProducer(own)).is_ok());
  let state = Arc::downgrade(&hub.state);

  drop(hub);
  assert!(state.upgrade().is_some(), "the producer still holds the state");
  drop(producer);
  assert!(state.upgrade().is_none(), "nothing holds the state any more");
}
