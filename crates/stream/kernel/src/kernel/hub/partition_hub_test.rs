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
use crate::kernel::hub::PartitionHubConsumer;

/// An element that holds a consumer of its own hub: the state holds the element, and the element the state.
struct OwnConsumer(PartitionHubConsumer<Self>);

impl Drop for OwnConsumer {
  fn drop(&mut self) {
    assert!(matches!(self.0.status(), HubPeerStatus::Completed));
  }
}

#[test]
fn a_dropped_hub_frees_its_state_with_the_last_handle() {
  let mut hub = PartitionHub::new(0, 1, |consumers, _| consumers.first().copied());
  let source = hub.source();
  let (consumer, own) = (source.register(), source.register());
  hub.process_registrations();
  assert!(hub.offer(OwnConsumer(own)).is_ok());
  assert_eq!(consumer.queued(), 1);
  let state = Arc::downgrade(&hub.state);

  drop(hub);
  drop(source);
  assert!(state.upgrade().is_some(), "the consumer still holds the state");
  drop(consumer);
  assert!(state.upgrade().is_none(), "nothing holds the state any more");
}
