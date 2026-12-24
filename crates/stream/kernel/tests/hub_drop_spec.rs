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

//! What a hub and its peers see when a handle is dropped without `finish`, `cancel` or `stop`.

// Links the execution host that catches a panic of the partitioner.
use fraktor_actor as _;
use fraktor_stream_kernel::kernel::hub::{HubPeerStatus, HubPoll, PartitionHub};

#[test]
fn a_dropped_partition_consumer_frees_its_queue() {
  let mut hub = PartitionHub::new(0, 1, |ids, _: &i32| ids.first().copied());
  let (leaving, staying) = (hub.source().register(), hub.source().register());
  hub.process_registrations();
  assert_eq!((hub.offer(1), hub.offer(2)), (Ok(()), Err(2)));
  drop(leaving);
  assert_eq!(hub.offer(2), Ok(()));
  assert!(matches!(staying.poll(), HubPoll::Element(2)));
}

#[test]
fn a_finished_partition_hub_stops_when_its_last_consumer_is_dropped() {
  let mut hub = PartitionHub::new(0, 1, |ids, _: &i32| ids.first().copied());
  let consumer = hub.source().register();
  hub.process_registrations();
  assert_eq!(hub.offer(1), Ok(()));
  hub.complete();
  drop(consumer);
  assert_eq!((hub.is_stopped(), hub.buffered()), (true, 0));
}

#[test]
fn a_dropped_hub_completes_its_consumers() {
  let mut hub = PartitionHub::new(0, 1, |ids, _: &i32| ids.first().copied());
  let source = hub.source();
  let attached = source.register();
  hub.process_registrations();
  let waiting = source.register();
  drop(hub);

  let statuses = [attached.status(), waiting.status(), source.register().status()];
  assert!(statuses.iter().all(|status| matches!(status, HubPeerStatus::Completed)), "{statuses:?}");
}
