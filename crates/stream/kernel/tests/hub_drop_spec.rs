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
use fraktor_stream_kernel::kernel::hub::{
  BroadcastHub, HubPeerStatus, HubPoll, MergeHub, MergeHubProducer, PartitionHub,
};

#[test]
fn draining_completes_without_the_dropped_producers() {
  let hub = MergeHub::new(1, 0);
  let (attached, waiting) = (hub.producer(), hub.producer());
  assert!(hub.process_registration());
  assert_eq!(attached.push(1), Ok(()));
  hub.drain_and_complete();
  drop((attached, waiting));
  assert!(!hub.process_registration(), "a dropped producer was attached");
  assert!(matches!(hub.pull(), HubPoll::Element(1)));
  assert!(matches!(hub.pull(), HubPoll::Completed));
}

#[test]
fn a_dropped_waiting_producer_does_not_delay_the_next_one() {
  let hub = MergeHub::<i32>::new(1, 0);
  drop(hub.producer());
  let next = hub.producer();
  assert!(hub.process_registration());
  assert!(matches!(next.status(), HubPeerStatus::Active));
}

#[test]
fn a_dropped_broadcast_consumer_frees_its_elements() {
  let hub = BroadcastHub::new(1);
  let (slow, fast) = (hub.register(), hub.register());
  hub.process_registrations(|_, _| {});
  assert_eq!(hub.offer(1), Ok(()));
  assert!(matches!(fast.poll(), HubPoll::Element(1)));
  assert_eq!(hub.offer(2), Err(2));
  drop(slow);
  assert_eq!(hub.offer(2), Ok(()));
  assert!(matches!(fast.poll(), HubPoll::Element(2)));
}

#[test]
fn a_dropped_waiting_broadcast_consumer_is_never_started() {
  let hub = BroadcastHub::<i32>::new(1);
  drop(hub.register());
  hub.process_registrations(|id, _| panic!("consumer {id} was started"));
}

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
fn a_dropped_hub_completes_its_peers() {
  let (merge, broadcast) = (MergeHub::<i32>::new(1, 0), BroadcastHub::<i32>::new(1));
  let mut partition = PartitionHub::new(0, 1, |ids, _: &i32| ids.first().copied());
  let source = partition.source();
  let (producer, listener, worker) = (merge.producer(), broadcast.register(), source.register());
  assert!(merge.process_registration());
  broadcast.process_registrations(|_, _| {});
  partition.process_registrations();
  let waiting = (merge.producer(), broadcast.register(), source.register());
  drop((merge, broadcast, partition));

  let statuses = [producer.status(), listener.status(), worker.status()];
  assert!(statuses.iter().all(|status| matches!(status, HubPeerStatus::Completed)), "{statuses:?}");
  let statuses = [waiting.0.status(), waiting.1.status(), waiting.2.status(), source.register().status()];
  assert!(statuses.iter().all(|status| matches!(status, HubPeerStatus::Completed)), "{statuses:?}");
  assert_eq!(producer.push(1), Err(1));
}

#[test]
fn a_drop_after_an_explicit_end_changes_nothing() {
  let hub = MergeHub::<i32>::new(1, 0);
  let producer = hub.producer();
  assert!(hub.process_registration());
  hub.cancel();
  producer.finish();
  assert!(matches!(producer.status(), HubPeerStatus::Completed));
  drop(producer);
  assert!(hub.is_stopped());
}

/// An element whose drop uses the hub, which never returns while the hub holds its lock.
struct OwnProducer(MergeHubProducer<Self>);

impl Drop for OwnProducer {
  fn drop(&mut self) {
    assert!(matches!(self.0.status(), HubPeerStatus::Completed));
  }
}

#[test]
fn a_dropped_hub_drops_its_elements_off_the_lock() {
  let hub = MergeHub::new(1, 0);
  let (producer, own) = (hub.producer(), hub.producer());
  assert!(hub.process_registration());
  assert!(producer.push(OwnProducer(own)).is_ok());
  // The hub holds the element and the element holds the hub's state. Dropping the hub ends that too.
  drop(hub);
  assert!(matches!(producer.status(), HubPeerStatus::Completed));
}
