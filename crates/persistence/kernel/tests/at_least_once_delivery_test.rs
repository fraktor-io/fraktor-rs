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

//! Tests for replaying, restoring and redelivering unconfirmed messages.

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_persistence_domain::at_least_once_delivery::RedeliveryPolicy;
use fraktor_persistence_kernel::delivery::{AtLeastOnceDelivery, DeliveryError, DeliverySnapshot, UnconfirmedDelivery};

type Sender = AtLeastOnceDelivery<String, String>;

fn sender(max: u64) -> Sender {
  AtLeastOnceDelivery::new(max, RedeliveryPolicy::new(10, 5, 5))
}

fn snapshot(ids: &[u64]) -> DeliverySnapshot<String, String> {
  let unconfirmed = ids
    .iter()
    .map(|&delivery_id| UnconfirmedDelivery { delivery_id, destination: "a".into(), message: "m".into() })
    .collect();
  DeliverySnapshot { current_delivery_id: 3, unconfirmed_deliveries: DropOneByOne(unconfirmed) }
}

fn ids(sent: &[UnconfirmedDelivery<String, String>]) -> Vec<u64> {
  sent.iter().map(|delivery| delivery.delivery_id).collect()
}

#[test]
fn a_delivery_confirmed_later_in_the_replay_is_not_sent() {
  let mut sender = sender(5);
  assert_eq!(sender.deliver("a".into(), |id| format!("m-{id}"), 100), Ok(None));
  assert!(sender.confirm_delivery(1));
  assert_eq!(ids(&sender.complete_recovery(100).redeliveries), []);
}

#[test]
fn the_end_of_the_recovery_sends_unconfirmed_deliveries_up_to_the_burst_limit() {
  let mut sender = sender(9);
  for _ in 0..6 {
    assert_eq!(sender.deliver("a".into(), |id| format!("m-{id}"), 0), Ok(None));
  }
  assert_eq!(ids(&sender.complete_recovery(0).redeliveries), [1, 2, 3, 4, 5]);
  assert_eq!(ids(&sender.on_redeliver_tick(1).redeliveries), [6]);
}

#[test]
fn a_tick_during_the_recovery_sends_what_is_recorded_so_far() {
  let mut sender = sender(5);
  for _ in 0..2 {
    assert_eq!(sender.deliver("a".into(), |id| format!("m-{id}"), 0), Ok(None));
  }
  assert_eq!(ids(&sender.on_redeliver_tick(0).redeliveries), [1, 2]);
  assert!(sender.confirm_delivery(1));
  assert_eq!(sender.deliver("a".into(), |id| format!("m-{id}"), 0), Ok(None));
  assert_eq!(ids(&sender.complete_recovery(0).redeliveries), [3]);
  assert_eq!(ids(&sender.on_redeliver_tick(10).redeliveries), [2, 3]);
}

#[test]
fn overdue_deliveries_are_sent_by_id() {
  let mut sender: Sender = AtLeastOnceDelivery::new(5, RedeliveryPolicy::new(10, 1, 5));
  sender.complete_recovery(0);
  for id in 1..=2 {
    assert_eq!(sender.deliver("a".into(), |id| format!("m-{id}"), 0).unwrap().expect("sent").delivery_id, id);
  }
  let sent: Vec<_> = [10, 20, 21].map(|now| ids(&sender.on_redeliver_tick(now).redeliveries)).to_vec();
  assert_eq!(sent, [[1], [1], [2]]);
}

#[test]
fn restored_deliveries_are_sent_when_the_recovery_ends() {
  let mut sender = sender(5);
  sender.set_delivery_snapshot(snapshot(&[1, 3]));
  assert_eq!(ids(&sender.complete_recovery(100).redeliveries), [1, 3]);
}

#[test]
fn a_restored_delivery_warns_after_the_configured_number_of_sends() {
  let mut sender = sender(5);
  sender.set_delivery_snapshot(snapshot(&[1]));
  let mut warnings = vec![ids(&sender.complete_recovery(0).warnings)];
  warnings.extend((1..=6).map(|n| ids(&sender.on_redeliver_tick(10 * n).warnings)));
  assert_eq!(warnings, [vec![], vec![], vec![], vec![], vec![], vec![1], vec![]]);
}

#[test]
fn a_snapshot_above_a_lowered_maximum_is_restored_and_blocks_new_deliveries() {
  let mut sender = sender(1);
  sender.set_delivery_snapshot(snapshot(&[1, 3]));
  sender.complete_recovery(0);
  for id in [1, 3] {
    let refused = sender.deliver("a".into(), |id| format!("m-{id}"), 0);
    assert_eq!(refused, Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: 1 }));
    assert!(sender.confirm_delivery(id));
  }
  assert_eq!(sender.deliver("a".into(), |id| format!("m-{id}"), 0).unwrap().map(|sent| sent.delivery_id), Some(4));
}

#[test]
fn set_delivery_snapshot_matches_pekko_for_zero_out_of_range_and_duplicate_ids() {
  let mut sender = sender(5);
  sender.set_delivery_snapshot(DeliverySnapshot {
    current_delivery_id: 2,
    unconfirmed_deliveries: DropOneByOne(vec![
      UnconfirmedDelivery { delivery_id: 0, destination: "d0".into(), message: "zero".into() },
      UnconfirmedDelivery { delivery_id: 3, destination: "d3-old".into(), message: "first".into() },
      UnconfirmedDelivery { delivery_id: 3, destination: "d3-new".into(), message: "last".into() },
      UnconfirmedDelivery { delivery_id: 5, destination: "d5".into(), message: "high".into() },
    ]),
  });
  assert_eq!(sender.last_delivery_id(), 2);
  assert_eq!(sender.number_of_unconfirmed(), 3);
  assert_eq!(sender.unconfirmed_ids(), vec![0, 3, 5]);

  let sent = sender.complete_recovery(10);
  assert_eq!(ids(&sent.redeliveries), [0, 3, 5]);
  assert_eq!(sent.redeliveries[1].destination, "d3-new");
  assert_eq!(sent.redeliveries[1].message, "last");

  // Delivering id 3 replaces the existing unconfirmed entry 3 without inflating the count.
  let replaced = sender.deliver("d3-replaced".into(), |id| format!("new-{id}"), 20).unwrap().expect("sent");
  assert_eq!((replaced.delivery_id, replaced.message.as_str()), (3, "new-3"));
  assert_eq!(sender.last_delivery_id(), 3);
  assert_eq!(sender.number_of_unconfirmed(), 3);
  assert_eq!(sender.unconfirmed_ids(), vec![0, 3, 5]);

  // Confirming id 0 and id > current_delivery_id succeeds as in Pekko.
  assert!(sender.confirm_delivery(0));
  assert!(sender.confirm_delivery(5));
  assert!(sender.confirm_delivery(3));
  assert_eq!(sender.number_of_unconfirmed(), 0);
  assert!(sender.unconfirmed_ids().is_empty());
}

/// The message of `MaxUnconfirmedMessagesExceededException` (`AtLeastOnceDelivery.scala:274-275`).
#[test]
fn the_refusal_at_the_limit_names_the_limit() {
  let refused = sender(0).deliver("a".into(), |id| format!("m-{id}"), 0).expect_err("the limit is reached");
  assert_eq!(refused.to_string(), "Too many unconfirmed messages, maximum allowed is [0]");
}
