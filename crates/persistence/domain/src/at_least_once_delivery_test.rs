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

use super::{is_wildcard_selection, DeliveryWindow, RedeliveryPolicy};

#[test]
fn delivery_ids_start_at_one_and_increase_by_one() {
  let first = DeliveryWindow::new(3).deliver().expect("first delivery");
  let second = first.deliver().expect("second delivery");
  assert_eq!((first.last_delivery_id(), second.last_delivery_id()), (1, 2));
  assert_eq!(second.unconfirmed(), 2);
}

#[test]
fn delivery_is_rejected_at_the_unconfirmed_cap() {
  let full = DeliveryWindow::new(2).deliver().and_then(DeliveryWindow::deliver).expect("two deliveries");
  assert_eq!(full.deliver(), None);
  assert_eq!(DeliveryWindow::new(0).deliver(), None);
  let reopened = full.confirm(1, true).expect("confirm frees a slot");
  assert_eq!(reopened.deliver().map(DeliveryWindow::last_delivery_id), Some(3));
}

#[test]
fn confirm_counts_only_the_first_confirm_of_an_issued_id() {
  let window = DeliveryWindow::new(5).deliver().and_then(DeliveryWindow::deliver).expect("two deliveries");
  let confirmed = window.confirm(2, true).expect("first confirm");
  assert_eq!((confirmed.unconfirmed(), confirmed.last_delivery_id()), (1, 2));
  assert_eq!(confirmed.confirm(2, false), None);
  for id in [0, 3] {
    assert_eq!(window.confirm(id, false), None);
  }
  assert_eq!(DeliveryWindow::new(5).confirm(1, true), None);
  let restored = DeliveryWindow::restore(2, 2, 5);
  assert_eq!(restored.confirm(0, true).map(DeliveryWindow::unconfirmed), Some(1));
  assert_eq!(restored.confirm(3, true).map(DeliveryWindow::unconfirmed), Some(1));
}

#[test]
fn redelivery_waits_the_interval_and_respects_burst_and_warning() {
  let policy = RedeliveryPolicy::new(5, 2, 3);
  assert!(policy.is_overdue(Some(10), 15) && policy.is_overdue(Some(0), 15));
  assert!(!policy.is_overdue(Some(11), 15));
  assert!(!policy.is_overdue(Some(0), 4));
  assert!(policy.is_overdue(None, 0) && policy.is_overdue(None, 4));
  assert!(policy.within_burst(1) && !policy.within_burst(2));
  assert!(policy.warns_at(3) && !policy.warns_at(2) && !policy.warns_at(4));
}

#[test]
fn restore_continues_delivery_ids_and_accepts_arbitrary_counts_like_pekko() {
  let restored = DeliveryWindow::restore(5, 2, 3);
  assert_eq!((restored.last_delivery_id(), restored.unconfirmed(), restored.max_unconfirmed()), (5, 2, 3));
  let next = restored.deliver().expect("below cap");
  assert_eq!((next.last_delivery_id(), next.unconfirmed()), (6, 3));
  assert_eq!(next.deliver(), None);

  let more_than_last = DeliveryWindow::restore(1, 2, 3);
  assert_eq!((more_than_last.last_delivery_id(), more_than_last.unconfirmed()), (1, 2));
  let replaced = more_than_last.deliver_with_existing(true).expect("replaces existing entry");
  assert_eq!((replaced.last_delivery_id(), replaced.unconfirmed()), (2, 2));
}

#[test]
fn a_window_restored_above_a_lowered_cap_delivers_after_enough_confirms() {
  let over = DeliveryWindow::restore(5, 3, 2);
  assert_eq!(over.deliver(), None);
  let full = over.confirm(4, true).expect("first confirm");
  assert_eq!(full.deliver(), None);
  let below = full.confirm(5, true).expect("second confirm");
  assert_eq!(below.deliver().map(DeliveryWindow::last_delivery_id), Some(6));
}

#[test]
fn a_star_anywhere_makes_a_selection_a_wildcard() {
  for path in ["*", "/*", "/user/*", "/user/a*b/c", "/../*", "/user/\u{e9}*"] {
    assert!(is_wildcard_selection(path.as_bytes()), "{path}");
  }
  for path in ["", "/", "/user/a", "/../b", "/user/a?", "/user/\u{e9}\u{ff0a}"] {
    assert!(!is_wildcard_selection(path.as_bytes()), "{path}");
  }
}
