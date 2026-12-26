// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageAckerSpec.scala`
//! (Pekko v2.0.0) onto `SystemMessageAcker` (#441).

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::system_message::{acker::SystemMessageAcker, SystemMessageReply};
use fraktor_remote_kernel_domain::system_message::{ReplyKind, SeqNo};

const ADDRESS_A_UID: u64 = 1;
const ADDRESS_B_UID: u64 = 2;
const ADDRESS_C_UID: u64 = 3;

struct AckerHarness {
  acker: SystemMessageAcker,
  delivered: Vec<&'static str>,
  replies: Vec<SystemMessageReply>,
}

impl AckerHarness {
  fn new() -> Self {
    Self { acker: SystemMessageAcker::new(), delivered: Vec::new(), replies: Vec::new() }
  }

  fn send(&mut self, payload: &'static str, seq: u64, origin_uid: u64) -> SystemMessageReply {
    let receipt = self.acker.receive(origin_uid, SeqNo::new(seq)).expect("sequence number must be non-zero");
    if receipt.delivered() {
      self.delivered.push(payload);
    }
    let reply = SystemMessageReply::new(receipt.reply_kind(), ADDRESS_A_UID, receipt.reply_seq());
    self.replies.push(reply);
    reply
  }
}

fn ack(seq: u64) -> SystemMessageReply {
  SystemMessageReply::new(ReplyKind::Ack, ADDRESS_A_UID, SeqNo::new(seq))
}

fn nack(seq: u64) -> SystemMessageReply {
  SystemMessageReply::new(ReplyKind::Nack, ADDRESS_A_UID, SeqNo::new(seq))
}

#[test]
fn send_ack_for_expected_message() {
  let mut harness = AckerHarness::new();

  assert_eq!(harness.send("b1", 1, ADDRESS_B_UID), ack(1));
  assert_eq!(harness.send("b2", 2, ADDRESS_B_UID), ack(2));

  assert_eq!(harness.delivered, vec!["b1", "b2"]);
  assert_eq!(harness.acker.last_received(ADDRESS_B_UID), SeqNo::new(2));
}

#[test]
fn send_ack_for_duplicate_message() {
  let mut harness = AckerHarness::new();

  assert_eq!(harness.send("b1", 1, ADDRESS_B_UID), ack(1));
  assert_eq!(harness.send("b2", 2, ADDRESS_B_UID), ack(2));
  assert_eq!(harness.send("b1", 1, ADDRESS_B_UID), ack(2));

  assert_eq!(harness.delivered, vec!["b1", "b2"]);
  assert_eq!(harness.acker.last_received(ADDRESS_B_UID), SeqNo::new(2));
}

#[test]
fn send_nack_for_unexpected_message() {
  let mut harness = AckerHarness::new();

  assert_eq!(harness.send("b1", 1, ADDRESS_B_UID), ack(1));
  assert_eq!(harness.send("b3", 3, ADDRESS_B_UID), nack(1));

  assert_eq!(harness.delivered, vec!["b1"]);
  assert_eq!(harness.acker.last_received(ADDRESS_B_UID), SeqNo::new(1));
}

#[test]
fn send_nack_for_unexpected_first_message() {
  let mut harness = AckerHarness::new();

  assert_eq!(harness.send("b2", 2, ADDRESS_B_UID), nack(0));

  assert!(harness.delivered.is_empty());
  assert_eq!(harness.acker.last_received(ADDRESS_B_UID), SeqNo::ZERO);
}

#[test]
fn keep_track_of_sequence_numbers_per_sending_system() {
  let mut harness = AckerHarness::new();

  assert_eq!(harness.send("b1", 1, ADDRESS_B_UID), ack(1));
  assert_eq!(harness.send("b2", 2, ADDRESS_B_UID), ack(2));

  assert_eq!(harness.send("c1", 1, ADDRESS_C_UID), ack(1));
  assert_eq!(harness.send("c3", 3, ADDRESS_C_UID), nack(1));
  assert_eq!(harness.send("c2", 2, ADDRESS_C_UID), ack(2));
  assert_eq!(harness.send("c3", 3, ADDRESS_C_UID), ack(3));
  assert_eq!(harness.send("c4", 4, ADDRESS_C_UID), ack(4));

  assert_eq!(harness.send("b4", 4, ADDRESS_B_UID), nack(2));
  assert_eq!(harness.send("b3", 3, ADDRESS_B_UID), ack(3));

  assert_eq!(harness.delivered, vec!["b1", "b2", "c1", "c2", "c3", "c4", "b3"]);
  assert_eq!(harness.acker.last_received(ADDRESS_B_UID), SeqNo::new(3));
  assert_eq!(harness.acker.last_received(ADDRESS_C_UID), SeqNo::new(4));
  assert_eq!(harness.replies, vec![ack(1), ack(2), ack(1), nack(1), ack(2), ack(3), ack(4), nack(2), ack(3)]);
}
