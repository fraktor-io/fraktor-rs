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

use fraktor_remote_kernel_domain::system_message::{DeliveryWindow, ReceiptDecision, ReplyKind, SeqNo};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  duplicate_gap_and_sender_isolation_test: Vec<Step>,
  bug_deliver_duplicate_test: Vec<Step>,
  bug_share_sequence_across_senders_test: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  delivery: Delivery,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Delivery {
  highest: u64,
  first_sender: u64,
  other_sender: u64,
  receipt: Option<Receipt>,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Receipt {
  from: usize,
  seq: u64,
  before: u64,
  delivered: bool,
  kind: String,
  reply: u64,
}

fn runs() -> Runs {
  serde_json::from_str(include_str!("remote_system_message_traces.json")).unwrap()
}

fn replay(steps: Vec<Step>) -> Result<(), Box<(String, Delivery, Delivery)>> {
  assert_eq!(steps.first().unwrap().action, "init");
  let mut window = DeliveryWindow::new(2);
  let mut received = [SeqNo::ZERO; 2];
  for step in steps {
    let receipt = match step.action.as_str() {
      | "init" => {
        window = DeliveryWindow::new(2);
        received = [SeqNo::ZERO; 2];
        None
      },
      | "offer" => {
        window = window.try_allocate().expect("the window has room").0;
        None
      },
      | action if action.starts_with("receive(") || action.starts_with("receiveWith(") => {
        let mut args = action.split_once('(').unwrap().1.trim_end_matches(')').split(", ");
        let from: usize = args.next().unwrap().parse().unwrap();
        let seq = args.next().unwrap().parse().unwrap();
        let last = &mut received[from - 1];
        let before = last.raw();
        let decision = ReceiptDecision::evaluate(*last, SeqNo::new(seq)).expect("sequence fits");
        *last = decision.next_last_received();
        let kind = match decision.reply_kind() {
          | ReplyKind::Ack => "Ack",
          | ReplyKind::Nack => "Nack",
        };
        Some(Receipt {
          from,
          seq,
          before,
          delivered: decision.delivered(),
          kind: kind.to_owned(),
          reply: decision.reply_seq().raw(),
        })
      },
      | other => panic!("unexpected action {other}"),
    };
    let actual = Delivery {
      highest: window.highest().raw(),
      first_sender: received[0].raw(),
      other_sender: received[1].raw(),
      receipt,
    };
    if step.delivery != actual {
      return Err(Box::new((step.action, step.delivery, actual)));
    }
  }
  Ok(())
}

#[test]
fn receipts_follow_quint() {
  let steps = runs().duplicate_gap_and_sender_isolation_test;
  assert_eq!(steps.len(), 8);
  replay(steps).unwrap();
}

#[test]
fn rejects_duplicate_delivery_and_shared_sequence() {
  let runs = runs();
  let (action, model, actual) = *replay(runs.bug_deliver_duplicate_test).unwrap_err();
  assert_eq!(action, "receiveWith(2, 1, false, true)");
  assert_eq!((model.receipt.unwrap().delivered, actual.receipt.unwrap().delivered), (true, false));
  let (action, model, actual) = *replay(runs.bug_share_sequence_across_senders_test).unwrap_err();
  assert_eq!(action, "receiveWith(2, 1, true, false)");
  assert_eq!((model.other_sender, actual.other_sender), (0, 1));
  assert_eq!((model.receipt.unwrap().delivered, actual.receipt.unwrap().delivered), (false, true));
}
