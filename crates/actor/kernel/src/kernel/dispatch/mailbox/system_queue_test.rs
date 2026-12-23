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

use alloc::{collections::VecDeque, string::ToString, vec::Vec};

use super::SystemQueue;
use crate::kernel::dispatch::{RestartCause, SystemMessage};

/// A message that carries `number`.
fn numbered(number: u32) -> SystemMessage {
  let message = number.to_string().into();
  let cause = RestartCause { cause_name: "", message, cause_type: "", cause_payload: None, actor_path: None };
  SystemMessage::Recreate { cause }
}

fn number(message: &SystemMessage) -> u32 {
  match message {
    | SystemMessage::Recreate { cause } => cause.message.text().and_then(|text| text.parse().ok()).expect("a number"),
    | other => panic!("a message without a number: {other}"),
  }
}

// Every sequence of six steps leaves the queue with what a plain double-ended
// queue holds, whichever of the messages lies in the queue itself. A step that
// appends nothing stands for the shorter sequences.
#[test]
fn it_keeps_the_order_of_a_double_ended_queue() {
  const STEPS: u32 = 6;
  const KINDS: u32 = 7;

  for sequence in 0..KINDS.pow(STEPS) {
    let (mut queue, mut plain) = (SystemQueue::default(), VecDeque::new());
    let mut fresh = 0..;
    let mut next = || fresh.next().expect("a number");
    for step in 0..STEPS {
      match sequence / KINDS.pow(step) % KINDS {
        | 0 => {
          let added = next();
          queue.push_back(numbered(added));
          plain.push_back(added);
        },
        | 1 => {
          let added = next();
          queue.push_front(numbered(added));
          plain.push_front(added);
        },
        | 2 => assert_eq!(queue.pop_front().as_ref().map(number), plain.pop_front(), "sequence {sequence}"),
        | 3 => {
          // A batch whose first message has been handled.
          let (handled, added) = (next(), [next(), next()]);
          let mut later = SystemQueue::default();
          for message in [handled, added[0], added[1]] {
            later.push_back(numbered(message));
          }
          assert_eq!(later.pop_front().as_ref().map(number), Some(handled));
          queue.append(later);
          plain.extend(added);
        },
        | waiting => {
          // A queue of none, one or two messages.
          let mut later = SystemQueue::default();
          for _ in 4..waiting {
            let added = next();
            later.push_back(numbered(added));
            plain.push_back(added);
          }
          queue.append(later);
        },
      }
      assert_eq!(queue.is_empty(), plain.is_empty(), "sequence {sequence}");
    }
    let left: Vec<u32> = Vec::from(queue).iter().map(number).collect();
    assert_eq!(left, Vec::from(plain), "sequence {sequence}");
  }
}
