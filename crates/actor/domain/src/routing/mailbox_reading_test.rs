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

use super::MailboxReading;
use crate::routing::{MailboxDepth, RouteeMailboxLoad};

#[test]
fn a_closed_mailbox_reads_as_closed_even_while_suspended() {
  for suspended in [false, true] {
    for processing in [false, true] {
      for has_messages in [false, true] {
        for deep in [false, true] {
          let reading = MailboxReading::new(true, suspended, processing, has_messages);
          assert_eq!(reading.load(deep, 3), RouteeMailboxLoad::Closed);
          assert!(!reading.counts_messages(deep));
        }
      }
    }
  }
}

#[test]
fn an_open_suspended_mailbox_reads_as_suspended() {
  let reading = MailboxReading::new(false, true, false, true);
  assert_eq!(reading.load(true, 3), RouteeMailboxLoad::Suspended);
  assert!(!reading.counts_messages(true));
}

#[test]
fn only_the_second_pass_counts_the_messages_of_an_open_mailbox() {
  let reading = MailboxReading::new(false, false, true, true);
  assert!(!reading.counts_messages(false));
  assert!(reading.counts_messages(true));
  assert_eq!(reading.load(false, 3), RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Uncounted });
  assert_eq!(reading.load(true, 3), RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Counted(3) });
}

#[test]
fn an_empty_open_mailbox_is_not_counted() {
  let reading = MailboxReading::new(false, false, false, false);
  assert!(!reading.counts_messages(true));
  assert_eq!(reading.load(true, 0), RouteeMailboxLoad::Open { processing: false, depth: MailboxDepth::Empty });
}
