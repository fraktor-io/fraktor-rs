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

use super::{OutboundRestart, OutboundStreamEnd};

const ENDS: [OutboundStreamEnd; 6] = [
  OutboundStreamEnd::Completed,
  OutboundStreamEnd::TransportShutdown,
  OutboundStreamEnd::Terminated,
  OutboundStreamEnd::StoppedIdle,
  OutboundStreamEnd::StoppedQuarantined,
  OutboundStreamEnd::Failed,
];

#[test]
fn nothing_follows_the_end_of_a_closed_association() {
  for end in ENDS {
    assert_eq!(end.restart(true), OutboundRestart::Never);
    assert!(!end.quarantines(true, true));
  }
}

#[test]
fn only_a_failure_counts_as_a_restart() {
  let restarts = ENDS.map(|end| end.restart(false));
  let (never, lazy) = (OutboundRestart::Never, OutboundRestart::Lazy);
  assert_eq!(restarts, [lazy, never, never, lazy, lazy, OutboundRestart::Counted]);
}

#[test]
fn only_the_control_stream_quarantines() {
  assert_eq!(ENDS.map(|end| end.quarantines(true, false)), [false, false, false, true, false, true]);
  assert!(!ENDS.iter().any(|end| end.quarantines(false, false)));
}
