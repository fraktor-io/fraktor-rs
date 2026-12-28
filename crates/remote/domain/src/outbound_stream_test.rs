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

use super::{IdleAction, IdleAssociation, OutboundRestart, OutboundStreamEnd};
use crate::association_state::RemoteUidState;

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

#[test]
fn an_idle_association_stops_before_its_peer_is_quarantined() {
  let on_tick = |now, state| IdleAssociation::at(now, 100, state).on_tick(10, 50);
  let known = RemoteUidState::UidKnown;
  let times = [0, 100, 109, 110, 149, 150, u64::MAX];
  let (nothing, stop, quarantine) = (IdleAction::Nothing, IdleAction::StopStreams, IdleAction::Quarantine);
  assert_eq!(times.map(|now| on_tick(now, known)), [nothing, nothing, nothing, stop, stop, quarantine, quarantine]);
  assert_eq!(on_tick(150, RemoteUidState::UidQuarantined), stop);
  assert_eq!(on_tick(150, RemoteUidState::UidUnknown), quarantine);
}

#[test]
fn only_a_peer_without_uid_stops_after_an_ignored_quarantine() {
  let stops = |now, state| IdleAssociation::at(now, 100, state).stops_without_uid(50);
  assert!(stops(150, RemoteUidState::UidUnknown));
  assert!(!stops(149, RemoteUidState::UidUnknown));
  assert!(!stops(150, RemoteUidState::UidKnown));
  assert!(!stops(150, RemoteUidState::UidQuarantined));
}

#[test]
fn the_transport_keeps_an_association_with_a_known_peer() {
  let is_removable = |now, state| IdleAssociation::at(now, 100, state).is_removable(50);
  assert!(is_removable(150, RemoteUidState::UidUnknown));
  assert!(is_removable(150, RemoteUidState::UidQuarantined));
  assert!(!is_removable(149, RemoteUidState::UidQuarantined));
  assert!(!is_removable(u64::MAX, RemoteUidState::UidKnown));
}
