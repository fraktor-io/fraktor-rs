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

use super::super::RemotingTerminatorAction::{CompleteHook, NotifyDaemon, RegisterHook, ShutDownTransport, Unhandled};
use super::super::RemotingTerminatorEvent::{
  DaemonDone, InternalsReceived, Other, TerminationRequested, TransportDone, TransportFailed,
};
use super::RemotingTerminatorPhase::{self, Finished, Idle, Uninitialized, WaitDaemonShutdown, WaitTransportShutdown};

const PHASES: [RemotingTerminatorPhase; 5] = [Uninitialized, Idle, WaitDaemonShutdown, WaitTransportShutdown, Finished];

#[test]
fn each_phase_answers_its_own_event_and_no_other() {
  let handled = [
    (Uninitialized, InternalsReceived, Idle, RegisterHook),
    (Idle, TerminationRequested, WaitDaemonShutdown, NotifyDaemon),
    (WaitDaemonShutdown, DaemonDone, WaitTransportShutdown, ShutDownTransport),
    (WaitTransportShutdown, TransportDone, Finished, CompleteHook { failed: false }),
    (WaitTransportShutdown, TransportFailed, Finished, CompleteHook { failed: true }),
  ];
  for phase in PHASES {
    for event in [InternalsReceived, TerminationRequested, DaemonDone, TransportDone, TransportFailed, Other] {
      let expected = handled
        .iter()
        .find(|(from, on, ..)| (*from, *on) == (phase, event))
        .map_or((phase, Unhandled), |(.., next, action)| (*next, *action));
      assert_eq!(phase.transition(event), expected, "{phase} on {event:?}");
    }
  }
}
