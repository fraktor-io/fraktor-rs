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

use super::{
  unwrap::{TlsUnwrapHandshake, TlsUnwrapStatus},
  RecordHeader, TlsDrainState, TlsFlushStep, TlsFlushWrap, TlsPhase, TlsTransportInput,
};

const DRAINING: TlsDrainState =
  TlsDrainState { output_cancelled: true, cancel_ignored: false, session_established: true, plaintext_waits: true };

#[test]
fn accepted_plaintext_drains_only_behind_an_obeyed_cancel_of_an_established_session() {
  assert!(DRAINING.drains_accepted());
  for state in [
    TlsDrainState { output_cancelled: false, ..DRAINING },
    TlsDrainState { cancel_ignored: true, ..DRAINING },
    TlsDrainState { session_established: false, ..DRAINING },
    TlsDrainState { plaintext_waits: false, ..DRAINING },
  ] {
    assert!(!state.drains_accepted(), "{state:?}");
  }
}

#[test]
fn a_flush_wraps_only_on_demand_and_completes_first() {
  assert_eq!(TlsFlushStep::next(false, false, true, true), TlsFlushStep::Wrap);
  assert_eq!(TlsFlushStep::next(false, false, true, false), TlsFlushStep::Wait);
  assert_eq!(TlsFlushStep::next(false, false, false, true), TlsFlushStep::Wait);
  assert_eq!(TlsFlushStep::next(true, false, true, true), TlsFlushStep::Complete);
  assert_eq!(TlsFlushStep::next(false, true, true, true), TlsFlushStep::Complete);
}

#[test]
fn only_a_closed_wrap_ends_the_flush() {
  assert_eq!(TlsFlushWrap::judge(true, true, true, false), TlsFlushWrap::Complete);
  assert_eq!(TlsFlushWrap::judge(true, false, true, false), TlsFlushWrap::AwaitClose);
  assert_eq!(TlsFlushWrap::judge(false, true, true, true), TlsFlushWrap::Continue);
  assert_eq!(TlsFlushWrap::judge(false, true, false, false), TlsFlushWrap::Continue);
  assert_eq!(TlsFlushWrap::judge(false, true, false, true), TlsFlushWrap::Stuck);
}

const PHASES: [TlsPhase; 7] = [
  TlsPhase::Bidirectional,
  TlsPhase::FlushingOutbound,
  TlsPhase::AwaitingClose,
  TlsPhase::OutboundClosed,
  TlsPhase::InboundClosed,
  TlsPhase::TransportOutputCancelled,
  TlsPhase::Completed,
];

#[test]
fn only_a_flush_or_a_closed_outbound_side_with_a_close_notify_owes_a_flush() {
  assert_eq!(PHASES.map(|phase| phase.owes_flush(true)), [false, true, false, true, false, false, false]);
  assert_eq!(PHASES.map(|phase| phase.owes_flush(false)), [false, true, false, false, false, false, false]);
}

#[test]
fn records_wait_for_demand_except_behind_the_flush() {
  let reads = |owed, transport, plaintext| PHASES.map(|phase| phase.reads_records(owed, transport, plaintext));
  assert_eq!(reads(false, false, true), [true, false, true, true, true, true, true]);
  assert_eq!(reads(true, false, true), [true, false, true, false, true, true, true]);
  assert_eq!(reads(true, true, true), [true, false, true, true, true, true, true]);
  assert_eq!(reads(true, true, false), [false, false, true, false, false, false, false]);
}

#[test]
fn a_complete_record_keeps_the_end_of_the_transport_input_waiting() {
  let input = |holds_bytes, incomplete| TlsTransportInput { ended: true, holds_bytes, incomplete };
  let ends = |input, drains| PHASES.map(|phase| phase.ends_inbound(input, drains));
  for depleted in [input(false, false), input(true, true)] {
    assert_eq!(ends(depleted, false), [true, false, false, true, true, false, false]);
    assert_eq!(ends(depleted, true), [true, false, false, true, false, false, false]);
    assert_eq!(ends(TlsTransportInput { ended: false, ..depleted }, false), [false; 7]);
  }
  assert_eq!(ends(input(true, false), false), [false; 7]);
}

#[test]
fn a_flush_and_a_drain_wrap_in_their_own_turn() {
  let own_turn = |owed, drains| PHASES.map(|phase| phase.wraps_in_own_turn(owed, drains));
  assert_eq!(own_turn(false, false), [false, true, false, false, false, false, false]);
  assert_eq!(own_turn(true, false), [false, true, false, true, false, false, false]);
  assert_eq!(own_turn(false, true), [false, true, false, false, true, false, false]);
  assert_eq!(own_turn(true, true), [false, true, false, true, true, false, false]);
}

#[test]
fn the_wait_for_the_peer_discards_plaintext() {
  assert_eq!(PHASES.map(|phase| phase.delivers_plaintext(false)), [true, true, false, true, true, true, true]);
  assert_eq!(PHASES.map(|phase| phase.delivers_plaintext(true)), [false; 7]);
}

#[test]
fn a_plaintext_cancel_flushes_unless_it_is_ignored_or_drains() {
  let after = |phase: TlsPhase, transport| {
    [(false, false), (true, false), (false, true), (true, true)]
      .map(|(ignored, drains)| phase.after_plaintext_cancel(ignored, drains, transport))
  };
  for transport in [false, true] {
    let [flushes, others @ ..] = after(TlsPhase::Bidirectional, transport);
    assert_eq!(flushes, TlsPhase::FlushingOutbound);
    assert_eq!(others, [TlsPhase::InboundClosed; 3]);
    assert_eq!(after(TlsPhase::OutboundClosed, transport), [TlsPhase::FlushingOutbound; 4]);
    for phase in
      [TlsPhase::FlushingOutbound, TlsPhase::InboundClosed, TlsPhase::TransportOutputCancelled, TlsPhase::Completed]
    {
      assert_eq!(after(phase, transport), [phase; 4]);
    }
  }
  assert_eq!(after(TlsPhase::AwaitingClose, false), [TlsPhase::AwaitingClose; 4]);
  assert_eq!(after(TlsPhase::AwaitingClose, true), [TlsPhase::Completed; 4]);
}

#[test]
fn a_transport_cancel_keeps_only_a_wait_with_an_open_plaintext_output() {
  for phase in PHASES {
    let (open, cancelled) = match phase {
      | TlsPhase::AwaitingClose => (TlsPhase::AwaitingClose, TlsPhase::TransportOutputCancelled),
      | TlsPhase::Completed => (TlsPhase::Completed, TlsPhase::Completed),
      | _ => (TlsPhase::TransportOutputCancelled, TlsPhase::TransportOutputCancelled),
    };
    assert_eq!(phase.after_transport_cancel(false), open, "{phase:?}");
    assert_eq!(phase.after_transport_cancel(true), cancelled, "{phase:?}");
  }
}

#[test]
fn a_record_is_complete_with_its_last_byte_or_when_the_engine_refuses_its_header() {
  let header = RecordHeader { content_type: 23, major_version: 3, fragment_length: 5 };
  assert!(!header.is_complete_in(9));
  assert!(header.is_complete_in(10));
  assert!(RecordHeader { fragment_length: 0, ..header }.is_complete_in(5));
  assert!(!RecordHeader { fragment_length: 18_432, ..header }.is_complete_in(18_436));
  for refused in [
    RecordHeader { major_version: 1, ..header },
    RecordHeader { content_type: 19, ..header },
    RecordHeader { content_type: 24, ..header },
    RecordHeader { fragment_length: 18_433, ..header },
  ] {
    assert!(refused.is_complete_in(5), "{refused:?}");
  }
}

const HANDSHAKES: [TlsUnwrapHandshake; 5] = [
  TlsUnwrapHandshake::NotHandshaking,
  TlsUnwrapHandshake::Finished,
  TlsUnwrapHandshake::NeedWrap,
  TlsUnwrapHandshake::NeedUnwrap,
  TlsUnwrapHandshake::NeedTask,
];

#[test]
fn held_bytes_start_with_a_record_when_its_header_and_its_last_byte_are_there() {
  assert!(!RecordHeader::is_complete_at_start_of(&[]));
  assert!(!RecordHeader::is_complete_at_start_of(&[0, 0, 0, 0]));
  assert!(RecordHeader::is_complete_at_start_of(&[23, 3, 3, 0, 1, 9]));
  assert!(!RecordHeader::is_complete_at_start_of(&[23, 3, 3, 0, 2, 9]));
  assert!(!RecordHeader::is_complete_at_start_of(&[23, 3, 3, 1, 0, 9]));
  assert!(RecordHeader::is_complete_at_start_of(&[1, 3, 3, 1, 0]));
}

#[test]
fn only_an_ok_that_goes_on_unwrapping_looks_at_the_unread_bytes() {
  let leaves = |status: TlsUnwrapStatus, unread: &[u8]| {
    HANDSHAKES.map(|handshake| status.leaves_incomplete_record(handshake, unread))
  };
  let (partial, complete) = (&[23, 3, 3, 0, 1][..], &[23, 3, 3, 0, 1, 9][..]);
  assert_eq!(leaves(TlsUnwrapStatus::Ok, partial), [true, false, false, true, true]);
  assert_eq!(leaves(TlsUnwrapStatus::Ok, complete), [false; 5]);
  for unread in [partial, complete] {
    assert_eq!(leaves(TlsUnwrapStatus::BufferUnderflow, unread), [true; 5]);
    assert_eq!(leaves(TlsUnwrapStatus::BufferOverflow, unread), [false; 5]);
    assert_eq!(leaves(TlsUnwrapStatus::Closed, unread), [false; 5]);
  }
}
