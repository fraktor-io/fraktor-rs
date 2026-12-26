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

use super::{TlsDrainState, TlsFlushStep, TlsFlushWrap};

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
