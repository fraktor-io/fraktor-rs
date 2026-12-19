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

//! The control messages a test sends to a state machine it drives.

use alloc::string::String;
use core::mem;
use core::time::Duration;

use portable_atomic::AtomicBool;
use portable_atomic::Ordering;

use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::test_support::fsm::FsmDataSlot;
use crate::kernel::actor::test_support::fsm::FsmTimerKind;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell};

/// One instruction from a test to the machine it watches, delivered in
/// mailbox order like any other message.
///
/// Mirrors the calls `org.apache.pekko.testkit.TestFSMRef` makes on the
/// actor it wraps (`setState`, the timer starters, `cancelTimer`): the
/// port cannot hand out the actor, so each call travels as a message and
/// the machine itself carries it out in `receive`. The numbered variants
/// carry the sequence number the test assigned when it sent them; the
/// machine reports the highest number it has processed through its
/// [`FsmHandle`](crate::kernel::actor::test_support::fsm::FsmHandle), which is
/// how a test waits until everything it sent has taken effect. The
/// firing mark carries no number and never advances it.
pub enum FsmControl<S, D> {
  /// Moves the machine as `setState` does: a `None` element keeps the
  /// current value, and `timeout` arms the state timer.
  ///
  /// The data travels behind a lock because a message is read through a
  /// shared reference while the machine needs the value itself; the
  /// machine takes it out, so a second reading finds nothing and keeps
  /// the current data.
  SetState {
    /// The sequence number the test assigned to this message.
    sequence: u64,
    /// The state to move to, or `None` to keep the current state.
    state: Option<S>,
    /// The data to replace the current data with, in its single-use slot,
    /// or `None` to keep the current data.
    data: Option<FsmDataSlot<D>>,
    /// The state timeout to arm, or `None` to arm none.
    timeout: Option<Duration>,
  },
  /// Starts a named timer, replacing any timer of the same name.
  StartTimer {
    /// The sequence number the test assigned to this message.
    sequence: u64,
    /// The name the timer is started under; the empty string is a name
    /// like any other.
    name: String,
    /// How the timer repeats after it fires.
    kind: FsmTimerKind,
    /// The message the machine receives when the timer fires.
    message: Message,
    /// How long after the start, and between firings, the timer waits.
    delay: Duration,
  },
  /// Cancels a named timer; cancelling a name that is not started does
  /// nothing.
  CancelTimer {
    /// The sequence number the test assigned to this message.
    sequence: u64,
    /// The name of the timer to cancel.
    name: String,
  },
  /// Does nothing; a test sends it last and waits until its number has
  /// been processed, which proves everything sent before it has been.
  Sentinel {
    /// The sequence number the test assigned to this message.
    sequence: u64,
  },
  /// Reports that a named timer reached its deadline. The machine
  /// delivers the timer's message only when `generation` is still the
  /// generation of the timer of that name in its table; a mark for a
  /// cancelled or replaced timer is dropped.
  TimerMark {
    /// The name of the timer that fired.
    name: String,
    /// The generation the timer was started with.
    generation: u64,
  },
}

/// The acknowledgement one synchronous `set_state` call waits for: the
/// machine records that it has taken this message, in mailbox order,
/// and does nothing else, so everything sent before it has been
/// processed when the flag reads set. Each call makes its own flag, so
/// an acknowledgement that arrives after its call gave up waiting can
/// never stand in for a later call.
pub(crate) struct FsmSyncProbe {
  ack: Arc<AtomicBool>,
}

impl FsmSyncProbe {
  pub(crate) fn new(ack: Arc<AtomicBool>) -> Self {
    Self { ack }
  }

  pub(crate) fn acknowledge(&self) {
    self.ack.store(true, Ordering::Release);
  }
}

/// What one synchronous `set_state` request leaves for its own caller:
/// nothing while the machine has not carried the request out, the
/// over-limit timeout it alone is told about once the move and the
/// timer flush have succeeded, or the failure to register the
/// destination's default timeout once the move has been made, which
/// the caller alone is told about instead of a processed result.
#[derive(Clone)]
pub(crate) enum SyncSetStateReply {
  Unprocessed,
  Processed(Option<Duration>),
  Failed(String),
  /// The request carried a stop reason and the machine carried it out.
  Stopped,
}

/// One synchronous `set_state` request, carried to the machine by a
/// direct receive instead of through its mailbox: it is not a public
/// control, it carries no sequence number, and its reply slot belongs
/// to this one call.
pub(crate) struct SyncSetState<S, D> {
  pub(crate) state: Option<S>,
  pub(crate) data: Option<Arc<LockCell<Option<D>>>>,
  pub(crate) timeout: Option<Duration>,
  pub(crate) stop_reason: Option<FsmStopReason>,
  pub(crate) reply: Arc<LockCell<SyncSetStateReply>>,
}

impl<S, D> SyncSetState<S, D> {
  /// Records `reply` as the answer of this request. The answer it
  /// replaces is dropped after the slot's lock is released.
  pub(crate) fn answer(&self, reply: SyncSetStateReply) {
    let replaced = self.reply.with(|slot| mem::replace(slot, reply));
    drop(replaced);
  }
}
