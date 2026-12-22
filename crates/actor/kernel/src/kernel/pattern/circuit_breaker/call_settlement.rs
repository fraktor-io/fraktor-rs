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

//! The race between a call's body and its call timeout.

use core::task::Waker;

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::{LockCell, SpinLockFactory};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Settled {
  Pending,
  ByBody,
  ByTimeout,
}

struct SettlementState {
  settled: Settled,
  waker: Option<Waker>,
}

/// The one completion of a call with a call timeout: the body and the timer
/// race for it, as Pekko's `Promise.trySuccess`/`tryFailure` do
/// (`CircuitBreaker.scala:823-853`).
pub(crate) struct CallSettlement {
  state: LockCell<SettlementState>,
}

impl CallSettlement {
  pub(crate) fn new() -> Self {
    Self {
      state: LockCell::new(
        SpinLockFactory.new_lock(),
        "CircuitBreaker::call_settlement",
        SettlementState { settled: Settled::Pending, waker: None },
      ),
    }
  }

  /// Settles the call by its body. Returns `false` when the timer settled it first.
  pub(crate) fn settle_by_body(&self) -> bool {
    self.state.with(|state| {
      if state.settled == Settled::Pending {
        state.settled = Settled::ByBody;
        true
      } else {
        false
      }
    })
  }

  /// Settles the call by its timer. Returns `false` when the body settled it
  /// first. The poll that waits keeps waiting until the timer takes its
  /// waker with [`take_waker`](Self::take_waker).
  pub(crate) fn settle_by_timeout(&self) -> bool {
    self.state.with(|state| {
      if state.settled == Settled::Pending {
        state.settled = Settled::ByTimeout;
        true
      } else {
        false
      }
    })
  }

  /// Takes the waker of the poll that waits, for the caller to wake or drop
  /// outside the lock.
  pub(crate) fn take_waker(&self) -> Option<Waker> {
    self.state.with(|state| state.waker.take())
  }

  /// Returns whether the timer settled the call.
  pub(crate) fn timed_out(&self) -> bool {
    self.state.with(|state| state.settled == Settled::ByTimeout)
  }

  /// Keeps `waker` for the timer to wake. Returns `false`, keeping nothing,
  /// when the timer settled the call already.
  pub(crate) fn wait(&self, waker: &Waker) -> bool {
    let waker = waker.clone();
    let replaced = self.state.with(|state| {
      if state.settled == Settled::ByTimeout {
        return Err(waker);
      }
      Ok(state.waker.replace(waker))
    });
    match replaced {
      | Ok(previous) => {
        drop(previous);
        true
      },
      | Err(unused) => {
        drop(unused);
        false
      },
    }
  }
}
