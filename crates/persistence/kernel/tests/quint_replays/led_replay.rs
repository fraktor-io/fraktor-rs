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

//! A replay of a journal port that a driver leads, event by event.

use std::{
  collections::VecDeque,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_persistence_port::journal::{JournalError, JournalRecord, RecoveryCallback};

#[derive(Default)]
struct Steps {
  granted: usize,
  ended: bool,
  waker: Option<Waker>,
}

/// Leads one replay, which hands over no event and does not end before the lead says so.
#[derive(Clone, Default)]
pub(crate) struct ReplayLead(Arc<Mutex<Steps>>);

impl ReplayLead {
  pub(crate) fn hand_over_one(&self) {
    self.change(|steps| steps.granted += 1);
  }

  /// Ends the replay, also before its last event.
  pub(crate) fn end(&self) {
    self.change(|steps| steps.ended = true);
  }

  fn change(&self, change: impl FnOnce(&mut Steps)) {
    let waker = {
      let mut steps = self.0.lock().expect("steps");
      change(&mut steps);
      steps.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

/// Hands `records` over as its lead says, or all at once without one.
pub(crate) struct LedReplay {
  records: VecDeque<JournalRecord>,
  callback: RecoveryCallback,
  lead: Option<ReplayLead>,
}

impl LedReplay {
  pub(crate) fn new(records: VecDeque<JournalRecord>, callback: RecoveryCallback, lead: Option<ReplayLead>) -> Self {
    Self { records, callback, lead }
  }

  /// Returns whether the replay goes on with an event now, or has ended.
  fn poll_step(&self, context: &Context<'_>) -> Poll<bool> {
    let Some(ReplayLead(steps)) = &self.lead else {
      return Poll::Ready(!self.records.is_empty());
    };
    let mut steps = steps.lock().expect("steps");
    if steps.ended {
      return Poll::Ready(false);
    }
    if steps.granted == 0 {
      steps.waker = Some(context.waker().clone());
      return Poll::Pending;
    }
    steps.granted -= 1;
    Poll::Ready(true)
  }
}

impl Future for LedReplay {
  type Output = Result<(), JournalError>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    loop {
      match this.poll_step(context) {
        | Poll::Pending => return Poll::Pending,
        | Poll::Ready(false) => return Poll::Ready(Ok(())),
        | Poll::Ready(true) => {
          let record = this.records.pop_front().expect("an event that the lead hands over");
          if let Err(error) = (this.callback)(record) {
            return Poll::Ready(Err(error));
          }
        },
      }
    }
  }
}
