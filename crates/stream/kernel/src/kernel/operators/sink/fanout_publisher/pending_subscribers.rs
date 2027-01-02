// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Subscribers on their way to the stage (`pendingSubscribers`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:194-246`).

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::reader::signal;
use crate::kernel::{
  boundary::{NoopSubscription, Subscriber, Subscription},
  error::{OneByOne, StreamError},
  sync::{Arc, LockCell},
};

/// The part of the publisher that the stage uses as well.
pub(super) struct PendingSubscribers<T> {
  state: LockCell<Pending<T>>,
}

enum Pending<T> {
  Open(DropOneByOne<Vec<Arc<dyn Subscriber<T>>>>),
  /// The publisher has shut down, with `None` after a completion.
  Shut(Option<StreamError>),
}

impl<T> PendingSubscribers<T> {
  pub(super) fn new() -> Self {
    Self { state: LockCell::new(Pending::Open(DropOneByOne(Vec::new()))) }
  }

  /// Keeps `subscriber` for the stage and returns `true`, or answers it when the publisher has shut down.
  pub(super) fn add(&self, subscriber: Arc<dyn Subscriber<T>>) -> bool {
    let refused = self.state.with(|state| match state {
      | Pending::Open(pending) => {
        pending.push(subscriber);
        None
      },
      | Pending::Shut(reason) => Some((subscriber, reason.clone())),
    });
    let Some((subscriber, reason)) = refused else {
      return true;
    };
    refuse(subscriber.as_ref(), reason);
    false
  }

  /// Hands the waiting subscribers over in the order in which they came (`takePendingSubscribers`).
  pub(super) fn take(&self) -> DropOneByOne<Vec<Arc<dyn Subscriber<T>>>> {
    self.state.with(|state| match state {
      | Pending::Open(pending) => mem::take(pending),
      | Pending::Shut(_) => DropOneByOne::default(),
    })
  }

  /// Answers every subscriber from now on with `reason`. Only the first call counts (`shutdown`).
  pub(super) fn shut_down(&self, reason: Option<StreamError>) {
    let shut = reason.clone();
    let waiting = self.state.with(|state| match state {
      | Pending::Open(pending) => {
        let waiting = mem::take(pending);
        *state = Pending::Shut(shut);
        waiting
      },
      | Pending::Shut(_) => DropOneByOne::default(),
    });
    for subscriber in OneByOne::new(waiting.into_inner().into_iter().rev()) {
      refuse(subscriber.as_ref(), reason.clone());
      StreamError::run_cleanup(move || subscriber);
    }
  }
}

/// Ends the stream of a subscriber that came too late; its own failure changes nothing (`reportSubscribeFailure`).
fn refuse<T>(subscriber: &dyn Subscriber<T>, reason: Option<StreamError>) {
  // The error that a subscriber returns is a value of the user, so its destructor stays in here as well.
  StreamError::run_cleanup(move || {
    let inert: Box<dyn Subscription> = Box::new(NoopSubscription);
    signal(|| subscriber.on_subscribe(Arc::from(inert))).and_then(|()| match reason {
      | Some(error) => signal(|| subscriber.on_error(error)),
      | None => signal(|| subscriber.on_complete()),
    })
  });
}
