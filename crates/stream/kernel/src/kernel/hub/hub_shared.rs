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

//! What a hub shares with the sources that it materialized (`HubState`, `Hub.scala:571-574,1137-1140`).

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use portable_atomic::{AtomicU64, Ordering};

use super::hub_consumer::HubConsumer;
use crate::kernel::{
  error::StreamError,
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

/// Whether the hub takes registrations.
///
/// The buffer is reachable only from an open hub and from the consumers that it registered, so the
/// elements go with the last of them, also when a materialized source is kept or is an element.
enum HubState<B, C> {
  Open { registrations: DropOneByOne<Vec<HubConsumer<C>>>, buffer: Arc<B> },
  Closed(Option<StreamError>),
}

/// The callback of the hub once it has started, or who waits for it (`callbackPromise`).
enum HubStart<H> {
  Waiting(DropOneByOne<Vec<AsyncCallback<AsyncCallback<H>>>>),
  Started(AsyncCallback<H>),
}

/// The consumers read `B`, are told `C`, and tell the hub `H`.
pub(super) struct HubShared<B, C, H> {
  state: LockCell<HubState<B, C>>,
  start: LockCell<HubStart<H>>,
  next_id: AtomicU64,
}

impl<B, C, H: Send + 'static> HubShared<B, C, H> {
  pub(super) fn new(buffer: Arc<B>) -> Self {
    Self {
      state: LockCell::new(HubState::Open { registrations: DropOneByOne(Vec::new()), buffer }),
      start: LockCell::new(HubStart::Waiting(DropOneByOne(Vec::new()))),
      next_id: AtomicU64::new(0),
    }
  }

  pub(super) fn next_id(&self) -> u64 {
    self.next_id.fetch_add(1, Ordering::Relaxed)
  }

  /// Adds `consumer` to the registrations and returns the buffer that it will read, or how the hub
  /// has ended.
  pub(super) fn register(&self, consumer: HubConsumer<C>) -> Result<Arc<B>, Option<StreamError>> {
    let mut consumer = Some(consumer);
    self.state.with(|state| match state {
      | HubState::Open { registrations, buffer } => {
        registrations.extend(consumer.take());
        Ok(buffer.clone())
      },
      | HubState::Closed(failure) => Err(failure.clone()),
    })
  }

  /// Takes the waiting registrations, the latest one first.
  pub(super) fn take_registrations(&self) -> impl Iterator<Item = HubConsumer<C>> {
    let taken = self.state.with(|state| match state {
      | HubState::Open { registrations, .. } => mem::take(&mut **registrations),
      | HubState::Closed(_) => Vec::new(),
    });
    taken.into_iter().rev()
  }

  /// Closes the hub with `failure` unless it is closed, and returns the registrations that waited
  /// and how the hub has ended.
  pub(super) fn close(&self, failure: Option<StreamError>) -> (Vec<HubConsumer<C>>, Option<StreamError>) {
    let mut closed = Some(HubState::Closed(failure));
    let (before, end) = self.state.with(|state| {
      let before = match state {
        | HubState::Open { .. } => closed.take().map(|closed| mem::replace(state, closed)),
        | HubState::Closed(_) => None,
      };
      let end = match state {
        | HubState::Closed(failure) => failure.clone(),
        | HubState::Open { .. } => None,
      };
      (before, end)
    });
    let registrations = match before {
      | Some(HubState::Open { registrations, .. }) => registrations.into_inner(),
      | _ => Vec::new(),
    };
    (registrations, end)
  }

  /// Hands the callback of the started hub to everyone who waits for it.
  pub(super) fn started(&self, hub: &AsyncCallback<H>) {
    let before = self.start.with(|start| mem::replace(start, HubStart::Started(hub.clone())));
    if let HubStart::Waiting(waiting) = before {
      for on_ready in waiting {
        on_ready.invoke(hub.clone());
      }
    }
  }

  /// Sends `event` to the hub, which has started.
  pub(super) fn tell_hub(&self, event: H) {
    let hub = self.start.with(|start| match start {
      | HubStart::Started(hub) => Some(hub.clone()),
      | HubStart::Waiting(_) => None,
    });
    if let Some(hub) = hub {
      hub.invoke(event);
    }
  }

  /// Invokes `on_ready` with the callback of the hub as soon as the hub has started.
  pub(super) fn when_started(&self, on_ready: AsyncCallback<AsyncCallback<H>>) {
    let mut on_ready = Some(on_ready);
    let hub = self.start.with(|start| match start {
      | HubStart::Waiting(waiting) => {
        waiting.extend(on_ready.take());
        None
      },
      | HubStart::Started(hub) => Some(hub.clone()),
    });
    if let (Some(hub), Some(on_ready)) = (hub, on_ready) {
      on_ready.invoke(hub);
    }
  }
}
