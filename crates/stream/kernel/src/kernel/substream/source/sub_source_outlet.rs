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

//! Parent-side outlet feeding a [`SubSource`] (`SubSourceOutlet`, `GraphStage.scala:1771-1868`).
use super::{sub_source::Feed, SubSource, SubSourceOutletHandler};
use crate::kernel::{
  buffer::release,
  error::StreamError,
  io::IllegalArgumentError,
  stage::{
    callback::{AsyncCallback, CallbackHandler, SubstreamPort},
    StageContext, StageLogic,
  },
  substream::sink::SubSinkCommand,
  sync::{Arc, LockCell},
};
use alloc::{borrow::Cow, boxed::Box, format};
use core::{mem, time::Duration};
#[derive(Default)]
struct Flags {
  available: bool,
  closed: bool,
}

/// Outlet of a parent stage through which it pushes elements into a [`SubSource`].
///
/// Demand and cancellation from the materialized source reach the handler only while the outlet
/// is open: a command still queued when the outlet closes is dropped. When the parent stage
/// stops, an outlet it left open fails its source with the stage's failure, or completes it.
pub struct SubSourceOutlet<T> {
  flags: Arc<LockCell<Flags>>,
  pub(in crate::kernel::substream) feed: Feed<T>,
}
impl<T> Clone for SubSourceOutlet<T> {
  fn clone(&self) -> Self {
    Self { flags: self.flags.clone(), feed: self.feed.clone() }
  }
}
impl<T: Send + 'static> SubSourceOutlet<T> {
  /// Creates an outlet of the running stage of `cx` whose demand runs `handler`.
  ///
  /// The errors of its source carry `name`.
  ///
  /// The stage releases `handler` after the outlet has closed, not only when the stage stops.
  pub fn new(
    cx: &mut StageContext<'_>,
    name: impl Into<Cow<'static, str>>,
    handler: impl SubSourceOutletHandler<T> + 'static,
  ) -> Self {
    let (dispatch, port) = Self::wire(name.into(), handler);
    cx.substream(dispatch, port)
  }

  /// Creates an outlet while its stage is materialized (`new SubSourceOutlet` in the constructor of the logic,
  /// `SourceSink.scala:58`). The materialized value can hold its source. A command that comes before the stage starts
  /// waits for the start.
  pub(crate) fn before_start(
    logic: &mut StageLogic,
    name: impl Into<Cow<'static, str>>,
    handler: impl SubSourceOutletHandler<T> + 'static,
  ) -> Self {
    let (dispatch, port) = Self::wire(name.into(), handler);
    logic.substream(dispatch, port)
  }

  /// Returns what runs the commands of the source, and what makes the outlet from the callback of that.
  fn wire(
    name: Cow<'static, str>,
    mut handler: impl SubSourceOutletHandler<T> + 'static,
  ) -> (CallbackHandler<SubSinkCommand>, impl FnOnce(AsyncCallback<SubSinkCommand>) -> Self) {
    let slot = Arc::new(LockCell::new(None::<Self>));
    let shared = slot.clone();
    let dispatch = move |cx: &mut StageContext<'_>, command: SubSinkCommand| {
      let Some(outlet) = shared.with(|slot| slot.clone()) else {
        return Ok(());
      };
      let open = outlet.flags.with(|flags| {
        if flags.closed {
          return false;
        }
        match &command {
          | SubSinkCommand::RequestOne => flags.available = true,
          | SubSinkCommand::Cancel(_) => *flags = Flags { available: false, closed: true },
        }
        true
      });
      let outcome = match command {
        | _ if !open => Ok(()),
        | SubSinkCommand::RequestOne => handler.on_pull(cx, &outlet),
        | SubSinkCommand::Cancel(cause) => handler.on_downstream_finish(cx, &outlet, cause),
      };
      if outlet.is_closed() {
        cx.release_closed_substreams();
      }
      outcome
    };
    let port = move |callback| {
      let outlet = Self { flags: Arc::new(LockCell::new(Flags::default())), feed: Feed::new(name, callback) };
      slot.with(|slot| *slot = Some(outlet.clone()));
      outlet
    };
    (Box::new(dispatch), port)
  }

  /// Returns the source this outlet feeds; materialize it once.
  #[must_use]
  pub fn source(&self) -> SubSource<T> {
    SubSource::fed_by(self.feed.clone())
  }

  /// Returns `true` when the source requested an element not yet pushed.
  #[must_use]
  pub fn is_available(&self) -> bool {
    self.flags.with(|flags| flags.available)
  }

  /// Returns `true` once the outlet completed, failed, timed out or was cancelled.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.flags.with(|flags| flags.closed)
  }

  /// Pushes `element` into the source.
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`] when the source has not requested an element.
  pub fn push(&self, element: T) -> Result<(), StreamError> {
    let demanded = self.flags.with(|flags| mem::take(&mut flags.available));
    if !demanded {
      release(element);
      return Err(StreamError::from_error(IllegalArgumentError::new(format!(
        "Cannot push port (SubSourceOutlet({})) twice, or before it being pulled",
        self.feed.name()
      ))));
    }
    self.feed.push_substream(element)
  }

  /// Completes the source.
  pub fn complete(&self) {
    self.close();
    self.feed.terminate(None);
  }

  /// Fails the source with `error`.
  pub fn fail(&self, error: StreamError) {
    self.close();
    self.feed.terminate(Some(error));
  }

  /// Closes the outlet when its source was not materialized within `after`; a later
  /// materialization fails with [`SubscriptionTimeoutError`](crate::kernel::error::SubscriptionTimeoutError),
  /// whose message has the name of the outlet and the timeout as
  /// [`TimeoutLength`](fraktor_stream_domain::substream::TimeoutLength) writes it.
  pub fn timeout(&self, after: Duration) {
    if self.feed.timeout(after) {
      self.close();
    }
  }

  fn close(&self) {
    self.flags.with(|flags| *flags = Flags { available: false, closed: true });
  }
}
impl<T: Send + 'static> SubstreamPort for SubSourceOutlet<T> {
  fn is_closed(&self) -> bool {
    Self::is_closed(self)
  }

  fn close_with_stage(&self, failure: Option<&StreamError>) {
    match failure {
      | Some(error) => self.fail(error.clone()),
      | None => self.complete(),
    }
  }
}
