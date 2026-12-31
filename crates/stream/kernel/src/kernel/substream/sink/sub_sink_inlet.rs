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

//! Parent-side inlet draining a [`SubSink`] (`SubSinkInlet`, `GraphStage.scala:1703-1769`).
use super::{SubSink, SubSinkInletHandler};
use crate::kernel::{
  error::StreamError,
  stage::{callback::SubstreamPort, StageContext},
  substream::SubstreamEvent,
  sync::{Arc, LockCell},
};
use alloc::{borrow::Cow, boxed::Box};
struct Flags<T> {
  element: Option<T>,
  pulled: bool,
  closed: bool,
}

/// Inlet of a parent stage through which it pulls elements from a [`SubSink`].
///
/// Elements and termination from the materialized sink reach the handler only while the inlet
/// is open. When the parent stage stops, an inlet it left open cancels its sink with the stage's
/// failure as the cause.
pub struct SubSinkInlet<T> {
  flags: Arc<LockCell<Flags<T>>>,
  sink: SubSink<T>,
}
impl<T> Clone for SubSinkInlet<T> {
  fn clone(&self) -> Self {
    Self { flags: self.flags.clone(), sink: self.sink.clone() }
  }
}
impl<T: Send + 'static> SubSinkInlet<T> {
  /// Creates an inlet of the running stage of `cx` whose events run `handler`.
  ///
  /// The errors of its sink carry `name`.
  ///
  /// The stage releases `handler` after the inlet has closed, not only when the stage stops.
  pub fn new(
    cx: &mut StageContext<'_>,
    name: impl Into<Cow<'static, str>>,
    mut handler: impl SubSinkInletHandler<T> + 'static,
  ) -> Self {
    let name = name.into();
    let slot = Arc::new(LockCell::new(None::<Self>));
    let shared = slot.clone();
    let dispatch = move |cx: &mut StageContext<'_>, event: SubstreamEvent<T>| {
      let Some(inlet) = shared.with(|slot| slot.clone()) else {
        return Ok(());
      };
      let delivered = inlet.flags.with(|flags| {
        if flags.closed {
          return Err(event);
        }
        match event {
          | SubstreamEvent::Element(element) => {
            flags.pulled = false;
            flags.element = Some(element);
            Ok(None)
          },
          | SubstreamEvent::Complete => {
            flags.closed = true;
            Ok(Some(None))
          },
          | SubstreamEvent::Fail(error) => {
            flags.closed = true;
            Ok(Some(Some(error)))
          },
        }
      });
      let outcome = match delivered {
        | Err(dropped) => {
          StreamError::run_cleanup(move || dropped);
          Ok(())
        },
        | Ok(None) => handler.on_push(cx, &inlet),
        | Ok(Some(None)) => handler.on_upstream_finish(cx, &inlet),
        | Ok(Some(Some(error))) => handler.on_upstream_failure(cx, &inlet, error),
      };
      if inlet.is_closed() {
        cx.release_closed_substreams();
      }
      outcome
    };
    cx.substream(Box::new(dispatch), |callback| {
      let flags = Flags { element: None, pulled: false, closed: false };
      let inlet = Self { flags: Arc::new(LockCell::new(flags)), sink: SubSink::new(name, callback) };
      slot.with(|slot| *slot = Some(inlet.clone()));
      inlet
    })
  }

  /// Returns the sink this inlet drains; materialize it once.
  #[must_use]
  pub fn sink(&self) -> SubSink<T> {
    self.sink.clone()
  }

  /// Returns `true` when an element arrived and was not grabbed yet.
  #[must_use]
  pub fn is_available(&self) -> bool {
    self.flags.with(|flags| flags.element.is_some())
  }

  /// Returns `true` once the inlet was cancelled or its sink terminated.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.flags.with(|flags| flags.closed)
  }

  /// Returns `true` while a pull waits for its element.
  #[must_use]
  pub fn has_been_pulled(&self) -> bool {
    self.flags.with(|flags| flags.pulled && !flags.closed)
  }

  /// Takes the element that arrived.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when no element is available.
  pub fn grab(&self) -> Result<T, StreamError> {
    self.flags.with(|flags| flags.element.take()).ok_or_else(|| StreamError::from_message("no element to grab"))
  }

  /// Requests one element from the sink; before materialization the request waits for it.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when the inlet is closed or already pulled.
  pub fn pull(&self) -> Result<(), StreamError> {
    let accepted = self.flags.with(|flags| {
      let accepted = !flags.pulled && !flags.closed;
      flags.pulled |= accepted;
      accepted
    });
    if !accepted {
      return Err(StreamError::from_message("cannot pull a closed or already pulled substream inlet"));
    }
    self.sink.pull_substream()
  }

  /// Cancels the sink with `cause`; before materialization the cancellation overrides a
  /// pending pull.
  pub fn cancel(&self, cause: Option<StreamError>) {
    self.flags.with(|flags| flags.closed = true);
    self.sink.cancel_substream(cause);
  }
}
impl<T: Send + 'static> SubstreamPort for SubSinkInlet<T> {
  fn is_closed(&self) -> bool {
    Self::is_closed(self)
  }

  fn close_with_stage(&self, failure: Option<&StreamError>) {
    self.cancel(failure.cloned());
  }
}
