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

//! The upstream end of an [`AsyncTimeProbe`](super::AsyncTimeProbe): a `Source(elements)`, a
//! `TestPublisher.Probe` behind the input boundary of its island, or both in a `concat`.
//!
//! Ported from Pekko `stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala`
//! (`BatchingActorInputBoundary`) and
//! `stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala` (`PublisherProbeSubscription`).

use std::{
  collections::VecDeque,
  iter, mem,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_stream_kernel::kernel::{
  boundary::{BatchingActorInputBoundary, Subscription},
  error::StreamError,
  shape::OutletId,
  stage::{OutHandler, StageContext, StageLogic},
  sync::Arc as KernelArc,
};

use crate::testkit::PublisherEvent;

const OUT: OutletId = OutletId::new(0);
const NO_PUBLISHER: &str = "the upstream end is a list and has no publisher probe";

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What the subscription has signalled to the publisher probe and no call has taken
/// (`PublisherProbeSubscription`, `StreamTestKit.scala:1110-1124`).
#[derive(Clone, Default)]
struct PublisherEvents(Arc<Mutex<VecDeque<PublisherEvent>>>);

impl Subscription for PublisherEvents {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    lock(&self.0).push_back(PublisherEvent::RequestMore(n));
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    lock(&self.0).push_back(PublisherEvent::CancelSubscription);
    Ok(())
  }
}

/// The elements of the publisher probe on their way to the first operator.
struct PublisherInput<S> {
  boundary: BatchingActorInputBoundary<S>,
  /// Whether a `Detacher` takes each element ahead of demand, as at the inlets of `concat`
  /// (`GraphStages.scala:89-127,538-548`).
  detached: bool,
  held: DropOneByOne<Option<S>>,
}

impl<S> PublisherInput<S> {
  fn hold(&mut self) {
    if self.detached && self.held.is_none() {
      *self.held = self.boundary.dequeue();
    }
  }

  fn next(&mut self) -> DropOneByOne<Option<S>> {
    if !self.detached {
      return DropOneByOne(self.boundary.dequeue());
    }
    let element = DropOneByOne(self.held.take());
    self.hold();
    element
  }

  fn is_exhausted(&self) -> bool {
    let budget = self.boundary.budget();
    budget.upstream_completed && budget.buffered == 0 && self.held.is_none()
  }
}

enum UpstreamStep<S> {
  /// An element, and whether the completion comes with it.
  Push(S, bool),
  Fail(StreamError),
  Complete,
  Wait,
}

/// What the upstream end still has to send: first the list, then what the publisher probe sends.
struct Supply<S> {
  list: DropOneByOne<VecDeque<Result<S, StreamError>>>,
  publisher: Option<PublisherInput<S>>,
  cancelled: Option<Option<String>>,
}

impl<S> Supply<S> {
  /// The publisher completes the stream once the list is delivered (`Graph.scala:1439-1446`) and its
  /// own elements are (`ActorGraphInterpreter.scala:279-283,304-318`).
  fn next(&mut self, wanted: bool) -> UpstreamStep<S> {
    let item = if wanted {
      self.list.pop_front().or_else(|| self.publisher.as_mut()?.next().into_inner().map(Ok))
    } else {
      None
    };
    let exhausted = self.list.is_empty() && self.publisher.as_ref().is_none_or(PublisherInput::is_exhausted);
    match item {
      | Some(Ok(element)) => UpstreamStep::Push(element, exhausted),
      | Some(Err(error)) => UpstreamStep::Fail(error),
      | None if exhausted => UpstreamStep::Complete,
      | None => UpstreamStep::Wait,
    }
  }

  /// Takes what will not be sent any more, for a drop behind the lock.
  fn clear(&mut self) -> DropOneByOne<Vec<Result<S, StreamError>>> {
    let mut rest = DropOneByOne(Vec::from(mem::take(&mut *self.list)));
    if let Some(publisher) = &mut self.publisher {
      publisher.boundary.receive_complete();
      rest.extend(iter::from_fn(|| publisher.next().into_inner()).map(Ok));
    }
    rest
  }
}

/// The side of the test and the side of the stage share one upstream end.
pub(crate) struct AsyncTimeUpstream<S> {
  supply: Arc<Mutex<Supply<S>>>,
  events: PublisherEvents,
}

impl<S> Clone for AsyncTimeUpstream<S> {
  fn clone(&self) -> Self {
    Self { supply: self.supply.clone(), events: self.events.clone() }
  }
}

impl<S: Send + 'static> AsyncTimeUpstream<S> {
  /// `Source(elements)`; an `Err` fails the source there.
  pub(crate) fn from_list(elements: Vec<Result<S, StreamError>>) -> Self {
    Self::new(elements, None)
  }

  /// `TestPublisher.probe` behind an input buffer of `buffer_size`.
  pub(crate) fn from_publisher(buffer_size: usize) -> Self {
    Self::new(Vec::new(), Some((buffer_size, false)))
  }

  /// `Source(elements) ++ TestPublisher.probe` with an input buffer of `buffer_size` at the publisher.
  pub(crate) fn from_list_then_publisher(elements: Vec<S>, buffer_size: usize) -> Self {
    Self::new(elements.into_iter().map(Ok).collect(), Some((buffer_size, true)))
  }

  fn new(elements: Vec<Result<S, StreamError>>, publisher: Option<(usize, bool)>) -> Self {
    let list = DropOneByOne(elements.into());
    let publisher = publisher.map(|(buffer_size, detached)| {
      let boundary = u32::try_from(buffer_size).ok().and_then(|size| BatchingActorInputBoundary::try_new(size).ok());
      let boundary =
        boundary.unwrap_or_else(|| panic!("the input buffer size must be a power of two, got {buffer_size}"));
      PublisherInput { boundary, detached, held: DropOneByOne::default() }
    });
    Self {
      supply: Arc::new(Mutex::new(Supply { list, publisher, cancelled: None })),
      events: PublisherEvents::default(),
    }
  }

  /// Returns the stage that sends into the connection `out_conn`.
  pub(crate) fn stage_logic(&self, out_conn: usize) -> StageLogic {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("upstream");
    logic.set_out_handler(0, Box::new(self.clone()));
    logic
  }

  /// Gives the boundary its subscription, which asks for a whole input buffer. The `OnSubscribe` is a
  /// message to the interpreter, so a stream that ends as it starts asks for nothing
  /// (`ActorGraphInterpreter.scala:285-300`).
  pub(crate) fn subscribe(&self) {
    if let Some(publisher) = &mut lock(&self.supply).publisher {
      if !publisher.boundary.is_downstream_cancelled() {
        let subscription: Box<dyn Subscription> = Box::new(self.events.clone());
        publisher.boundary.receive_subscribe(KernelArc::from(subscription));
      }
    }
  }

  /// Takes the next signal that the publisher probe has got.
  pub(crate) fn take_event(&self) -> Option<PublisherEvent> {
    lock(&self.events.0).pop_front()
  }

  /// Returns whether the next signal is a request.
  pub(crate) fn is_requested(&self) -> bool {
    matches!(lock(&self.events.0).front(), Some(PublisherEvent::RequestMore(_)))
  }

  /// Returns the cause of the cancellation that was signalled.
  pub(crate) fn cancellation(&self) -> Option<Option<String>> {
    lock(&self.supply).cancelled.clone()
  }

  /// `onNext` of the boundary (`ActorGraphInterpreter.scala:241-248`), which ignores an element behind the
  /// end. [`advance`](Self::advance) pushes it.
  pub(crate) fn receive_next(&self, element: S) {
    let element = UserValue::new(element);
    let mut supply = lock(&self.supply);
    let publisher = supply.publisher.as_mut().expect(NO_PUBLISHER);
    if publisher.boundary.budget().upstream_completed {
      return;
    }
    publisher.boundary.receive_next(element.into_inner()).expect("the element was asked for");
    publisher.hold();
  }

  /// `onComplete` of the boundary (`ActorGraphInterpreter.scala:279-283`).
  pub(crate) fn receive_complete(&self) {
    lock(&self.supply).publisher.as_mut().expect(NO_PUBLISHER).boundary.receive_complete();
  }

  /// `onError` of the boundary (`ActorGraphInterpreter.scala:263-268`), which clears the input buffer.
  /// The failure also ends the `concat`, and the list with it. Returns what will not be sent any more, or
  /// `None` when the boundary ignores the error.
  pub(crate) fn receive_error(&self) -> Option<impl Sized + use<S>> {
    let mut supply = lock(&self.supply);
    let cancelled = supply.publisher.as_ref().expect(NO_PUBLISHER).boundary.is_downstream_cancelled();
    (!cancelled).then(|| supply.clear())
  }

  /// Sends what the stage has pulled, and the end behind the last element.
  pub(crate) fn advance(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_closed_out(OUT) {
      return Ok(());
    }
    let step = lock(&self.supply).next(cx.is_available_out(OUT));
    match step {
      | UpstreamStep::Push(element, last) => {
        cx.push(OUT, element).map_err(|e| StreamError::from_message(format!("{e:?}")))?;
        if last {
          cx.complete(OUT);
        }
      },
      | UpstreamStep::Fail(error) => cx.fail(OUT, error),
      | UpstreamStep::Complete => cx.complete(OUT),
      | UpstreamStep::Wait => {},
    }
    Ok(())
  }

  /// `cancel` of the boundary (`ActorGraphInterpreter.scala:231-239`). A publisher that has completed gets
  /// no signal.
  fn cancel(&self, cause: Option<StreamError>) -> Result<(), StreamError> {
    let cause = DropOneByOne(cause);
    // The text comes from the user, so it is made in front of the lock.
    let text = cause.as_ref().map(ToString::to_string);
    let mut supply = lock(&self.supply);
    let open = supply.publisher.as_ref().is_none_or(|publisher| !publisher.boundary.budget().upstream_completed);
    let rest = supply.clear();
    if let Some(publisher) = &mut supply.publisher {
      publisher.boundary.cancel();
    }
    if open {
      supply.cancelled = Some(text);
      self.events.cancel()?;
    }
    drop(supply);
    drop(rest);
    Ok(())
  }
}

impl<S: Send + 'static> OutHandler for AsyncTimeUpstream<S> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.advance(cx)
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.cancel(cause)
  }
}
