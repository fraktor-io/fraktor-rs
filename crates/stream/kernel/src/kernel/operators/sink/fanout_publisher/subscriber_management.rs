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

//! Serves the subscribers from one buffer (`SubscriberManagement`, `SubscriberManagement.scala:66-281`).

use alloc::boxed::Box;
use core::ptr;

use fraktor_stream_domain::fanout_publisher::{ReaderStep, UpstreamDemand};

use super::{
  end_of_stream::EndOfStream,
  fanout_publisher_bridge_subscription::FanoutPublisherBridgeSubscription,
  pending_subscribers::PendingSubscribers,
  reader::{signal, Reader},
  readers::Readers,
  stage_input::StageInput,
};
use crate::kernel::{
  boundary::{Subscriber, Subscription},
  buffer::ResizableMultiReaderRingBuffer,
  error::{NormalShutdownError, OneByOne, SpecViolationError, StreamError},
  shape::InletId,
  stage::{callback::AsyncCallback, StageContext},
  sync::Arc,
};

/// The inlet of the stage.
pub(super) const IN: InletId = InletId::new(0);

/// The subscribers of one stage, their buffer, and what the stage has asked its upstream for.
pub(super) struct SubscriberManagement<T> {
  buffer: ResizableMultiReaderRingBuffer<T>,
  readers: Readers<T>,
  next_id: u64,
  upstream: UpstreamDemand,
  end: EndOfStream,
  pending: Arc<PendingSubscribers<T>>,
  ever_subscribed: bool,
  /// The publisher has been told how the stage ends (`terminationSignalled`).
  termination_signalled: bool,
}

impl<T: Clone + Send + 'static> SubscriberManagement<T> {
  pub(super) const fn new(buffer: ResizableMultiReaderRingBuffer<T>, pending: Arc<PendingSubscribers<T>>) -> Self {
    Self {
      buffer,
      readers: Readers::new(),
      next_id: 0,
      upstream: UpstreamDemand::new(),
      end: EndOfStream::NotReached,
      pending,
      ever_subscribed: false,
      termination_signalled: false,
    }
  }

  pub(super) const fn ever_subscribed(&self) -> bool {
    self.ever_subscribed
  }

  /// Registers the subscribers that wait in the publisher (`FanoutPublisherBridgeStage.scala:85-88`).
  pub(super) fn register_pending(
    &mut self,
    cx: &mut StageContext<'_>,
    inputs: &AsyncCallback<StageInput>,
  ) -> Result<(), StreamError> {
    for subscriber in OneByOne::new(self.pending.take()) {
      self.register(cx, subscriber, inputs)?;
    }
    self.pull_if_needed(cx)
  }

  /// `registerSubscriber` (`SubscriberManagement.scala:235-241`).
  fn register(
    &mut self,
    cx: &mut StageContext<'_>,
    subscriber: Arc<dyn Subscriber<T>>,
    inputs: &AsyncCallback<StageInput>,
  ) -> Result<(), StreamError> {
    match self.end {
      | EndOfStream::NotReached if self.is_registered(&subscriber) => signal(|| {
        subscriber.on_error(StreamError::from_message(
          "can not subscribe the same subscriber multiple times (see reactive-streams specification, rules 1.10 and 2.12)",
        ))
      }),
      | EndOfStream::NotReached => self.add(cx, subscriber, inputs),
      | EndOfStream::Completed if !self.buffer.is_empty() => self.add(cx, subscriber, inputs),
      | _ => self.end.tell(subscriber.as_ref()),
    }
  }

  fn is_registered(&self, subscriber: &Arc<dyn Subscriber<T>>) -> bool {
    self.readers.iter().any(|reader| ptr::addr_eq(Arc::as_ptr(&reader.subscriber), Arc::as_ptr(subscriber)))
  }

  /// `addSubscription` (`SubscriberManagement.scala:243-252`).
  fn add(
    &mut self,
    cx: &mut StageContext<'_>,
    subscriber: Arc<dyn Subscriber<T>>,
    inputs: &AsyncCallback<StageInput>,
  ) -> Result<(), StreamError> {
    self.ever_subscribed = true;
    let id = self.next_id;
    self.next_id += 1;
    let mut reader = Reader::new(id, subscriber.clone());
    self.buffer.init_cursor(&mut reader);
    self.readers.add(reader);
    let subscription: Box<dyn Subscription> = Box::new(FanoutPublisherBridgeSubscription::new(id, inputs.clone()));
    if signal(|| subscriber.on_subscribe(Arc::from(subscription))).is_err() {
      return self.unregister(cx, id);
    }
    Ok(())
  }

  /// `moreRequested` (`SubscriberManagement.scala:114-159`).
  pub(super) fn request(&mut self, cx: &mut StageContext<'_>, id: u64, elements: i64) -> Result<(), StreamError> {
    let Some(reader) = self.readers.get_mut(id) else {
      return self.pull_if_needed(cx);
    };
    let subscriber = reader.subscriber.clone();
    match reader.demand.add_saturating(elements) {
      | Ok(demand) => {
        reader.demand = demand;
        self.serve(cx, id, subscriber.as_ref())?;
      },
      | Err(_) => {
        let error = StreamError::from_error(SpecViolationError::non_positive_request());
        let told = signal(|| subscriber.on_error(error));
        self.unregister(cx, id)?;
        told?;
      },
    }
    self.pull_if_needed(cx)
  }

  /// Gives a subscriber what the buffer holds for it (`dispatchFromBufferAndReturnRemainingRequested`).
  fn serve(&mut self, cx: &mut StageContext<'_>, id: u64, subscriber: &dyn Subscriber<T>) -> Result<(), StreamError> {
    loop {
      match self.step_of(id) {
        | ReaderStep::Dispatch => {
          if self.dispatch(id, subscriber)?.is_err() {
            // Upstream goes on as if the stream had ended, which fails the stage while it has not.
            let was_completed = self.end.is_reached();
            self.unregister(cx, id)?;
            return if was_completed {
              signal(|| subscriber.on_complete())
            } else {
              EndOfStream::NotReached.tell(subscriber)
            };
          }
        },
        | ReaderStep::Finish => {
          self.end.tell(subscriber)?;
          return self.unregister(cx, id);
        },
        | ReaderStep::Wait => return self.request_from_upstream(cx),
      }
    }
  }

  fn step_of(&mut self, id: u64) -> ReaderStep {
    let completed = self.end.is_reached();
    self.readers.get_mut(id).map_or(ReaderStep::Wait, |reader| {
      ReaderStep::of(reader.demand.remaining(), self.buffer.remaining_for(reader), completed)
    })
  }

  /// Gives a subscriber one element. The outer result is the one of the buffer, the inner one that of the subscriber.
  fn dispatch(&mut self, id: u64, subscriber: &dyn Subscriber<T>) -> Result<Result<(), StreamError>, StreamError> {
    let element = self.buffer.read(id, &mut self.readers)?;
    if let Some(reader) = self.readers.get_mut(id) {
      reader.demand = reader.demand.consume_one().unwrap_or_default();
    }
    Ok(signal(|| subscriber.on_next(element)))
  }

  /// `pushToDownstream` (`SubscriberManagement.scala:178-199`).
  pub(super) fn push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(upstream) = self.upstream.after_element() else {
      return Err(StreamError::from_message("onPush without outstanding upstream demand: 0"));
    };
    self.upstream = upstream;
    let element = cx.grab::<T>(IN)?;
    if !self.buffer.write(element, &mut self.readers) {
      return Err(StreamError::from_message("Output buffer overflow"));
    }
    let mut sent = false;
    for id in self.readers.ids() {
      if self.step_of(id) == ReaderStep::Dispatch {
        if let Some(subscriber) = self.readers.get_mut(id).map(|reader| reader.subscriber.clone()) {
          self.dispatch(id, subscriber.as_ref())??;
          sent = true;
        }
      }
    }
    if sent {
      self.request_from_upstream(cx)?;
    }
    self.pull_if_needed(cx)
  }

  /// `completeDownstream` (`SubscriberManagement.scala:205-221`).
  pub(super) fn complete(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.end.is_reached() {
      return Ok(());
    }
    self.end = EndOfStream::Completed;
    let mut unfinished = Readers::new();
    for id in self.readers.ids() {
      let step = self.step_of(id);
      let Some(reader) = self.readers.get_mut(id) else {
        continue;
      };
      if step == ReaderStep::Finish {
        self.end.tell(reader.subscriber.as_ref())?;
      } else {
        unfinished.add(reader.clone());
      }
    }
    self.readers = unfinished;
    if self.readers.is_empty() {
      self.shut_down(cx, None);
    }
    Ok(())
  }

  /// The upstream fails (`onUpstreamFailure`, `FanoutPublisherBridgeStage.scala:146-151`).
  ///
  /// As upstream, a subscriber that refuses the error ends this at once: the subscribers behind it are not told,
  /// and the publisher stays open.
  pub(super) fn fail(&mut self, error: &StreamError) -> Result<(), StreamError> {
    self.termination_signalled = true;
    self.abort(error)?;
    self.pending.shut_down(Some(error.clone()));
    Ok(())
  }

  /// The stage stops without having told anyone (`postStop`, `FanoutPublisherBridgeStage.scala:153-158`).
  ///
  /// The publisher shuts down even if a subscriber refuses the error (`finally`).
  pub(super) fn stop(&mut self, error: impl FnOnce() -> StreamError) -> Result<(), StreamError> {
    if self.termination_signalled {
      return Ok(());
    }
    let error = error();
    let told = self.abort(&error);
    self.pending.shut_down(Some(error));
    told
  }

  /// `abortDownstream` (`SubscriberManagement.scala:226-230`). The first subscriber that refuses the error ends it.
  fn abort(&mut self, error: &StreamError) -> Result<(), StreamError> {
    self.end = EndOfStream::Failed(error.clone());
    for reader in self.readers.iter() {
      self.end.tell(reader.subscriber.as_ref())?;
    }
    self.readers.clear();
    Ok(())
  }

  /// `unregisterSubscription` (`SubscriberManagement.scala:258-280`).
  pub(super) fn cancel(&mut self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    self.unregister(cx, id)?;
    self.pull_if_needed(cx)
  }

  fn unregister(&mut self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    let Some(removed) = self.readers.remove(id) else {
      return Ok(());
    };
    self.buffer.on_cursor_removed(&removed, &mut self.readers);
    if !self.readers.is_empty() {
      // The subscriber may have been the one that held the others back.
      return self.request_from_upstream(cx);
    }
    if !self.end.is_reached() {
      self.end = EndOfStream::shut_down();
      if !cx.is_closed_in(IN) {
        cx.cancel(IN, None);
      }
    }
    self.shut_down(cx, Some(StreamError::from_error(NormalShutdownError)));
    Ok(())
  }

  /// `shutdown` (`FanoutPublisherBridgeStage.scala:123-127`).
  fn shut_down(&mut self, cx: &mut StageContext<'_>, reason: Option<StreamError>) {
    self.termination_signalled = true;
    self.pending.shut_down(reason);
    cx.complete_stage();
  }

  /// `requestFromUpstreamIfRequired` (`SubscriberManagement.scala:161-173`).
  fn request_from_upstream(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let highest = self.readers.iter().map(|reader| reader.demand.remaining()).max().unwrap_or(0);
    let room = self.buffer.max_capacity() - self.buffer.len();
    self.upstream = self.upstream.after_request(highest, u32::try_from(room).unwrap_or(u32::MAX));
    self.pull_if_needed(cx)
  }

  /// `tryPullIfNeeded` (`FanoutPublisherBridgeStage.scala:160-161`).
  fn pull_if_needed(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.upstream.is_pending() && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}
