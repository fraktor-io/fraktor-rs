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

//! The processor behind `Source.asSubscriber` (`VirtualProcessor`, `StreamLayout.scala:74-453`).

mod processor_state;
mod stream_end;
mod wrapped_subscription;

use alloc::boxed::Box;

use fraktor_stream_domain::boundary::virtual_processor::{
  ElementArrival, EndArrival, Establishment, SubscriberArrival, SubscriptionArrival,
};
use processor_state::ProcessorState;
use stream_end::StreamEnd;
use wrapped_subscription::WrappedSubscription;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  error::{AdditionalSubscriberError, SpecViolationError, StreamError, SubscriberThrewError},
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "virtual_processor_test.rs"]
mod tests;

/// Connects a publisher that is not known yet with the subscriber of a materialized stream.
///
/// The two sides come in any order. The processor keeps what the first one brought and starts the
/// handshake when the second one is there. Every signal runs on the thread that sends it.
pub(crate) struct VirtualProcessor<T> {
  state: Arc<LockCell<ProcessorState<T>>>,
}

impl<T: Send + 'static> VirtualProcessor<T> {
  pub(crate) fn new() -> Self {
    Self { state: Arc::new(LockCell::new(ProcessorState::new())) }
  }

  /// `set(Inert)`. What the processor held is dropped outside the lock.
  fn end(&self) {
    self.state.with(ProcessorState::end).release();
  }

  /// `establishSubscription` (`StreamLayout.scala:202-254`).
  ///
  /// The subscriber hears of a handshake that failed. When the last signal to one of the two sides
  /// fails, only the caller hears of it, because `tryOnError` refuses to signal a `SpecViolation`
  /// (`ReactiveStreamsCompliance.scala:98-101`).
  fn establish(&self, subscriber: &dyn Subscriber<T>, real: &Arc<dyn Subscription>) -> Result<(), StreamError> {
    let (verdict, end) = match StreamError::catching(|| self.shake_hands(subscriber, real)).flatten() {
      | Ok(settled) => settled,
      | Err(error) => {
        self.end();
        real.cancel()?;
        return subscriber.on_error(error);
      },
    };
    let signalled = StreamError::catching(|| match verdict {
      | Establishment::Open => Ok(()),
      | Establishment::End => end.map_or(Ok(()), |end| end.tell(subscriber)),
      | Establishment::Cancel => real.cancel(),
    });
    if verdict != Establishment::Open {
      self.end();
    }
    let Err(error) = signalled.flatten() else { return Ok(()) };
    real.cancel()?;
    Err(error)
  }

  /// Gives the subscriber its subscription, and lets the demand through if nobody left meanwhile.
  fn shake_hands(
    &self,
    subscriber: &dyn Subscriber<T>,
    real: &Arc<dyn Subscription>,
  ) -> Result<(Establishment, Option<StreamEnd>), StreamError> {
    let wrapped = WrappedSubscription::new(real.clone(), &self.state);
    let offered: Box<dyn Subscription> = Box::new(wrapped.clone());
    subscriber.on_subscribe(Arc::from(offered))?;
    let (verdict, end) = self.state.with(|state| {
      let (next, verdict) = state.phase.established();
      state.phase = next;
      (verdict, state.end.take())
    });
    if verdict == Establishment::Open {
      wrapped.open_gate()?;
    }
    Ok((verdict, end))
  }

  /// `onError` and `onComplete` (`StreamLayout.scala:256-323`).
  fn finish(&self, end: StreamEnd) -> Result<(), StreamError> {
    let (verdict, subscriber, forgotten) = self.state.with(|state| {
      let (next, verdict) = state.phase.on_end();
      state.phase = next;
      match verdict {
        | EndArrival::Keep => {
          state.end = Some(end.clone());
          (verdict, None, state.subscription.take())
        },
        | EndArrival::Forward | EndArrival::ForwardUnsubscribed => (verdict, state.subscriber.take(), None),
        | EndArrival::Ignore => (verdict, None, None),
      }
    });
    StreamError::run_cleanup(move || forgotten);
    let Some(subscriber) = subscriber else { return Ok(()) };
    if verdict == EndArrival::Forward {
      return end.tell(&*subscriber);
    }
    end.tell_unsubscribed(&*subscriber);
    Ok(())
  }
}

/// Both ends of the same processor: the stream subscribes to one, and the user gets the other.
impl<T> Clone for VirtualProcessor<T> {
  fn clone(&self) -> Self {
    Self { state: self.state.clone() }
  }
}

impl<T: Send + 'static> Publisher<T> for VirtualProcessor<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let (verdict, subscription, end) = self.state.with(|state| {
      let (next, verdict) = state.phase.subscribe();
      state.phase = next;
      match verdict {
        | SubscriberArrival::Keep | SubscriberArrival::Establish => {
          state.subscriber = Some(subscriber.clone());
          (verdict, state.subscription.take(), None)
        },
        | SubscriberArrival::End => (verdict, None, state.end.take()),
        | SubscriberArrival::Reject => (verdict, None, None),
      }
    });
    if let Some(real) = subscription {
      return self.establish(&*subscriber, &real);
    }
    if verdict == SubscriberArrival::Reject {
      // `rejectAdditionalSubscriber`, which lets a failure of the subscriber out
      // (`ReactiveStreamsCompliance.scala:70-73`).
      let nothing: Box<dyn Subscription> = Box::new(NoopSubscription);
      subscriber.on_subscribe(Arc::from(nothing))?;
      return subscriber.on_error(StreamError::from_error(AdditionalSubscriberError::new("VirtualProcessor")));
    }
    if let Some(end) = end {
      end.tell_unsubscribed(&*subscriber);
    }
    Ok(())
  }
}

impl<T: Send + 'static> Subscriber<T> for VirtualProcessor<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    let (verdict, subscriber) = self.state.with(|state| {
      let (next, verdict) = state.phase.on_subscribe();
      state.phase = next;
      match verdict {
        | SubscriptionArrival::Keep => {
          state.subscription = Some(subscription.clone());
          (verdict, None)
        },
        | SubscriptionArrival::Establish => (verdict, state.subscriber.clone()),
        | SubscriptionArrival::Cancel => (verdict, None),
      }
    });
    match subscriber {
      | Some(subscriber) => self.establish(&*subscriber, &subscription),
      | None if verdict == SubscriptionArrival::Cancel => subscription.cancel(),
      | None => Ok(()),
    }
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    let refusal = || {
      StreamError::from_error(SpecViolationError::new(
        "spec violation: onNext was signaled from upstream without demand",
      ))
    };
    let (verdict, subscriber, error, forgotten) = self.state.with(|state| {
      let (next, verdict) = state.phase.on_next();
      state.phase = next;
      match verdict {
        | ElementArrival::Forward => (verdict, state.subscriber.clone(), None, None),
        | ElementArrival::RefuseAndKeep => {
          let error = refusal();
          state.end = Some(StreamEnd::Failed(error.clone()));
          (verdict, None, Some(error), state.subscription.take())
        },
        | ElementArrival::RefuseAndTell => (verdict, state.subscriber.take(), Some(refusal()), None),
        | ElementArrival::Ignore => (verdict, None, None, None),
      }
    });
    StreamError::run_cleanup(move || forgotten);
    if let (ElementArrival::Forward, Some(subscriber)) = (verdict, &subscriber) {
      return StreamError::catching(|| subscriber.on_next(element)).flatten().map_err(|cause| {
        self.end();
        StreamError::from_error(SubscriberThrewError::new(cause))
      });
    }
    let Some(error) = error else { return Ok(()) };
    if let Some(subscriber) = subscriber {
      StreamEnd::Failed(error.clone()).tell_unsubscribed(&*subscriber);
    }
    Err(error)
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.finish(StreamEnd::Failed(error))
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.finish(StreamEnd::Completed)
  }
}
