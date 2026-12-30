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

//! `VirtualPublisher` for `Sink.asPublisher(fanout = false)` (`StreamLayout.scala:473-536`).

use alloc::boxed::Box;

use super::{CancellingSubscriber, NoopSubscription, Publisher, RetainedPublisher, Subscriber, Subscription};
use crate::kernel::{
  attributes::SubscriptionTimeoutMode,
  error::{AdditionalSubscriberError, StreamError},
  sync::{Arc, LockCell},
};

use core::mem;
enum VirtualPublisherSlot<T> {
  Empty,
  HasSubscriber { subscriber: Arc<dyn Subscriber<T>>, is_cancelling: bool },
  HasPublisher(Arc<dyn Publisher<T>>),
  Inert,
}

struct VirtualPublisherState<T> {
  slot: VirtualPublisherSlot<T>,
  publisher_registered: bool,
  real_subscriber_count: usize,
  cancelling_subscribed: bool,
  rejected_subscribers: usize,
  timed_out: bool,
  warn_logged: bool,
}

enum SubscribeAction<T> {
  Stored,
  Attach { publisher: Arc<dyn Publisher<T>>, subscriber: Arc<dyn Subscriber<T>> },
  Reject(Arc<dyn Subscriber<T>>),
}

enum RegisterAction<T> {
  Stored,
  Attach { publisher: Arc<dyn Publisher<T>>, subscriber: Arc<dyn Subscriber<T>> },
  AlreadyRegistered,
}

/// Thread-safe proxy `Publisher` bridging user `subscribe` and island `register_publisher`.
///
/// Mirrors Pekko `impl/StreamLayout.scala:473-536`. All subscriber/publisher callbacks
/// execute strictly outside the [`LockCell`] critical section.
pub struct VirtualPublisher<T> {
  state: LockCell<VirtualPublisherState<T>>,
}

impl<T: Send + 'static> VirtualPublisher<T> {
  /// Creates an empty `VirtualPublisher`.
  #[must_use]
  pub fn new() -> Self {
    Self {
      state: LockCell::new(VirtualPublisherState {
        slot: VirtualPublisherSlot::Empty,
        publisher_registered: false,
        real_subscriber_count: 0,
        cancelling_subscribed: false,
        rejected_subscribers: 0,
        timed_out: false,
        warn_logged: false,
      }),
    }
  }

  /// Registers the real island output `publisher` (`StreamLayout.scala:499-516`).
  ///
  /// # Errors
  /// Returns the attachment error if a waiting subscriber cannot be connected.
  pub fn register_publisher(&self, publisher: Arc<dyn Publisher<T>>) -> Result<(), StreamError> {
    let mut pending_pub = Some(publisher);
    let action = self.state.with(|st| {
      if st.publisher_registered {
        return RegisterAction::AlreadyRegistered;
      }
      st.publisher_registered = true;
      match mem::replace(&mut st.slot, VirtualPublisherSlot::Inert) {
        | VirtualPublisherSlot::Empty => {
          if let Some(pub_ref) = pending_pub.take() {
            st.slot = VirtualPublisherSlot::HasPublisher(pub_ref);
          }
          RegisterAction::Stored
        },
        | VirtualPublisherSlot::HasSubscriber { subscriber, is_cancelling } => {
          if !is_cancelling {
            st.real_subscriber_count += 1;
          }
          match pending_pub.take() {
            | Some(pub_ref) => RegisterAction::Attach { publisher: pub_ref, subscriber },
            | None => RegisterAction::AlreadyRegistered,
          }
        },
        | VirtualPublisherSlot::HasPublisher(prev) => {
          st.slot = VirtualPublisherSlot::HasPublisher(prev);
          RegisterAction::AlreadyRegistered
        },
        | VirtualPublisherSlot::Inert => RegisterAction::Stored,
      }
    });
    drop(pending_pub);
    if let RegisterAction::Attach { publisher, subscriber } = action {
      return RetainedPublisher::attach(publisher, subscriber);
    }
    Ok(())
  }

  /// Handles subscription timeout (`StreamLayout.scala:520-533`).
  ///
  /// # Errors
  /// Returns the upstream error when timeout cancellation fails.
  pub fn on_subscription_timeout(&self, mode: SubscriptionTimeoutMode) -> Result<(), StreamError> {
    match mode {
      | SubscriptionTimeoutMode::Cancel => {
        let should_attach = self.state.with(|st| {
          if st.timed_out {
            return false;
          }
          matches!(st.slot, VirtualPublisherSlot::Empty | VirtualPublisherSlot::HasPublisher(_))
        });
        if should_attach {
          let cancelling: Box<dyn Subscriber<T>> = Box::new(CancellingSubscriber::<T>::new());
          self.subscribe_inner(Arc::from(cancelling), true)?;
        }
      },
      | SubscriptionTimeoutMode::Warn => {
        self.state.with(|st| {
          if !st.timed_out && matches!(st.slot, VirtualPublisherSlot::Empty | VirtualPublisherSlot::HasPublisher(_)) {
            st.timed_out = true;
            st.warn_logged = true;
          }
        });
      },
      | SubscriptionTimeoutMode::Noop => {},
    }
    Ok(())
  }

  /// Returns the current abstract state name (`"Empty"`, `"HasSubscriber"`, `"HasPublisher"`,
  /// `"Inert"`).
  #[must_use]
  pub fn state_name(&self) -> &'static str {
    self.state.with(|st| match st.slot {
      | VirtualPublisherSlot::Empty => "Empty",
      | VirtualPublisherSlot::HasSubscriber { .. } => "HasSubscriber",
      | VirtualPublisherSlot::HasPublisher(_) => "HasPublisher",
      | VirtualPublisherSlot::Inert => "Inert",
    })
  }

  /// Returns whether a real publisher has been registered.
  #[must_use]
  pub fn is_publisher_registered(&self) -> bool {
    self.state.with(|st| st.publisher_registered)
  }

  /// Returns how many real user subscribers were attached (0 or 1).
  #[must_use]
  pub fn real_subscriber_count(&self) -> usize {
    self.state.with(|st| st.real_subscriber_count)
  }

  /// Returns whether a `CancellingSubscriber` claimed the subscription slot via timeout.
  #[must_use]
  pub fn is_cancelling_subscribed(&self) -> bool {
    self.state.with(|st| st.cancelling_subscribed)
  }

  /// Returns how many additional subscribers were rejected.
  #[must_use]
  pub fn rejected_subscribers(&self) -> usize {
    self.state.with(|st| st.rejected_subscribers)
  }

  /// Returns whether a `Warn` subscription timeout was recorded.
  #[must_use]
  pub fn warn_logged(&self) -> bool {
    self.state.with(|st| st.warn_logged)
  }

  fn subscribe_inner(&self, subscriber: Arc<dyn Subscriber<T>>, is_cancelling: bool) -> Result<(), StreamError> {
    let action = self.state.with(|st| match mem::replace(&mut st.slot, VirtualPublisherSlot::Inert) {
      | VirtualPublisherSlot::Empty => {
        if is_cancelling {
          st.timed_out = true;
          st.cancelling_subscribed = true;
        }
        st.slot = VirtualPublisherSlot::HasSubscriber { subscriber, is_cancelling };
        SubscribeAction::Stored
      },
      | VirtualPublisherSlot::HasPublisher(publisher) => {
        if is_cancelling {
          st.timed_out = true;
          st.cancelling_subscribed = true;
        } else {
          st.real_subscriber_count += 1;
        }
        SubscribeAction::Attach { publisher, subscriber }
      },
      | VirtualPublisherSlot::HasSubscriber { subscriber: existing, is_cancelling: existing_cancelling } => {
        st.slot = VirtualPublisherSlot::HasSubscriber { subscriber: existing, is_cancelling: existing_cancelling };
        if !is_cancelling {
          st.rejected_subscribers += 1;
        }
        SubscribeAction::Reject(subscriber)
      },
      | VirtualPublisherSlot::Inert => {
        if !is_cancelling {
          st.rejected_subscribers += 1;
        }
        SubscribeAction::Reject(subscriber)
      },
    });
    match action {
      | SubscribeAction::Stored => Ok(()),
      | SubscribeAction::Attach { publisher, subscriber } => RetainedPublisher::attach(publisher, subscriber),
      | SubscribeAction::Reject(subscriber) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub))?;
        subscriber.on_error(StreamError::from_error(AdditionalSubscriberError::new("Sink.asPublisher(fanout = false)")))
      },
    }
  }
}

impl<T: Send + 'static> Default for VirtualPublisher<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Send + 'static> Publisher<T> for VirtualPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    self.subscribe_inner(subscriber, false)
  }
}

/// The materializer keeps one reference to register the island output, the user gets the other one.
impl<T: Send + 'static> Publisher<T> for Arc<VirtualPublisher<T>> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    self.subscribe_inner(subscriber, false)
  }
}
