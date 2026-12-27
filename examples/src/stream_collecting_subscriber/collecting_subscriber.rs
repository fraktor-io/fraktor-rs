// SPDX-License-Identifier: Apache-2.0

//! A subscriber that asks for elements only when it is told to, and keeps what it receives.

use std::{
  fmt,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  dsl::Sink,
  error::StreamError,
  traversal::NotUsed,
};

struct Received<T> {
  subscription: Option<Arc<dyn Subscription>>,
  items: Vec<T>,
  end: Option<Result<(), StreamError>>,
}

/// Keeps the elements and the terminal signal of one stream.
///
/// The stream advances only on [`CollectingSubscriber::request`], so an example decides how far it
/// runs without waiting for real time to pass.
pub struct CollectingSubscriber<T> {
  received: Mutex<Received<T>>,
}

impl<T: Send + 'static> CollectingSubscriber<T> {
  /// Creates a subscriber that has received nothing.
  #[must_use]
  pub fn new() -> Arc<Self> {
    Arc::new(Self { received: Mutex::new(Received { subscription: None, items: Vec::new(), end: None }) })
  }

  /// Returns a sink that delivers its elements to this subscriber.
  #[must_use]
  pub fn sink(self: &Arc<Self>) -> Sink<T, NotUsed> {
    Sink::from_subscriber(self.clone())
  }

  /// Asks the stream for `count` more elements.
  ///
  /// # Errors
  ///
  /// Returns an error when no stream has subscribed yet, or when the stream rejects the request.
  pub fn request(&self, count: i64) -> Result<(), StreamError> {
    let subscription = self.received().subscription.clone();
    subscription.ok_or_else(|| StreamError::from_message("no stream has subscribed"))?.request(count)
  }

  /// Returns the terminal signal, or `None` while the stream runs.
  #[must_use]
  pub fn end(&self) -> Option<Result<(), StreamError>> {
    self.received().end.clone()
  }

  fn received(&self) -> MutexGuard<'_, Received<T>> {
    self.received.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

impl<T: Clone + Send + 'static> CollectingSubscriber<T> {
  /// Returns the elements received so far.
  #[must_use]
  pub fn items(&self) -> Vec<T> {
    self.received().items.clone()
  }
}

impl<T: Clone + fmt::Debug + Send + 'static> fmt::Display for CollectingSubscriber<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (items, end) = (self.items(), self.end());
    match end {
      | None => write!(f, "items={items:?} running"),
      | Some(Ok(())) => write!(f, "items={items:?} completed"),
      | Some(Err(error)) => write!(f, "items={items:?} failed: {error}"),
    }
  }
}

impl<T: Send + 'static> Subscriber<T> for CollectingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.received().subscription = Some(subscription);
    Ok(())
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    self.received().items.push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.received().end = Some(Err(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.received().end = Some(Ok(()));
    Ok(())
  }
}
