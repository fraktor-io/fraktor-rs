// SPDX-License-Identifier: Apache-2.0

//! A subscriber that keeps every element and the end of its stream.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  dsl::Sink,
  error::StreamError,
};

struct Collected<T> {
  elements: Vec<T>,
  end: Option<Result<(), StreamError>>,
}

/// Collects a stream, as `Sink.seq` does, and also keeps the elements that came before a failure.
pub struct Collector<T> {
  collected: Mutex<Collected<T>>,
}

impl<T: Clone + Send + 'static> Collector<T> {
  /// Returns a sink that materializes a new collector for each run.
  #[must_use]
  pub fn sink() -> Sink<T, Arc<Self>> {
    Sink::from_subscriber_factory(|| {
      let collector = Arc::new(Self { collected: Mutex::new(Collected { elements: Vec::new(), end: None }) });
      (collector.clone(), collector)
    })
  }

  /// Returns the elements received so far.
  #[must_use]
  pub fn elements(&self) -> Vec<T> {
    self.lock().elements.clone()
  }

  /// Returns how the stream ended, or `None` while it runs.
  #[must_use]
  pub fn end(&self) -> Option<Result<(), StreamError>> {
    self.lock().end.clone()
  }
}

impl<T> Collector<T> {
  fn lock(&self) -> MutexGuard<'_, Collected<T>> {
    self.collected.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

impl<T: Send> Subscriber<T> for Collector<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    self.lock().elements.push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.lock().end = Some(Err(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.lock().end = Some(Ok(()));
    Ok(())
  }
}
