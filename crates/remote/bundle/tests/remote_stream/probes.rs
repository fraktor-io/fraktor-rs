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

//! Both ends of the stream of a connection.

use std::sync::{Arc, Condvar, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  error::StreamError,
};

use super::{super::remote_tls::patience, eventually};

#[derive(Default)]
struct Upstream {
  subscriber: Option<Arc<dyn Subscriber<ByteString>>>,
  demand: i64,
  cancelled: bool,
}

/// What the stream sends. It sends no more than it is asked for.
#[derive(Clone, Default)]
pub(crate) struct Input {
  upstream: Arc<(Mutex<Upstream>, Condvar)>,
}

impl Publisher<ByteString> for Input {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<ByteString>>) -> Result<(), StreamError> {
    self.upstream.0.lock().expect("input").subscriber = Some(Arc::clone(&subscriber));
    subscriber.on_subscribe(Arc::new(self.clone()))
  }
}

impl Subscription for Input {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    let (upstream, changed) = &*self.upstream;
    upstream.lock().expect("input").demand += n;
    changed.notify_all();
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    let (upstream, changed) = &*self.upstream;
    let mut upstream = upstream.lock().expect("input");
    (upstream.cancelled, upstream.subscriber) = (true, None);
    changed.notify_all();
    Ok(())
  }
}

impl Input {
  /// Sends `bytes` as soon as the connection takes them, and returns `false` when it has cancelled.
  pub(crate) fn offer(&self, bytes: &[u8]) -> bool {
    let (upstream, changed) = &*self.upstream;
    let upstream = upstream.lock().expect("input");
    let waits = |upstream: &mut Upstream| upstream.demand == 0 && !upstream.cancelled;
    let (mut upstream, timeout) = changed.wait_timeout_while(upstream, patience(), waits).expect("input");
    assert!(!timeout.timed_out(), "the connection asks for nothing");
    upstream.demand -= 1;
    let subscriber = upstream.subscriber.clone();
    drop(upstream);
    if let Some(subscriber) = &subscriber {
      subscriber.on_next(ByteString::from_array(bytes, 0, bytes.len())).expect("input element");
    }
    subscriber.is_some()
  }

  fn end(&self, signal: impl FnOnce(&dyn Subscriber<ByteString>) -> Result<(), StreamError>) {
    let subscriber = self.upstream.0.lock().expect("input").subscriber.take();
    signal(&*subscriber.expect("an input that runs")).expect("terminal signal");
  }

  pub(crate) fn complete(&self) {
    self.end(|subscriber| subscriber.on_complete());
  }

  pub(crate) fn fail(&self, reason: &str) {
    self.end(|subscriber| subscriber.on_error(StreamError::from_message(reason)));
  }

  pub(crate) fn is_cancelled(&self) -> bool {
    self.upstream.0.lock().expect("input").cancelled
  }
}

#[derive(Default)]
struct Downstream {
  subscription: Option<Arc<dyn Subscription>>,
  bytes: Vec<u8>,
  end: Option<Result<(), String>>,
}

/// What the stream receives. It asks for everything.
#[derive(Clone, Default)]
pub(crate) struct Output {
  downstream: Arc<Mutex<Downstream>>,
}

impl Output {
  fn end_with(&self, end: Result<(), String>) {
    let previous = self.downstream.lock().expect("output").end.replace(end);
    assert_eq!(previous, None, "the output ends twice");
  }

  pub(crate) fn cancel(&self) {
    let is_subscribed = || self.downstream.lock().expect("output").subscription.is_some();
    eventually("the output is not subscribed", is_subscribed);
    let subscription = self.downstream.lock().expect("output").subscription.take();
    subscription.expect("a subscribed output").cancel().expect("cancel output");
  }

  pub(crate) fn bytes(&self) -> Vec<u8> {
    self.downstream.lock().expect("output").bytes.clone()
  }

  pub(crate) fn len(&self) -> usize {
    self.downstream.lock().expect("output").bytes.len()
  }

  /// How the output has ended, with the reason of a failure.
  pub(crate) fn end(&self) -> Option<Result<(), String>> {
    self.downstream.lock().expect("output").end.clone()
  }
}

impl Subscriber<ByteString> for Output {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.downstream.lock().expect("output").subscription = Some(Arc::clone(&subscription));
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: ByteString) -> Result<(), StreamError> {
    self.downstream.lock().expect("output").bytes.extend(element.to_vec());
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.end_with(Err(error.to_string()));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.end_with(Ok(()));
    Ok(())
  }
}
