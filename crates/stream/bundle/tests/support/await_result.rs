// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `Await.result` of a future that a stream materializes.

use std::{
  future::Future,
  pin::pin,
  sync::Arc,
  task::{Context, Poll, Wake, Waker},
  thread::{self, Thread},
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::error::StreamError;

use super::TestTime;

struct Unpark(Thread);

impl Wake for Unpark {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// `Await.result(future, 3.seconds)`.
pub(crate) fn await_result<T>(future: impl Future<Output = Result<T, StreamError>>) -> T {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  let waker = Waker::from(Arc::new(Unpark(thread::current())));
  let mut future = pin!(future);
  loop {
    if let Poll::Ready(result) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
      return result.expect("the future succeeds");
    }
    let left = deadline.saturating_duration_since(Instant::now());
    assert!(!left.is_zero(), "timed out waiting for a future");
    thread::park_timeout(left);
  }
}
