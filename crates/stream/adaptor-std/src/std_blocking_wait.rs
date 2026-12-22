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

//! Blocks the calling thread on a poll until it is ready or a deadline passes, as the blocking
//! converters wait (`poll(readTimeout)` of `InputStreamSinkStage.scala:171`,
//! `tryAcquire(writeTimeout)` of `OutputStreamSourceStage.scala:85`).

use std::{
  sync::Arc,
  task::{Context, Poll, Waker},
  thread,
  time::Instant,
};

use crate::thread_unparker::ThreadUnparker;

/// Parks the calling thread between polls; the poll's waker unparks it.
pub struct StdBlockingWait;

impl StdBlockingWait {
  /// Returns the first ready value, or `None` if the deadline expires while pending.
  /// Pass `None` to wait without a deadline.
  pub fn until<T>(
    deadline: impl Into<Option<Instant>>,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<T>,
  ) -> Option<T> {
    let deadline = deadline.into();
    let waker = Waker::from(Arc::new(ThreadUnparker::new(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
      if let Poll::Ready(value) = poll(&mut cx) {
        return Some(value);
      }
      if let Some(deadline) = deadline {
        let now = Instant::now();
        if now >= deadline {
          return None;
        }
        thread::park_timeout(deadline - now);
      } else {
        thread::park();
      }
    }
  }
}
