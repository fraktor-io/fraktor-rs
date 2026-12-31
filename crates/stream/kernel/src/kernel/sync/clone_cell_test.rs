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

//! Nobody but a host that vouches for it with `unsafe` lets a [`CloneCell`] run two clones at the same time (#3842).

use std::{
  panic::resume_unwind,
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{ExecutionHost, PanicPayload};

use super::CloneCell;
use crate::kernel::tests::TestTime;

/// It is written without `unsafe` and gives every thread the same name.
struct OneNameForAll;

impl ExecutionHost for OneNameForAll {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(42)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

/// Each clone says that it runs, and the first one goes on when it is told to.
struct Watched {
  runs: Sender<()>,
  go_on: Mutex<Option<Receiver<()>>>,
}

impl Clone for Watched {
  fn clone(&self) -> Self {
    self.runs.send(()).expect("the test listens");
    let first = self.go_on.lock().expect("first clone").take();
    if let Some(told) = first {
      told.recv().expect("the test goes on");
    }
    Self { runs: self.runs.clone(), go_on: Mutex::new(None) }
  }
}

#[test]
fn two_threads_with_the_same_name_clone_one_after_the_other() {
  let ((runs, running), (go_on, told)) = (channel(), channel());
  let cell = CloneCell::new(Watched { runs, go_on: Mutex::new(Some(told)) });
  thread::scope(|scope| {
    let read = || drop(cell.read_on(&OneNameForAll));
    scope.spawn(read);
    running.recv().expect("the first clone runs");
    scope.spawn(read);
    let second = running.recv_timeout(TestTime::dilated(Duration::from_millis(100)));
    go_on.send(()).expect("the first clone waits");
    assert_eq!(second, Err(RecvTimeoutError::Timeout), "two threads clone the value at the same time");
    running.recv().expect("the second clone runs when the first one has ended");
  });
}
