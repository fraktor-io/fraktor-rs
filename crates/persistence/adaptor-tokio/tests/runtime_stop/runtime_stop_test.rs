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

//! A caller outside the runtime of its calls does not wait forever when that runtime stops.

use std::{future::Future, time::Duration};

use fraktor_persistence_adaptor_tokio::driver::TokioDriverError;
use fraktor_persistence_testkit::dilated;
use tokio::{runtime::Builder, task::yield_now, time::timeout};

use crate::open_journal::{open_supervisor, write};

/// Waits on a runtime that is not the one of the calls.
fn wait_outside<T>(reply: impl Future<Output = T>) -> T {
  let outside = Builder::new_current_thread().enable_time().build().expect("runtime");
  outside.block_on(async { timeout(dilated(Duration::from_secs(5)), reply).await }).expect("a reply arrives")
}

#[test]
fn a_stopped_runtime_ends_the_calls_that_wait_for_the_store() {
  let runtime = Builder::new_multi_thread().worker_threads(2).enable_time().build().expect("runtime");
  let (answer, mut supervisor) = open_supervisor();
  let calls = {
    let _entered = runtime.enter();
    // The limit cannot end the call, because its timer stops with the runtime.
    let limit = dilated(Duration::from_secs(1));
    [supervisor.spawn_request(write()), supervisor.spawn_request_with_timeout(write(), limit)]
  };
  while answer.receiver_count() < 2 {
    runtime.block_on(yield_now());
  }
  runtime.shutdown_background();

  for (session_id, request_id) in calls {
    let reply = wait_outside(supervisor.recv_reply_for(session_id, request_id)).expect("reply");
    assert_eq!((reply.request_id, reply.outcome), (request_id, Err(TokioDriverError::RuntimeStopped)));
  }
  assert_eq!(supervisor.in_flight_count(), 0);
}

#[test]
fn a_stopped_runtime_ends_the_calls_that_it_has_never_polled() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("runtime");
  let handle = runtime.handle().clone();
  let (_answer, mut supervisor) = open_supervisor();
  let _entered = handle.enter();
  let (_, before) = supervisor.spawn_request(write());
  drop(runtime);
  let (_, after) = supervisor.spawn_request(write());

  for request_id in [before, after] {
    let reply = wait_outside(supervisor.recv_reply()).expect("reply");
    assert_eq!((reply.request_id, reply.outcome), (request_id, Err(TokioDriverError::RuntimeStopped)));
  }
  assert_eq!(supervisor.in_flight_count(), 0);
}
