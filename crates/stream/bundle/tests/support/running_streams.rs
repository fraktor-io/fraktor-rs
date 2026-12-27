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

//! The number of streams that a materializer runs.

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::materializer::{MaterializerState, StreamMaterializer};

/// Lets `system` come to rest, and counts the streams that the supervisor of `materializer` still has.
pub(crate) fn running_streams(system: &mut ActorSystem, materializer: &StreamMaterializer) -> usize {
  system.run_until_idle();
  let answer = MaterializerState::stream_snapshots(materializer).expect("a supervised materializer");
  system.run_until_idle();
  match pin!(answer).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(snapshots) => snapshots.expect("all streams answer").len(),
    | Poll::Pending => panic!("every stream actor is at rest and has answered"),
  }
}
