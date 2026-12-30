// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/SubscriberSourceSpec.scala`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  materializer::StreamMaterializer,
};

use super::sum;
use crate::{stage_blueprint::await_result, stream_system::StreamSystem};

/// `SubscriberSourceSpec.scala:27-35`.
#[test]
fn be_able_to_use_subscriber_in_materialized_value_transformation() {
  let mat = StreamSystem::start();
  let materializer: StreamMaterializer = (*mat).clone();
  let source = Source::as_subscriber().map_materialized_value(move |subscriber| {
    let inner = Source::from_vec(vec![1, 2, 3]).to(Sink::from_subscriber(subscriber));
    inner.run(&materializer).expect("the stream into the subscriber runs")
  });
  let f = source.run_with(&sum(), &mat).expect("the stream runs");
  assert_eq!(await_result(&f), 6);
}
