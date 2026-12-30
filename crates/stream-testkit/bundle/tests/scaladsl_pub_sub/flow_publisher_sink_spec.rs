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

//! Port of `stream-tests/.../scaladsl/FlowPublisherSinkSpec.scala`.
//!
//! `JavaFlowSupport` only converts between `java.util.concurrent.Flow` and the interfaces of Reactive Streams, and
//! then calls the factories of `Source` and `Sink` (`JavaFlowSupport.scala:50-52,62-64,126-133`). There is one pair
//! of traits here, so the cases call these factories directly.

extern crate fraktor_actor;

use super::{elements_through_subscriber_and_publisher, run_sum_in_materialized_value};
use crate::{stage_blueprint::await_result, stream_system::StreamSystem};

/// `FlowPublisherSinkSpec.scala:26-32`.
#[test]
fn work_with_subscriber_source() {
  let mat = StreamSystem::start();
  assert_eq!(elements_through_subscriber_and_publisher(&mat), (1..=100).collect::<Vec<_>>());
}

/// `FlowPublisherSinkSpec.scala:34-41`.
#[test]
fn be_able_to_use_publisher_in_materialized_value_transformation() {
  let mat = StreamSystem::start();
  assert_eq!(await_result(&run_sum_in_materialized_value(&mat)), 6);
}
