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

//! Port of `stream-tests/.../scaladsl/FlowBatchWeightedSpec.scala` (#1889).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{attributes::Attributes, operators::BatchStage};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

#[test]
fn not_aggregate_heavy_elements() {
  let batch = BatchStage::weighted(3, |_: &i32| 4, |i| i, |sum: &mut i32, i| *sum += i);
  let mut probe = LinearStreamProbe::<i32, i32>::manual(vec![Arc::new(batch)], &Attributes::none());
  probe.send_next(1);
  probe.send_next(2);
  probe.request_next(1);
  probe.send_next(3);
  probe.expect_no_message();
  probe.request(2).expect_next(2).expect_next(3);
  probe.cancel(None);
}
