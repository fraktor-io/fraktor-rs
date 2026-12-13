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

//! Port of `stream-tests/.../scaladsl/FlowDispatcherSpec.scala` (#1888, GAP-SAR-004 #256).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  dsl::Flow,
  materializer::StreamMaterializer,
};

#[test]
fn flow_uses_default_or_custom_dispatcher_attribute() {
  let mat = StreamMaterializer::defaults();
  let default_flow = Flow::<i32, i32, String>::from_materializer(|_m, attrs| {
    Ok(Flow::from_function(|x| x, attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string()))
  });
  let (_f1, d1) = default_flow.materialize_with_attrs(&mat, &Attributes::none()).unwrap();
  assert_eq!(d1, DispatcherAttribute::DEFAULT_DISPATCHER);

  let custom_flow = Flow::<i32, i32, String>::from_materializer(|_m, attrs| {
    Ok(Flow::from_function(|x| x, attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string()))
  })
  .with_attributes(Attributes::dispatcher("custom-flow-dispatcher"));
  let (_f2, d2) = custom_flow.materialize_with_attrs(&mat, &Attributes::none()).unwrap();
  assert_eq!(d2, "custom-flow-dispatcher");
}
