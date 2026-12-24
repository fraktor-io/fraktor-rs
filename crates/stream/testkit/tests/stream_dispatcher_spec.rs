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

//! Port of `stream-tests/.../StreamDispatcherSpec.scala` (#1888, #2787).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  materializer::StreamMaterializer,
};

#[test]
fn default_dispatcher_attribute_matches_materializer_default() {
  assert_eq!(DispatcherAttribute::DEFAULT_DISPATCHER, "pekko.actor.default-dispatcher");
  assert_eq!(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME, "pekko.stream.materializer.mailbox");

  let mat = StreamMaterializer::defaults();
  let disp = mat.default_attributes().mandatory_attribute::<DispatcherAttribute>().unwrap().dispatcher();
  assert_eq!(disp, DispatcherAttribute::DEFAULT_DISPATCHER);

  let blocking_mat = mat.with_attributes(Attributes::dispatcher("pekko.actor.default-blocking-io-dispatcher"));
  assert_eq!(
    blocking_mat.default_attributes().get::<DispatcherAttribute>().unwrap().dispatcher(),
    "pekko.actor.default-blocking-io-dispatcher"
  );
}
