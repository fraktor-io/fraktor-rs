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

//! Port of `stream-tests/.../scaladsl/FromMaterializationSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSink};

#[test]
fn source_from_materializer_exposes_inherited_attributes_and_handles_factory_failure() {
  let mat = StreamMaterializer::from_attributes(Attributes::dispatcher("mat-disp"));
  let src = Source::from_materializer(|_m, attrs| {
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    Ok(Source::single(disp))
  });
  let probe = src.to_mat(TestSink::probe()).add_attributes(Attributes::dispatcher("graph-disp")).run(&mat);
  probe.request(1);
  probe.expect_next(String::from("graph-disp"));
  probe.expect_complete();

  // Factory failure propagates as stream error
  let failing = Source::<i32>::from_materializer(|_m, _a| Err(StreamError::from_message("factory-boom")));
  let err_probe = failing.run_with(&TestSink::probe(), &mat);
  err_probe.expect_subscription();
  assert!(matches!(err_probe.expect_event(), SubscriberEvent::OnError(_)));
}

#[test]
fn flow_from_materializer_inner_attributes_override_outer_and_propagates_failure() {
  let mat = StreamMaterializer::defaults();
  let flow = Flow::<i32, i32, String>::from_materializer(|_m, inherited| {
    let outer = inherited.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    Ok(Flow::from_function(|x| x * 2, outer).with_attributes(Attributes::dispatcher("inner-disp")))
  });
  let (mut f, outer_seen) = flow.materialize_with_attrs(&mat, &Attributes::dispatcher("outer-disp")).unwrap();
  assert_eq!(outer_seen, "outer-disp");
  assert_eq!(f(21), 42);

  let failing = Flow::<i32, i32, ()>::from_materializer(|_m, _a| Err(StreamError::from_message("flow-boom")));
  assert!(failing.materialize_with_attrs(&mat, &Attributes::none()).is_err());
}

#[test]
fn sink_from_materializer_with_attrs_exposes_attributes_and_handles_failure() {
  let mat = StreamMaterializer::defaults();
  let sink = Sink::<i32, String>::from_materializer_with_attrs(|_m, attrs| {
    let seen = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    Ok(Sink::from_materializer(move |_up, _m| seen.clone()))
  });
  let out = Source::single(1).to_mat(sink).add_attributes(Attributes::dispatcher("sink-disp")).run(&mat).unwrap();
  assert_eq!(out, "sink-disp");

  let mat2 = StreamMaterializer::defaults();
  let failing = Sink::<i32, ()>::from_materializer_with_attrs(|_m, _a| Err(StreamError::from_message("sink-boom")));
  assert!(Source::single(1).run_with(&failing, &mat2).is_err());
  assert_eq!(mat2.retained_count(), 0);
}
