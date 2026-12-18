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

//! `expand` supervises a panic raised while turning the expander's result into an iterator, as
//! Pekko's `extrapolate(elem)` failure (`Ops.scala:1235-1246`) (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt, vec};

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, operators::expand::ExpandStage, supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

#[derive(Debug)]
struct Boom;

impl fmt::Display for Boom {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("boom")
  }
}

impl Error for Boom {}

/// Yields `[i, i * 10]`, but panics in `into_iter` for 2.
struct PanickyIntoIter(i32);

impl IntoIterator for PanickyIntoIter {
  type IntoIter = vec::IntoIter<i32>;
  type Item = i32;

  fn into_iter(self) -> Self::IntoIter {
    assert_ne!(self.0, 2, "into_iter failed");
    vec![self.0, self.0 * 10].into_iter()
  }
}

/// `PanickyIntoIter` with `Result` items for `try_new`.
struct PanickyTryIntoIter(i32);

impl IntoIterator for PanickyTryIntoIter {
  type IntoIter = vec::IntoIter<Result<i32, Boom>>;
  type Item = Result<i32, Boom>;

  fn into_iter(self) -> Self::IntoIter {
    assert_ne!(self.0, 2, "into_iter failed");
    vec![Ok(self.0), Ok(self.0 * 10)].into_iter()
  }
}

fn resumes_and_keeps_the_current_iterator(stage: ExpandStage<i32, i32>) {
  let stage = stage.with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let mut probe = LinearStreamProbe::<i32, i32>::manual(vec![Arc::new(stage)], &Attributes::none());
  probe.send_next(1);
  probe.request_next(1);
  probe.send_next(2);
  probe.request_next(10);
  probe.send_next(3);
  probe.request_next(3);
  probe.cancel(None);
}

#[test]
fn expand_resumes_when_into_iter_panics() {
  resumes_and_keeps_the_current_iterator(ExpandStage::new(PanickyIntoIter));
}

#[test]
fn try_expand_resumes_when_into_iter_panics() {
  resumes_and_keeps_the_current_iterator(ExpandStage::try_new(|i: i32| Ok::<_, Boom>(PanickyTryIntoIter(i))));
}
