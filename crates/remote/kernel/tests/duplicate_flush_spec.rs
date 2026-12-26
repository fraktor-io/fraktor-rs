// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateFlushSpec.scala`
//! (Pekko v2.0.0, #443).

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::flush::{DuplicateFlushStage, FlushItem};

/// The upstream test has 3 lanes.
#[test]
fn duplicate_flush_messages() {
  for lanes in [1, 3, 5] {
    let mut stage = DuplicateFlushStage::new(lanes);
    stage.push(FlushItem::Flush { lane: 0 });
    stage.push(FlushItem::Message { lane: 0, payload: b"msg1".to_vec() });

    assert_eq!(flushes(&mut stage, lanes), every_lane(lanes));
    assert_eq!(stage.pull(), Some(FlushItem::Message { lane: 0, payload: b"msg1".to_vec() }));

    stage.push(FlushItem::Flush { lane: 0 });
    assert_eq!(flushes(&mut stage, lanes), every_lane(lanes));
    assert_eq!(stage.pull(), None);
  }
}

fn flushes(stage: &mut DuplicateFlushStage, lanes: usize) -> Vec<Option<FlushItem>> {
  (0..lanes).map(|_| stage.pull()).collect()
}

fn every_lane(lanes: usize) -> Vec<Option<FlushItem>> {
  (0..lanes).map(|lane| Some(FlushItem::Flush { lane })).collect()
}
