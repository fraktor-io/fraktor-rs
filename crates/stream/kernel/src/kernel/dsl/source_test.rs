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

extern crate fraktor_actor;

use alloc::string::ToString;

use super::Source;
use crate::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  dsl::Sink,
  error::StreamError,
  graph_ops::GraphDsl,
  materializer::StreamMaterializer,
  stage::MaterializationEnv,
  sync::{Arc, LockCell},
};

struct Refuse;

impl Publisher<i32> for Refuse {
  fn subscribe(&self, _: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    Err(StreamError::from_message("second attachment failed"))
  }
}

struct Observer(LockCell<Option<StreamError>>);

impl Subscriber<i32> for Observer {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.0.with(|slot| *slot = Some(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn failed_attachment_rolls_back_only_the_direct_subscriptions_of_this_traversal() {
  for retained in [false, true] {
    let mat = StreamMaterializer::defaults();
    let unrelated = mat.create_fanout_publisher::<i32>(&Attributes::none()).unwrap();
    let env =
      if retained { MaterializationEnv::empty().with_materializer(mat.clone()) } else { MaterializationEnv::empty() };
    let first = ActorOutputBoundary::new();
    let observer = Arc::new(Observer(LockCell::new(None)));
    let mut builder = GraphDsl::new();
    for (source, subscriber) in [
      (Source::from_publisher(first.clone()), observer.clone()),
      (Source::from_publisher(Arc::new(Refuse)), Arc::new(Observer(LockCell::new(None)))),
    ] {
      let (out, left) = source.graph.add_to(&mut builder).unwrap();
      let (input, right) = Sink::from_subscriber(subscriber).graph().add_to(&mut builder).unwrap();
      builder.connect(out, input).unwrap();
      builder.discard(left).unwrap();
      builder.discard(right).unwrap();
    }
    let graph = builder.build_closed().unwrap();
    let error = graph.materialize_islands(&env).err().expect("second publisher must refuse");
    assert_eq!(error.to_string(), "second attachment failed");
    assert!(first.is_downstream_cancelled(), "first subscription still running");
    assert!(observer.0.with(|slot| slot.as_ref().is_some_and(|reason| reason.same_instance(&error))));
    assert_eq!(mat.retained_count(), 1, "only the unrelated stream remains");
    assert!(!unrelated.is_stage_failed());
  }
}
