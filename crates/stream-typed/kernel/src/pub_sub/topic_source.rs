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

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  pubsub::topic::{Topic, TopicCommand},
};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use crate::actor_source::TypedActorRefSource;

/// Reusable source built by [`PubSub::source`](super::PubSub::source).
#[derive(Clone)]
pub struct TopicSource<T> {
  pub(super) topic: ActorRef<TopicCommand<T>>,
  pub(super) source: TypedActorRefSource<T>,
}

impl<T: Clone + Send + Sync + 'static> SourceStage for TopicSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, subscriber) = self.source.create_logic_and_materialized_value(out_conn, cx)?;
    self.topic.tell(Topic::subscribe(subscriber));
    Ok((logic, NotUsed))
  }
}
