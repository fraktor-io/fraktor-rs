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

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  operators::{FlowStage, LogStage, TypedFlowStage},
  stage::{CancellationStrategy, CreateContext, StageLogic},
};

#[derive(Clone)]
struct ObservedLog(Arc<Mutex<Vec<StreamError>>>);

impl TypedFlowStage for ObservedLog {
  type In = i32;
  type Out = i32;
}

impl FlowStage for ObservedLog {
  type Mat = ();

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, ()), StreamError> {
    let (mut logic, _) = LogStage::<i32>::new("abort").create_logic_and_materialized_value(input, output, cx)?;
    let errors = self.0.clone();
    logic.set_boundary_abort(move |err| errors.lock().unwrap().push(err));
    Ok((logic, ()))
  }
}

#[derive(Default)]
struct Observer {
  sub:           Mutex<Option<Arc<dyn Subscription>>>,
  notifications: AtomicUsize,
}

impl Subscriber<i32> for Observer {
  fn on_subscribe(&self, sub: Arc<dyn Subscription>) {
    *self.sub.lock().unwrap() = Some(sub.clone());
    sub.request(1);
  }

  fn on_next(&self, _: i32) {
    self.notifications.fetch_add(1, Ordering::SeqCst);
  }

  fn on_error(&self, _: StreamError) {
    self.notifications.fetch_add(1, Ordering::SeqCst);
  }

  fn on_complete(&self) {
    self.notifications.fetch_add(1, Ordering::SeqCst);
  }
}

pub(crate) fn cancellation_failure(mat: &StreamMaterializer, delay: Duration) -> StreamError {
  let upstream = ActorOutputBoundary::<i32>::new();
  let cancels = Arc::new(AtomicUsize::new(0));
  let count = cancels.clone();
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
    }),
  );
  let aborted = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::new(Observer::default());
  let attrs =
    Attributes::cancellation_strategy(CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage));
  let () = Source::from_publisher(upstream.clone())
    .via_stage(ObservedLog(aborted.clone()))
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(observer.clone()), mat);
  let sub = observer.sub.lock().unwrap().take().unwrap();
  sub.cancel();
  assert_eq!(aborted.lock().unwrap().len(), 1);
  sub.cancel();
  sub.request(1);
  upstream.offer_upstream(42);
  upstream.complete_upstream();
  assert_eq!(cancels.load(Ordering::SeqCst), 1);
  assert_eq!(observer.notifications.load(Ordering::SeqCst), 0);
  let mut errors = aborted.lock().unwrap();
  assert_eq!(errors.len(), 1);
  errors.pop().unwrap()
}
