// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Delivery and termination of one materialized typed sink (ActorRefSinkStage.scala:56-80).

use alloc::sync::Arc;
use core::any::Any;

use fraktor_actor_typed::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  shape::InletId,
  stage::{InHandler, StageContext},
  sync::LockCell,
};
use fraktor_stream_kernel_domain::actor_interop::TerminalSignal;

use super::typed_actor_ref_sink::FailureFn;

const IN: InletId = InletId::new(0);

pub(super) struct TypedActorRefSinkCore<T> {
  target: ActorRef<T>,
  complete: T,
  failure: FailureFn<T>,
  terminal: Arc<LockCell<TerminalSignal>>,
}

impl<T: Any + Clone + Send + Sync> TypedActorRefSinkCore<T> {
  pub(super) fn new(target: ActorRef<T>, complete: T, failure: FailureFn<T>) -> Self {
    Self { target, complete, failure, terminal: Arc::new(LockCell::new(TerminalSignal::new())) }
  }

  pub(super) fn stop_handler(&self, label: &'static str) -> impl FnOnce() + Send + 'static {
    let terminal = self.terminal.clone();
    let target = self.target.clone();
    let failure = self.failure.clone();
    move || {
      if terminal.with(|signal| signal.abrupt_on_post_stop()) {
        target.tell(failure(StreamError::from_error(AbruptStageTerminationError::new(label))));
      }
    }
  }
}

impl<T: Any + Clone + Send + Sync> InHandler for TypedActorRefSinkCore<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.target.tell(cx.grab::<T>(IN)?);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.terminal.with(TerminalSignal::signal);
    self.target.tell(self.complete.clone());
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.terminal.with(TerminalSignal::signal);
    self.target.tell((self.failure)(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}
