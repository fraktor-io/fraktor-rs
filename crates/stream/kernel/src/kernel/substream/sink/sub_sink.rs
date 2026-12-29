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

//! Sink half of a substream drained by a parent stage (`SubSink`, `StreamOfStreams.scala:777-886`).
use super::SubSinkPhase;
use crate::kernel::{
  error::StreamError,
  operators::SinkStage,
  shape::InletId,
  stage::{callback::AsyncCallback, CreateContext, InHandler, StageContext, StageLogic},
  substream::{SubstreamEvent, SubstreamMaterializedTwiceError},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};
use alloc::{borrow::Cow, boxed::Box, vec};
use core::{fmt, mem};
const IN: InletId = InletId::new(0);

/// Command a substream endpoint sends to the other side (`SubSink.Command`).
pub(crate) enum SubSinkCommand {
  RequestOne,
  Cancel(Option<StreamError>),
}
enum Status {
  Uninitialized,
  RequestOneScheduled,
  CancelScheduled(Option<StreamError>),
  Materialized(AsyncCallback<SubSinkCommand>),
}

struct Shared {
  name: Cow<'static, str>,
  status: LockCell<Status>,
}

/// Sink whose elements a parent stage receives through a [`SubSinkInlet`](super::SubSinkInlet)
/// (`SubSink`).
///
/// Commands the parent issues before materialization are kept, a cancellation overriding a
/// pending pull and a later cancellation keeping the first cause, and run once the sink starts. A second materialization fails with
/// [`SubstreamMaterializedTwiceError`].
pub struct SubSink<T> {
  shared: Arc<Shared>,
  parent: AsyncCallback<SubstreamEvent<T>>,
}
impl<T> Clone for SubSink<T> {
  fn clone(&self) -> Self {
    Self { shared: self.shared.clone(), parent: self.parent.clone() }
  }
}
impl<T: Send + 'static> fmt::Debug for SubSink<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SubSink").field("phase", &self.phase()).finish()
  }
}
impl<T: Send + 'static> SubSink<T> {
  pub(super) fn new(name: Cow<'static, str>, parent: AsyncCallback<SubstreamEvent<T>>) -> Self {
    Self { shared: Arc::new(Shared { name, status: LockCell::new(Status::Uninitialized) }), parent }
  }

  #[must_use]
  pub(crate) fn phase(&self) -> SubSinkPhase {
    self.shared.status.with(|status| match status {
      | Status::Uninitialized => SubSinkPhase::Uninitialized,
      | Status::RequestOneScheduled => SubSinkPhase::RequestOneScheduled,
      | Status::CancelScheduled(_) => SubSinkPhase::CancelScheduled,
      | Status::Materialized(_) => SubSinkPhase::Materialized,
    })
  }

  pub(super) fn pull_substream(&self) -> Result<(), StreamError> {
    let running = self.shared.status.with(|status| match status {
      | Status::Materialized(callback) => Ok(Some(callback.clone())),
      | Status::Uninitialized => {
        *status = Status::RequestOneScheduled;
        Ok(None)
      },
      | _ => Err(StreamError::from_message("RequestOne on a substream sink is illegal while a command is pending")),
    })?;
    if let Some(callback) = running {
      callback.invoke(SubSinkCommand::RequestOne);
    }
    Ok(())
  }

  pub(super) fn cancel_substream(&self, cause: Option<StreamError>) {
    let (running, cause) = self.shared.status.with(|status| match status {
      | Status::Materialized(callback) => (Some(callback.clone()), cause),
      | Status::CancelScheduled(_) => (None, cause),
      | _ => {
        *status = Status::CancelScheduled(cause);
        (None, None)
      },
    });
    if let Some(callback) = running {
      callback.invoke(SubSinkCommand::Cancel(cause));
    }
  }

  fn bind(&self, callback: AsyncCallback<SubSinkCommand>) -> Status {
    self.shared.status.with(|status| match status {
      | Status::Materialized(_) => Status::Materialized(callback),
      | _ => mem::replace(status, Status::Materialized(callback)),
    })
  }
}
struct Forward<T>(AsyncCallback<SubstreamEvent<T>>);
impl<T: Send + 'static> InHandler for Forward<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.invoke(SubstreamEvent::Element(cx.grab::<T>(IN)?));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.invoke(SubstreamEvent::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.invoke(SubstreamEvent::Fail(error));
    Ok(())
  }
}
fn run_command(cx: &mut StageContext<'_>, command: SubSinkCommand) -> Result<(), StreamError> {
  match command {
    | SubSinkCommand::RequestOne if !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) => {
      cx.pull(IN).map_err(StreamError::from_protocol)
    },
    | SubSinkCommand::RequestOne => Ok(()),
    | SubSinkCommand::Cancel(cause) => {
      cx.cancel_stage(cause);
      Ok(())
    },
  }
}
impl<T: Send + 'static> SinkStage for SubSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label("subSink");
    logic.set_in_handler(0, Box::new(Forward(self.parent.clone())));
    let sink = self.clone();
    logic.set_pre_start(move |cx| {
      let own = cx.async_callback(run_command);
      match sink.bind(own) {
        | Status::Uninitialized => Ok(()),
        | Status::RequestOneScheduled => run_command(cx, SubSinkCommand::RequestOne),
        | Status::CancelScheduled(cause) => run_command(cx, SubSinkCommand::Cancel(cause)),
        | Status::Materialized(_) => {
          cx.fail_stage(StreamError::from_error(SubstreamMaterializedTwiceError::sink(&sink.shared.name)));
          Ok(())
        },
      }
    });
    Ok((logic, NotUsed))
  }
}
