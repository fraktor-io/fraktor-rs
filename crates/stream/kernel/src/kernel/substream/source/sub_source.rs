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

//! Source half of a substream fed by a parent stage (`SubSource`, `StreamOfStreams.scala:899-977`).
use super::SubSourcePhase;
use crate::kernel::{
  error::{StreamError, SubscriptionTimeoutError},
  operators::SourceStage,
  shape::OutletId,
  stage::{callback::AsyncCallback, CreateContext, OutHandler, StageContext, StageLogic},
  substream::{sink::SubSinkCommand, SubstreamEvent, SubstreamMaterializedTwiceError},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};
use alloc::{borrow::Cow, boxed::Box, format, vec};
use core::{fmt, time::Duration};
use fraktor_stream_domain::substream::TimeoutLength;
const OUT: OutletId = OutletId::new(0);
enum Status<T> {
  Uninitialized,
  Materialized(AsyncCallback<SubstreamEvent<T>>),
  Completed,
  Failed(StreamError),
  TimedOut(StreamError),
}

struct Shared<T> {
  name: Cow<'static, str>,
  status: LockCell<Status<T>>,
}

/// Source whose elements a parent stage pushes through a
/// [`SubSourceOutlet`](super::SubSourceOutlet) (`SubSource`).
///
/// It materializes once. A second materialization fails with
/// [`SubstreamMaterializedTwiceError`], and a materialization after the parent completed, failed
/// or timed it out replays that terminal signal instead of binding.
pub struct SubSource<T> {
  shared: Arc<Shared<T>>,
  parent: AsyncCallback<SubSinkCommand>,
}
impl<T> Clone for SubSource<T> {
  fn clone(&self) -> Self {
    Self { shared: self.shared.clone(), parent: self.parent.clone() }
  }
}
impl<T: Send + 'static> fmt::Debug for SubSource<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SubSource").field("phase", &self.phase()).finish()
  }
}
impl<T: Send + 'static> SubSource<T> {
  pub(super) fn new(name: Cow<'static, str>, parent: AsyncCallback<SubSinkCommand>) -> Self {
    Self { shared: Arc::new(Shared { name, status: LockCell::new(Status::Uninitialized) }), parent }
  }

  #[must_use]
  pub(crate) fn phase(&self) -> SubSourcePhase {
    self.shared.status.with(|status| match status {
      | Status::Uninitialized => SubSourcePhase::Uninitialized,
      | Status::Materialized(_) => SubSourcePhase::Materialized,
      | Status::Completed => SubSourcePhase::Completed,
      | Status::Failed(_) => SubSourcePhase::Failed,
      | Status::TimedOut(_) => SubSourcePhase::TimedOut,
    })
  }

  pub(in crate::kernel::substream) fn request_one(&self) {
    self.parent.invoke(SubSinkCommand::RequestOne);
  }

  pub(super) fn push_substream(&self, element: T) -> Result<(), StreamError> {
    let running = self.shared.status.with(|status| match status {
      | Status::Materialized(callback) => Some(callback.clone()),
      | _ => None,
    });
    let callback = running.ok_or_else(|| StreamError::from_message("cannot push to an unmaterialized substream"))?;
    callback.invoke(SubstreamEvent::Element(element));
    Ok(())
  }

  pub(super) fn terminate(&self, error: Option<StreamError>) {
    let running = self.shared.status.with(|status| match status {
      | Status::Materialized(callback) => Some(callback.clone()),
      | Status::Uninitialized => {
        *status = error.clone().map_or(Status::Completed, Status::Failed);
        None
      },
      | _ => None,
    });
    if let Some(callback) = running {
      callback.invoke(error.map_or(SubstreamEvent::Complete, SubstreamEvent::Fail));
    }
  }

  pub(super) fn timeout(&self, after: Duration) -> bool {
    let error = StreamError::from_error(SubscriptionTimeoutError::new(format!(
      "Substream Source({}) has not been materialized in {}",
      self.shared.name,
      TimeoutLength::from(after)
    )));
    let rejected = self.shared.status.with(|status| {
      if matches!(status, Status::Uninitialized) {
        *status = Status::TimedOut(error);
        None
      } else {
        Some(error)
      }
    });
    rejected.is_none()
  }

  fn bind(&self, callback: AsyncCallback<SubstreamEvent<T>>) -> Option<Option<StreamError>> {
    let (rejected, outcome) = self.shared.status.with(|status| match status {
      | Status::Uninitialized => {
        *status = Status::Materialized(callback);
        (None, None)
      },
      | Status::Materialized(_) => (
        Some(callback),
        Some(Some(StreamError::from_error(SubstreamMaterializedTwiceError::source(&self.shared.name)))),
      ),
      | Status::Completed => (Some(callback), Some(None)),
      | Status::Failed(error) | Status::TimedOut(error) => (Some(callback), Some(Some(error.clone()))),
    });
    drop(rejected);
    outcome
  }
}
struct Demand<T>(SubSource<T>);
impl<T: Send + 'static> OutHandler for Demand<T> {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.request_one();
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.parent.invoke(SubSinkCommand::Cancel(cause));
    Ok(())
  }
}
impl<T: Send + 'static> SourceStage for SubSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("subSource");
    logic.set_out_handler(0, Box::new(Demand(self.clone())));
    let source = self.clone();
    logic.set_pre_start(move |cx| {
      let own = cx.async_callback(|cx, event: SubstreamEvent<T>| {
        match event {
          | SubstreamEvent::Element(element) => cx.push(OUT, element).map_err(StreamError::from_protocol)?,
          | SubstreamEvent::Complete => cx.complete_stage(),
          | SubstreamEvent::Fail(error) => cx.fail_stage(error),
        }
        Ok(())
      });
      match source.bind(own) {
        | None => {},
        | Some(None) => cx.complete_stage(),
        | Some(Some(error)) => cx.fail_stage(error),
      }
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}
