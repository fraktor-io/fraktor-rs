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

//! `recoverWith` / `recoverWithRetries` operator (`Ops.scala:2355-2435`).

use alloc::{boxed::Box, vec};

use fraktor_stream_kernel_domain::supervision::RecoverWithBudget;

use super::{recover_source::RecoverSourceKind, RecoverSource};
use crate::kernel::operators::{FlowStage, TypedFlowStage};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

type BoxedRecoverWithFn<T> = Box<dyn Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync>;
type RecoverWithFn<T> = Arc<dyn Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync>;
type SwitchedIter<T> = Box<dyn Iterator<Item = Result<T, StreamError>> + Send>;

/// Switches to an alternative source on a matching upstream failure, at most `max_retries`
/// times (negative means unlimited, `Flow.recoverWithRetries`).
pub struct RecoverWithStage<T> {
  max_retries: i32,
  pf: RecoverWithFn<T>,
  attributes: Attributes,
}

impl<T> Clone for RecoverWithStage<T> {
  fn clone(&self) -> Self {
    Self { max_retries: self.max_retries, pf: self.pf.clone(), attributes: self.attributes.clone() }
  }
}

impl<T: Send + 'static> RecoverWithStage<T> {
  /// `recoverWith(pf)`: unlimited retries (`Flow.scala:1084`).
  #[must_use]
  pub fn new(pf: impl Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync + 'static) -> Self {
    Self::with_retries(-1, pf)
  }

  /// `recoverWithRetries(max_retries, pf)`.
  #[must_use]
  pub fn with_retries(
    max_retries: i32,
    pf: impl Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedRecoverWithFn<T> = Box::new(pf);
    Self { max_retries, pf: Arc::from(boxed), attributes: Attributes::none() }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

/// State shared by the in and out handlers; taken out of the lock before user code runs.
struct RecoverWithCore<T> {
  pf: RecoverWithFn<T>,
  budget: RecoverWithBudget,
  switched: Option<SwitchedIter<T>>,
  peeked: Option<T>,
}

/// Outcome of pulling the switched alternative source.
enum Advance {
  /// Nothing more to do until the next downstream pull.
  Idle,
  /// The alternative source failed; recover from this error again.
  Failed(StreamError),
}

impl<T: Send + 'static> RecoverWithCore<T> {
  /// Recovers from `error`, iterating over immediately failing alternatives instead of
  /// recursing (`Ops.scala:2373-2414`, `@tailrec onFailure`).
  fn on_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut error = error;
    loop {
      if !self.budget.can_retry() {
        cx.fail_stage(error);
        return Ok(());
      }
      let pf = &self.pf;
      let source = match StreamError::catching(|| pf(&error)) {
        | Ok(Some(source)) => source,
        | Ok(None) => {
          cx.fail_stage(error);
          return Ok(());
        },
        | Err(panic) => {
          cx.fail_stage(panic);
          return Ok(());
        },
      };
      let kind = match source.materialize_kind() {
        | Ok(kind) => kind,
        | Err(panic) => {
          cx.fail_stage(panic);
          return Ok(());
        },
      };
      match kind {
        | RecoverSourceKind::Empty => {
          cx.complete_stage();
          return Ok(());
        },
        | RecoverSourceKind::Presented(elements) => {
          cx.emit_multiple(OutletId::new(0), elements).map_err(StreamError::from_protocol)?;
          cx.complete_stage();
          return Ok(());
        },
        | RecoverSourceKind::Failed(next) => {
          self.record_attempt();
          error = next;
        },
        | RecoverSourceKind::MaterializationFailure(mat_error) => {
          self.record_attempt();
          cx.fail_stage(mat_error);
          return Ok(());
        },
        | RecoverSourceKind::Switched(elements) => {
          self.record_attempt();
          self.switched = Some(elements);
          self.peeked = None;
          match self.advance(cx)? {
            | Advance::Idle => return Ok(()),
            | Advance::Failed(next) => error = next,
          }
        },
      }
    }
  }

  fn record_attempt(&mut self) {
    if let Ok(next) = self.budget.record_retry() {
      self.budget = next;
    }
  }

  /// Reads the next item of the switched source, ending the switch on termination.
  fn next_switched(&mut self) -> Option<Result<T, StreamError>> {
    let elements = self.switched.as_mut()?;
    let item = match StreamError::catching(|| elements.next()) {
      | Ok(item) => item,
      | Err(panic) => Some(Err(panic)),
    };
    if !matches!(item, Some(Ok(_))) {
      self.switched = None;
    }
    item
  }

  /// Pushes one element of the switched source when downstream has demand, then looks one
  /// element ahead so that the end of the source completes the stage without further demand.
  fn advance(&mut self, cx: &mut StageContext<'_>) -> Result<Advance, StreamError> {
    if !cx.is_available_out(OutletId::new(0)) {
      return Ok(Advance::Idle);
    }
    let element = match self.peeked.take() {
      | Some(element) => element,
      | None => match self.next_switched() {
        | Some(Ok(element)) => element,
        | Some(Err(error)) => return Ok(Advance::Failed(error)),
        | None => {
          cx.complete_stage();
          return Ok(Advance::Idle);
        },
      },
    };
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
    match self.next_switched() {
      | Some(Ok(next)) => self.peeked = Some(next),
      | Some(Err(error)) => return Ok(Advance::Failed(error)),
      | None => cx.complete_stage(),
    }
    Ok(Advance::Idle)
  }

  fn drive(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.advance(cx)? {
      | Advance::Idle => Ok(()),
      | Advance::Failed(error) => self.on_failure(cx, error),
    }
  }

  fn is_switched(&self) -> bool {
    self.switched.is_some() || self.peeked.is_some()
  }
}

type SharedCore<T> = Arc<LockCell<Option<RecoverWithCore<T>>>>;

fn take_core<T>(shared: &SharedCore<T>) -> Result<RecoverWithCore<T>, StreamError> {
  shared.with(Option::take).ok_or_else(|| StreamError::from_message("recoverWith state is re-entered"))
}

fn restore_core<T>(shared: &SharedCore<T>, core: RecoverWithCore<T>) {
  let previous = shared.with(|slot| slot.replace(core));
  drop(previous);
}

struct RecoverWithInHandler<T> {
  shared: SharedCore<T>,
}

impl<T: Send + 'static> InHandler for RecoverWithInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab_boxed::<T>(InletId::new(0))?;
    cx.push_any(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut core = take_core(&self.shared)?;
    let outcome = core.on_failure(cx, error);
    restore_core(&self.shared, core);
    outcome
  }
}

struct RecoverWithOutHandler<T> {
  shared: SharedCore<T>,
}

impl<T: Send + 'static> OutHandler for RecoverWithOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut core = take_core(&self.shared)?;
    let outcome =
      if core.is_switched() { core.drive(cx) } else { cx.pull(InletId::new(0)).map_err(StreamError::from_protocol) };
    restore_core(&self.shared, core);
    outcome
  }
}

impl<T: Send + 'static> TypedFlowStage for RecoverWithStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for RecoverWithStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let core = RecoverWithCore {
      pf: self.pf.clone(),
      budget: RecoverWithBudget::new(self.max_retries),
      switched: None,
      peeked: None,
    };
    let shared: SharedCore<T> = Arc::new(LockCell::new(Some(core)));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("recoverWith");
    logic.set_attributes(&effective);
    logic.set_in_handler(0, Box::new(RecoverWithInHandler { shared: shared.clone() }));
    logic.set_out_handler(0, Box::new(RecoverWithOutHandler { shared }));
    Ok((logic, NotUsed))
  }
}
