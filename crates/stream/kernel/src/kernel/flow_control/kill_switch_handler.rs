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

//! The pass-through handlers of flow and bidirectional kill switch stages
//! (`KillSwitch.scala:94-95,127-146,307-308`).

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::marker::PhantomData;

use super::{termination_listener::TerminationListener, KillSwitchOutcome, TerminationSignal};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

fn on_switch(cx: &mut StageContext<'_>, outcome: KillSwitchOutcome) {
  match outcome {
    | Ok(()) => cx.complete_stage(),
    | Err(error) => cx.fail_stage(error),
  }
}

fn attach_signal(logic: &mut StageLogic, signal: Arc<TerminationSignal>) {
  let callback = logic.async_callback(|cx, outcome: KillSwitchOutcome| {
    on_switch(cx, outcome);
    Ok(())
  });
  let listener_slot: Arc<LockCell<Option<TerminationListener>>> = Arc::new(LockCell::new(None));
  let start_slot = listener_slot.clone();
  let stop_slot = listener_slot;
  logic.set_pre_start(move |cx| {
    if let Some(listener) = signal.create_listener(callback) {
      let previous = start_slot.with(|slot| slot.replace(listener));
      drop(previous);
    } else if let Some(outcome) = signal.outcome() {
      on_switch(cx, outcome);
    }
    Ok(())
  });
  logic.set_post_stop(move || {
    let listener = stop_slot.with(Option::take);
    drop(listener);
  });
}

pub(crate) fn build_kill_switch_logic<T: Send + 'static>(
  signal: Arc<TerminationSignal>,
  label: String,
  in_conn: usize,
  out_conn: usize,
  inherited: &Attributes,
) -> StageLogic {
  let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
  logic.set_label(label);
  logic.set_attributes(inherited);
  logic.set_in_handler(0, Box::new(KillSwitchHandler::<T>::new()));
  logic.set_out_handler(0, Box::new(KillSwitchHandler::<T>::new()));
  attach_signal(&mut logic, signal);
  logic
}

pub(crate) fn build_bidi_kill_switch_logic<T1: Send + 'static, T2: Send + 'static>(
  signal: Arc<TerminationSignal>,
  label: String,
  in_connections: Vec<usize>,
  out_connections: Vec<usize>,
  inherited: &Attributes,
) -> StageLogic {
  let mut logic = StageLogic::new(in_connections, out_connections);
  logic.set_label(label);
  logic.set_attributes(inherited);
  logic.set_in_handler(0, Box::new(BidiChannelHandler::<T1>::new(0)));
  logic.set_out_handler(0, Box::new(BidiChannelHandler::<T1>::new(0)));
  logic.set_in_handler(1, Box::new(BidiChannelHandler::<T2>::new(1)));
  logic.set_out_handler(1, Box::new(BidiChannelHandler::<T2>::new(1)));
  attach_signal(&mut logic, signal);
  logic
}

/// Passes every element through unmodified.
pub(crate) struct KillSwitchHandler<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> KillSwitchHandler<T> {
  pub(crate) const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

impl<T: Send + 'static> InHandler for KillSwitchHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_boxed::<T>(InletId::new(0))?;
    cx.push_any(OutletId::new(0), element).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> OutHandler for KillSwitchHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

/// Passes elements through one direction of a bidirectional kill switch while letting the other
/// direction remain open on independent termination (`KillSwitch.scala:129-145`).
struct BidiChannelHandler<T> {
  index: usize,
  _element: PhantomData<fn() -> T>,
}

impl<T> BidiChannelHandler<T> {
  const fn new(index: usize) -> Self {
    Self { index, _element: PhantomData }
  }
}

impl<T: Send + 'static> InHandler for BidiChannelHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_boxed::<T>(InletId::new(self.index))?;
    cx.push_any(OutletId::new(self.index), element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(OutletId::new(self.index));
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail(OutletId::new(self.index), error);
    Ok(())
  }
}

impl<T: Send + 'static> OutHandler for BidiChannelHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(self.index)).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(self.index), cause);
    Ok(())
  }
}
