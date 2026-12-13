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

//! The stage a kill switch hands out (`KillableGraphStageLogic`, `UniqueKillSwitchStage`,
//! `SharedKillSwitchFlow`, `KillSwitch.scala:65-102,295-320`).

use alloc::{boxed::Box, string::String, vec};
use core::marker::PhantomData;

use super::{kill_switch_handler::KillSwitchHandler, KillSwitchOutcome, TerminationSignal};
use crate::kernel::{
  attributes::Attributes,
  operators::FlowStage,
  stage::{StageContext, StageLogic},
  sync::Arc,
};

/// A flow that passes elements through until its kill switch is triggered, and then
/// completes (`shutdown`) or fails (`abort`).
///
/// The stage registers on the switch's [`TerminationSignal`] when it is materialized and
/// unregisters when it stops or its logic is dropped. A stage materialized after the switch was
/// triggered ends as soon as it starts.
pub struct KillSwitchFlow<T> {
  signal: Arc<TerminationSignal>,
  label: String,
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> KillSwitchFlow<T> {
  pub(crate) fn new(signal: Arc<TerminationSignal>, label: String) -> Self {
    Self { signal, label, _element: PhantomData }
  }
}

fn on_switch(cx: &mut StageContext<'_>, outcome: KillSwitchOutcome) {
  match outcome {
    | Ok(()) => cx.complete_stage(),
    | Err(error) => cx.fail_stage(error),
  }
}

impl<T: Send + 'static> FlowStage for KillSwitchFlow<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(self.label);
    logic.set_cancellation_strategy(inherited.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(KillSwitchHandler::<T>::new()));
    logic.set_out_handler(0, Box::new(KillSwitchHandler::<T>::new()));
    let callback = logic.async_callback(|cx, outcome: KillSwitchOutcome| {
      on_switch(cx, outcome);
      Ok(())
    });
    let listener = self.signal.create_listener(callback);
    let signal = self.signal;
    logic.set_pre_start(move |cx| {
      if let Some(outcome) = signal.outcome() {
        on_switch(cx, outcome);
      }
      Ok(())
    });
    if let Some(listener) = listener {
      logic.set_post_stop(move || drop(listener));
    }
    logic
  }
}
