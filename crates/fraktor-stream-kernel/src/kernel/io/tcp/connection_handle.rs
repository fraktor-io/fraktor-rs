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

//! Materialized control handle and binding outcome of [`TcpConnectionStage`](super::TcpConnectionStage).

use alloc::boxed::Box;

use fraktor_stream_port::tcp::TcpConnectionPort;
use fraktor_stream_port::PortIoError;

use super::TcpStageSignal;
use crate::kernel::{
  error::StreamError,
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

pub(super) type ConnectOutcomeSlot = Arc<LockCell<Option<Result<(), StreamError>>>>;

/// Control handle and write-once binding outcome materialized by
/// [`TcpConnectionStage`](super::TcpConnectionStage).
#[derive(Clone)]
pub struct TcpConnectionHandle {
  callback: AsyncCallback<TcpStageSignal>,
  outcome: ConnectOutcomeSlot,
}

impl TcpConnectionHandle {
  pub(super) const fn new(callback: AsyncCallback<TcpStageSignal>, outcome: ConnectOutcomeSlot) -> Self {
    Self { callback, outcome }
  }

  /// Delivers the established [`TcpConnectionPort`] (`Tcp.Connected`).
  pub fn connect(&self, port: Box<dyn TcpConnectionPort>) {
    self.callback.invoke(TcpStageSignal::Connected(Some(port)));
  }

  /// Reports that the outbound connect attempt failed (`Tcp.CommandFailed`).
  pub fn fail_connect(&self, error: PortIoError) {
    self.callback.invoke(TcpStageSignal::ConnectFailed(error));
  }

  /// Drains pending events from the attached [`TcpConnectionPort`].
  pub fn poll_events(&self) {
    self.callback.invoke(TcpStageSignal::PollEvents);
  }

  /// Reports that the connection failed or terminated unexpectedly (`Terminated`).
  pub fn connection_lost(&self, error: PortIoError) {
    self.callback.invoke(TcpStageSignal::ConnectionLost(error));
  }

  /// Returns `true` once the binding outcome completed successfully.
  #[must_use]
  pub fn is_bound(&self) -> bool {
    self.outcome.with(|slot| matches!(slot, Some(Ok(()))))
  }

  /// Returns `true` once the binding outcome completed with a failure.
  #[must_use]
  pub fn is_failed(&self) -> bool {
    self.outcome.with(|slot| matches!(slot, Some(Err(_))))
  }

  /// Returns the write-once connection binding outcome, if completed.
  #[must_use]
  pub fn outcome(&self) -> Option<Result<(), StreamError>> {
    self.outcome.with(|slot| slot.clone())
  }
}

pub(super) fn complete_outcome_once(outcome: &ConnectOutcomeSlot, result: Result<(), StreamError>) {
  let rejected = outcome.with(|slot| if slot.is_some() { Some(result) } else { slot.replace(result) });
  drop(rejected);
}
