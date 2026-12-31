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

//! The kill switch of a transport (`ArteryTransport.scala:337`, `643-645`, `672`).

use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
};

use super::TransportShutdownError;

/// Ends the streams of one transport when it shuts down.
///
/// The shutdown has two steps, with the flush ([`FlushOnShutdown`](crate::kernel::flush::FlushOnShutdown))
/// between them: after [`begin_shutdown`](Self::begin_shutdown) no stream starts any more, and
/// [`abort_streams`](Self::abort_streams) ends the running ones.
#[derive(Clone)]
pub struct TransportKillSwitch {
  switch: SharedKillSwitch,
  is_shutdown: Arc<AtomicBool>,
}

impl TransportKillSwitch {
  /// The kill switch of a transport that runs.
  #[must_use]
  pub fn new() -> Self {
    Self { switch: KillSwitches::shared("transportKillSwitch"), is_shutdown: Arc::new(AtomicBool::new(false)) }
  }

  /// Lets no stream start any more. Returns whether this call was the first one
  /// (`hasBeenShutdown.compareAndSet(false, true)`).
  #[must_use]
  pub fn begin_shutdown(&self) -> bool {
    !self.is_shutdown.swap(true, Ordering::AcqRel)
  }

  /// Whether the shutdown has begun.
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.is_shutdown.load(Ordering::Acquire)
  }

  /// Ends the running streams (`killSwitch.abort(ShutdownSignal)`).
  pub fn abort_streams(&self) {
    self.switch.abort(StreamError::from_error(TransportShutdownError));
  }

  /// Both steps in one, for a transport that goes without a flush. It may come after either of them.
  pub(in crate::kernel::artery) fn end_at_once(&self) {
    self.is_shutdown.store(true, Ordering::Release);
    self.abort_streams();
  }

  pub(in crate::kernel::artery) const fn switch(&self) -> &SharedKillSwitch {
    &self.switch
  }
}

impl Default for TransportKillSwitch {
  fn default() -> Self {
    Self::new()
  }
}
