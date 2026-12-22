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

//! Deterministic in-memory [`RemoteFlightRecorderPort`] for verification and diagnostics.

use std::sync::{Mutex, PoisonError};

use fraktor_remote_port::RemoteFlightRecorderPort;

/// Captures [`RemoteFlightRecorderPort`] events in arrival order.
#[derive(Debug, Default)]
pub struct RecordingFlightRecorder(Mutex<Vec<String>>);

impl RecordingFlightRecorder {
  /// Creates an empty recorder.
  #[must_use]
  pub fn new() -> Self {
    Self(Mutex::new(Vec::new()))
  }

  /// Returns a snapshot of all recorded events in order.
  #[must_use]
  pub fn events(&self) -> Vec<String> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }

  fn push(&self, entry: String) {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).push(entry);
  }
}

impl RemoteFlightRecorderPort for RecordingFlightRecorder {
  fn transport_lifecycle(&self, event: &str, detail: &str) {
    self.push(format!("{event}:{detail}"));
  }
  fn handshake(&self, remote_address: &str, remote_uid: Option<u64>) {
    self.push(format!("handshake:{remote_address}:{remote_uid:?}"));
  }
  fn quarantine(&self, remote_address: &str, remote_uid: u64) {
    self.push(format!("quarantine:{remote_address}:{remote_uid}"));
  }
  fn compression_table_updated(&self, origin_uid: u64, version: u8) {
    self.push(format!("compression:{origin_uid}:{version}"));
  }
  fn transport_error(&self, remote_address: &str, reason: &str) {
    self.push(format!("transport_error:{remote_address}:{reason}"));
  }
}
