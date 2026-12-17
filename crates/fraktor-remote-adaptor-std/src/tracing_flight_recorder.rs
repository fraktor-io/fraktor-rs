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

//! `tracing-core`-backed [`RemoteFlightRecorderPort`] using a static callsite.

use std::sync::{
  atomic::{AtomicBool, AtomicU8, Ordering},
  OnceLock,
};

use fraktor_remote_port::RemoteFlightRecorderPort;
use tracing_core::{
  callsite::{self, Callsite},
  dispatcher,
  event::Event,
  field::{FieldSet, Value},
  identify_callsite,
  metadata::{Kind, Level, LevelFilter, Metadata},
  subscriber::Interest,
};

const FIELDS: [&str; 2] = ["event", "detail"];

struct StaticCallsite(AtomicU8, OnceLock<Metadata<'static>>);

impl Callsite for StaticCallsite {
  fn set_interest(&self, i: Interest) {
    let v = if i.is_never() {
      0
    } else if i.is_always() {
      2
    } else {
      1
    };
    self.0.store(v, Ordering::Release);
  }
  fn metadata(&self) -> &Metadata<'_> {
    self.1.get().expect("callsite initialized")
  }
}

fn emit(event: &str, detail: &str) {
  static SITE: OnceLock<&'static StaticCallsite> = OnceLock::new();
  static REGISTERED: AtomicBool = AtomicBool::new(false);
  let site = *SITE.get_or_init(|| {
    let s: &'static StaticCallsite = Box::leak(Box::new(StaticCallsite(AtomicU8::new(1), OnceLock::new())));
    let fs = FieldSet::new(&FIELDS, identify_callsite!(s));
    let meta = Metadata::new("remote", "fraktor_remote_adaptor_std", Level::INFO, None, None, None, fs, Kind::EVENT);
    s.1.set(meta).unwrap_or(());
    s
  });
  if REGISTERED.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok() {
    callsite::register(site);
  }
  let meta = site.metadata();
  if *meta.level() > LevelFilter::current() || site.0.load(Ordering::Acquire) == 0 {
    return;
  }
  let vals: [Option<&dyn Value>; 2] = [Some(&event), Some(&detail)];
  let set = meta.fields().value_set_all(&vals);
  dispatcher::get_default(|cur| {
    if site.0.load(Ordering::Acquire) == 2 || cur.enabled(meta) {
      cur.event(&Event::new(meta, &set));
    }
  });
}

/// Dispatches [`RemoteFlightRecorderPort`] events to the active `tracing-core` subscriber.
#[derive(Debug, Default, Clone, Copy)]
pub struct TracingFlightRecorder;

impl TracingFlightRecorder {
  /// Creates a new `tracing-core` flight recorder.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl RemoteFlightRecorderPort for TracingFlightRecorder {
  fn transport_lifecycle(&self, event: &str, detail: &str) {
    emit(event, detail);
  }
  fn handshake(&self, remote_address: &str, remote_uid: Option<u64>) {
    emit("handshake", &format!("{remote_address}:{remote_uid:?}"));
  }
  fn quarantine(&self, remote_address: &str, remote_uid: u64) {
    emit("quarantine", &format!("{remote_address}:{remote_uid}"));
  }
  fn compression_table_updated(&self, origin_uid: u64, version: u8) {
    emit("compression", &format!("{origin_uid}:{version}"));
  }
  fn transport_error(&self, remote_address: &str, reason: &str) {
    emit("transport_error", &format!("{remote_address}:{reason}"));
  }
}
