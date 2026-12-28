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

//! What a failure detector publishes on the event stream of a system.

use std::{
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogEvent, Warning},
  },
  event::EventClass,
  message::Message,
};

/// The warnings since the last look.
pub(crate) struct Warnings(Arc<Mutex<Vec<Warning>>>);

impl Warnings {
  /// Collects the warnings that are published on the event stream of `system` from now on.
  pub(crate) fn of(system: &mut ActorSystem) -> Self {
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let received = Arc::clone(&warnings);
    let subscriber = system.function_ref("warnings", move |_, message: Message| {
      received.lock().expect("warnings").extend(message.downcast_ref::<Warning>().cloned());
    });
    assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<Warning>()));
    Self(warnings)
  }

  pub(crate) fn take(&self) -> Vec<Warning> {
    mem::take(&mut *self.0.lock().expect("warnings"))
  }

  /// The address and the interval of each warning.
  pub(crate) fn take_named(&self) -> Vec<(String, u64)> {
    self.take().iter().map(Self::address_and_interval).collect()
  }

  pub(crate) fn address_and_interval(warning: &Warning) -> (String, u64) {
    let text = warning.message().expect("a text");
    let rest = text.strip_prefix("heartbeat interval is growing too large for address ").expect("the warning of Pekko");
    let (address, interval) = rest.split_once(": ").expect("an address");
    let interval = interval.strip_suffix(" millis").expect("milliseconds");
    (address.to_owned(), interval.parse().expect("a number"))
  }
}
