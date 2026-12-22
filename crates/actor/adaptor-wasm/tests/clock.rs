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

//! Plays the host's event loop on a [`FakeHost`](crate::support::FakeHost).

use std::sync::atomic::Ordering;

use crate::support::FakeHost;

/// Takes the pump requests made since the last call; true if there were any.
pub fn take_pump_request(host: &FakeHost) -> bool {
  host.pumps.swap(0, Ordering::AcqRel) > 0
}

/// Moves the host's clock to the earliest deadline and returns the tokens due then.
pub fn advance_to_next_deadline(host: &FakeHost) -> Vec<u32> {
  let armed = host.armed.lock().unwrap();
  let Some(deadline) = armed.values().min().copied() else { return Vec::new() };
  let mut now = host.now.lock().unwrap();
  *now = (*now).max(deadline);
  armed.iter().filter(|(_, due)| **due <= *now).map(|(token, _)| *token).collect()
}
