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

//! What a consumer tells its hub (`Hub.scala:565-572`).

pub(super) enum HubEvent {
  /// A consumer has put itself into the registrations.
  RegistrationPending,
  /// The consumer has stopped after it read up to `last`.
  Unregister { id: u64, previous: u32, last: u32 },
  /// The consumer has read another half buffer since `previous`.
  Advance { id: u64, previous: u32 },
  /// The consumer has read everything up to `current` and waits.
  NeedWakeup { id: u64, previous: u32, current: u32 },
}
