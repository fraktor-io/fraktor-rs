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

//! Outcome of intercepting a classic actor timer envelope.

use crate::kernel::message::Message;

/// The result of checking an incoming timer envelope against the actor's
/// active timers (`TimerSchedulerImpl.scala:133-159`).
pub(crate) enum TimerInterceptOutcome {
  /// The timer is active and matches both owner and generation; deliver the
  /// unwrapped user message.
  Deliver(Message),
  /// No active timer is registered under the envelope's key.
  Removed,
  /// A timer with the same key is active, but the envelope came from an
  /// earlier restarted instance of the actor.
  OldInstance,
  /// The key and owner match, but the timer was replaced by a newer
  /// generation.
  OldGeneration { expected: u64 },
}
