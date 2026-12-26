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

//! Keys of the timers the remote kernel schedules.

/// A timer the kernel owns; scheduling a key again replaces the earlier timer of that key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TimerKey {
  /// `HandshakeTimeout` (`Handshake.scala:56`).
  HandshakeTimeout,
  /// `HandshakeRetryTick` (`Handshake.scala:57`).
  HandshakeRetry,
  /// `InjectHandshakeTick` (`Handshake.scala:58`).
  InjectHandshake,
  /// `LivenessProbeTick` (`Handshake.scala:59`).
  LivenessProbe,
  /// The resend of a compression-table advertisement (`InboundCompressions.scala:544-575`).
  AdvertisementResend,
  /// Periodic actor-ref compression-table advertisement (`Codecs.scala:407-412`).
  AdvertiseActorRefs,
  /// Periodic class-manifest compression-table advertisement (`Codecs.scala:413-418`).
  AdvertiseManifests,
  /// The one-second tick that adapts the compression hit sampling (`Codecs.scala:408-409,580-595`).
  SamplingTick,
}
