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

//! How far the registration of a channel is.

/// How far the registration of a channel is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelPhase {
  /// No channel has the slot.
  Vacant,
  /// The channel can be used.
  Open,
  /// The host was asked to close the channel and has not said that it is closed.
  Closing,
}
