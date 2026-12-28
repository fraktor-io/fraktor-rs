// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the decoder does with an envelope whose recipient it looked up (Codecs.scala:524-560,605-627).

/// Disposition of an envelope after a lookup of its recipient.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipientRetryAction {
  /// Pass the envelope on with the reference that the lookup gave.
  Forward,
  /// Keep the envelope and look its recipient up again after the retry interval.
  Wait {
    /// How many more times a failed lookup may be repeated after the next one.
    attempts_left: u32,
  },
  /// Pass the envelope on to the empty reference, and never wait for this recipient again.
  Ban,
}
