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

//! What happens when the subscriber has its subscription (`StreamLayout.scala:213-246`).

/// The step after `onSubscribe` of the subscriber has returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Establishment {
  /// The demand goes to the publisher from now on.
  Open,
  /// The publisher ended in the meantime, and the subscriber gets that end.
  End,
  /// The subscriber left in the meantime, or asked for nothing.
  Cancel,
}
