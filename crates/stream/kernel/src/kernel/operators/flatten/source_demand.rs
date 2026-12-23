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

//! What a flatten stage wants from an inner source.

/// Tells an inner source of a flatten stage whether it may give an element, like the state of a
/// pulled inlet (`GraphStage.scala:1749-1754`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceDemand {
  /// The stage has not asked for an element. The source may only report its end or its failure.
  Idle,
  /// The stage waits for one element. Every poll passes this value until the element arrives, so
  /// it does not count the requests.
  Asked,
}
