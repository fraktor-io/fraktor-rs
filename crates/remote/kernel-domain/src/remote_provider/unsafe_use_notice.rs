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

//! What the start says about remote watch and deployment without a cluster.

/// The line of `warnIfUseUnsafeWithoutCluster` (`RemoteActorRefProvider.scala:350-359`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsafeUseNotice {
  /// A cluster is in use, and there is nothing to say.
  Silent,
  /// The features are on although no cluster is in use.
  EnabledAnyway,
  /// No cluster is in use, and the features are off.
  ClusterRecommended,
}
