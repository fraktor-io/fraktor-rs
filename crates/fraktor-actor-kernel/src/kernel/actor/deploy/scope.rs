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

//! The scope a deployment assigns to the actors it creates.

/// The scope of a deployment that gives one.
///
/// Mirrors `org.apache.pekko.actor.Scope`, whose `LocalScope` is the scope of
/// the deployments this port builds. The original's `NoScopeGiven` is a
/// deployment's [`DeploySetting::NotGiven`](fraktor_actor_kernel_domain::actor::DeploySetting::NotGiven)
/// scope, and `LocalScope.withFallback` keeping itself is
/// [`DeploySetting::with_fallback`](fraktor_actor_kernel_domain::actor::DeploySetting::with_fallback)
/// on a given scope (`Deployer.scala:203, 214`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Scope {
  /// The actors are local to this system.
  Local,
}
