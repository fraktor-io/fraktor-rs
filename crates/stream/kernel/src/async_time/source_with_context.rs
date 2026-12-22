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

//! Source whose elements carry a context (`SourceWithContext`, `SourceWithContext.scala:109-200`).

use super::FlowWithContext;

/// The context operators applied to a source of raw `T` elements, emitting `(Out, Ctx)`
/// pairs (`SourceWithContext[Out, Ctx, Mat]`).
///
/// Pekko's `SourceWithContext` and `FlowWithContext` share their operators
/// (`FlowWithContextOps`); here both are the same pipeline, which reads the stage's raw
/// input `T`. Start one with [`FlowWithContext::as_source_with_context`] (`Source.asSourceWithContext`)
/// or [`FlowWithContext::from_tuples`] (`SourceWithContext.fromTuples`); the stage it builds
/// emits the pairs, which is `asSource`.
pub type SourceWithContext<T, Out, Ctx> = FlowWithContext<T, Out, Ctx>;
