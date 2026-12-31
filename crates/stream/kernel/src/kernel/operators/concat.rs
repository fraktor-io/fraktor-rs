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

//! The stages that append a source whose elements are known already to a stream, without running the source
//! (`internalConcat`, `Flow.scala:3721-3763`).

mod failed_concat;
mod iterable_concat;
mod presented_source;
mod single_concat;

pub(crate) use failed_concat::FailedConcat;
pub(crate) use iterable_concat::IterableConcat;
pub(crate) use presented_source::{ElementFactory, ElementIter, ElementIterFactory, PresentedSource};
pub(crate) use single_concat::SingleConcat;
