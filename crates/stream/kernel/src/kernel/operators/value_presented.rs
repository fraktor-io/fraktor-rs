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

//! The source stages that show their elements to other operators (`GraphStages.ValuePresentedSource`,
//! `GraphStages.scala:64`), and `EmptySource`.

mod empty_source;
mod failed_source;
mod iterable_source;
mod single_source;
mod value_presented_source;

pub use empty_source::EmptySource;
pub use failed_source::FailedSource;
pub use iterable_source::IterableSource;
pub use single_source::SingleSource;
pub use value_presented_source::ValuePresentedSource;
