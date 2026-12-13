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

//! Stream port identifiers and stage shapes (`Shape.scala`).

mod inlet_id;
mod outlet_id;
mod sink_shape;
mod source_shape;

pub use inlet_id::InletId;
pub use outlet_id::OutletId;
pub use sink_shape::SinkShape;
pub use source_shape::SourceShape;
