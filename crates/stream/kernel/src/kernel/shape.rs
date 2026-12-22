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

mod bidi_shape;
mod flow_shape;
mod inlet;
mod inlet_id;
mod outlet;
mod outlet_id;
mod shape_trait;
mod sink_shape;
mod source_shape;
mod uniform_fan_in_shape;
mod uniform_fan_out_shape;

pub use bidi_shape::BidiShape;
pub use flow_shape::FlowShape;
pub use inlet::Inlet;
pub use inlet_id::InletId;
pub use outlet::Outlet;
pub use outlet_id::OutletId;
pub use shape_trait::Shape;
pub use sink_shape::SinkShape;
pub use source_shape::SourceShape;
pub use uniform_fan_in_shape::UniformFanInShape;
pub use uniform_fan_out_shape::UniformFanOutShape;
