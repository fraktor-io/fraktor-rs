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

//! Junctions whose typed ports are the elements of a tuple: `ZipWith` and `UnzipWith` with their shapes
//! (`ZipWithApply.scala.template`, `UnzipWithApply.scala.template`).

mod element_tuple;
mod fan_in_tuple_shape;
mod fan_out_tuple_shape;
mod unzip_with;
mod zip_with;

pub use element_tuple::ElementTuple;
pub use fan_in_tuple_shape::FanInTupleShape;
pub use fan_out_tuple_shape::FanOutTupleShape;
pub use unzip_with::UnzipWith;
pub use zip_with::ZipWith;
