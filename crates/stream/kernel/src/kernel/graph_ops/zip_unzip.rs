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

//! Synchronized alignment junctions: `Zip`, `ZipAll`, `ZipLatest`, `ZipWith`, `Unzip`, and `UnzipWith`
//! with their shapes, `ZipN` and `ZipWithN` with any number of inputs, and `ZipLatestWith` in
//! [`latest_with`] (`Graph.scala:1086-1362`).

mod element_tuple;
mod fan_in_shape2;
mod fan_in_tuple_shape;
mod fan_out_shape2;
mod fan_out_tuple_shape;
pub mod latest_with;
mod unzip;
mod unzip_with;
mod zip;
mod zip_all;
mod zip_latest;
mod zip_n;
mod zip_with;
mod zip_with_n;

pub use element_tuple::ElementTuple;
pub use fan_in_shape2::FanInShape2;
pub use fan_in_tuple_shape::FanInTupleShape;
pub use fan_out_shape2::FanOutShape2;
pub use fan_out_tuple_shape::FanOutTupleShape;
pub use unzip::Unzip;
pub use unzip_with::UnzipWith;
pub use zip::Zip;
pub use zip_all::ZipAll;
pub use zip_latest::ZipLatest;
pub use zip_n::ZipN;
pub use zip_with::ZipWith;
pub use zip_with_n::ZipWithN;
