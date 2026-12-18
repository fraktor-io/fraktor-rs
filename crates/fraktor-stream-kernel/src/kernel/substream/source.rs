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

//! Parent-fed substream sources (`SubSource`, `SubSourceOutlet`, `StreamOfStreams.scala:899-977`,
//! `GraphStage.scala:1771-1868`).

mod sub_source;
mod sub_source_outlet;
mod sub_source_outlet_handler;
mod sub_source_phase;

pub use sub_source::SubSource;
pub use sub_source_outlet::SubSourceOutlet;
pub use sub_source_outlet_handler::SubSourceOutletHandler;
pub(crate) use sub_source_phase::SubSourcePhase;
