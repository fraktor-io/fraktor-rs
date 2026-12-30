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

//! Ports of the `stream-tests/.../scaladsl` specs that join a flow with other flows, sources, or sinks,
//! or that compare its neighbouring elements (Pekko v2.0.0).
//!
//! Every spec runs on stream actors. Where fraktor has the stage but not yet the method of `Flow`, the spec
//! wires the same graph that the method builds in `Flow.scala`.

mod flow_also_to_all_spec;
mod flow_also_to_spec;
mod flow_append_spec;
mod flow_concat_all_lazy_spec;
mod flow_drop_repeated_spec;
mod flow_prepend_spec;
mod flow_zip_all_spec;
