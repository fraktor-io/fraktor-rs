// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! ActorSelection queue index and inbound lane distribution (`ArteryTransport.scala:1039-1118`).

mod actor_selection_queue_distributor;
mod selection_envelope;
mod selection_path_element;

pub use actor_selection_queue_distributor::ActorSelectionQueueDistributor;
pub use selection_envelope::SelectionEnvelope;
pub use selection_path_element::SelectionPathElement;
