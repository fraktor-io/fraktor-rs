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

//! A network in memory for the nodes of a multi-node test, with the faults that the test asks for
//! (`ThrottlerTransportAdapter.scala:220-691`).

mod endpoint;
mod node_key;
mod notifications;
mod simulated_connection;
mod simulated_connector;
mod simulated_incoming;
mod simulated_network;
mod stage;
mod switchboard;

use endpoint::Endpoint;
use notifications::Notifications;
use simulated_connection::SimulatedConnection;
use simulated_incoming::SimulatedIncoming;
use simulated_network::WeakNetwork;
use stage::Stage;
use switchboard::Switchboard;

pub use node_key::NodeKey;
pub use simulated_connector::SimulatedConnector;
pub use simulated_network::SimulatedNetwork;
