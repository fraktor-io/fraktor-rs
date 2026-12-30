// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Persistence identifiers (`PersistenceId.scala`, `ReplicationId.scala`, `ReplicaId.scala`).

mod id_layout;
mod id_refusal;
mod persistence_id;
mod persistence_id_error;
mod replica_id;
mod replication_id;
mod text_scan;
mod written_replication;

#[cfg(test)]
#[path = "identity_test.rs"]
mod tests;

pub use persistence_id::PersistenceId;
pub use persistence_id_error::PersistenceIdError;
pub use replica_id::ReplicaId;
pub use replication_id::ReplicationId;
