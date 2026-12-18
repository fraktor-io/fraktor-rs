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

//! The message that asks an actor to stop without a failure.

use super::dead_letter::DeadLetterSuppression;

/// The message that ends the actor that receives it, without a failure.
///
/// Mirrors `org.apache.pekko.actor.PoisonPill`, a case object that mixes in
/// `DeadLetterSuppression`: the actor stops and its parent is not informed
/// of a failure, and an undeliverable one is published as a
/// [`SuppressedDeadLetter`](super::dead_letter::SuppressedDeadLetter) rather than a
/// [`DeadLetter`](super::dead_letter::DeadLetter). A plain string `"PoisonPill"` is an
/// ordinary message and does neither.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoisonPill;

impl DeadLetterSuppression for PoisonPill {}
