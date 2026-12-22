// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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

// Consistent-hashing router selection, envelope unwrapping, and deployment
// fallback (#1254).
//
// Pekko v2.0.0:
// - ConsistentHashingRoutingLogic resolves virtualNodesFactor == 0 to
//   DefaultVirtualNodesFactor (10) (ConsistentHashing.scala:185).
// - ConsistentHash.idx wraps searchPos >= ringLen to 0 (ConsistentHash.scala:89-96).
// - Key precedence: hashMapping -> ConsistentHashableEnvelope -> ConsistentHashable -> NoRoutee.
// - Router.unwrap strips ConsistentHashableEnvelope before delivering to the routee.
// - ConsistentHashingPool/Group.withFallback preserves hashMapping from Props.
module consistent_hashing_router {
  type Mode = Fixed | DropsHashMapping | NoEnvelopeUnwrap | WrapsOutOfBounds

  pure val defaultVnodes = 10

  pure def effectiveVirtualNodesFactor(configured: int, defaultFactor: int): int =
    if (configured == 0) defaultFactor else configured

  pure def clockwiseIndex(ringLen: int, searchPos: int): int =
    if (ringLen <= 0) -1
    else if (searchPos < ringLen) searchPos
    else 0

  type State = {
    ringLen: int,
    effectiveVnodes: int,
    hasMapping: bool,
    fallbackApplied: bool,
    lastKeySource: str,
    deliveredTarget: int,
    envelopeUnwrapped: bool,
    mode: Mode,
  }

  var state: State
  var lastAction: str

  action initWith(ringLen: int, configuredVnodes: int, hasMapping: bool, mode: Mode): bool = all {
    state' = {
      ringLen: ringLen,
      effectiveVnodes: effectiveVirtualNodesFactor(configuredVnodes, defaultVnodes),
      hasMapping: hasMapping,
      fallbackApplied: false,
      lastKeySource: "none",
      deliveredTarget: -1,
      envelopeUnwrapped: true,
      mode: mode,
    },
    lastAction' = "init",
  }

  action init = initWith(3, 0, true, Fixed)

  action applySectionFallback = all {
    not(state.fallbackApplied),
    val nextMapping = if (state.mode == DropsHashMapping) false else state.hasMapping
    state' = { ...state, hasMapping: nextMapping, fallbackApplied: true },
    lastAction' = "applySectionFallback",
  }

  action sendMapped(searchPos: int): bool = all {
    state.hasMapping,
    val idx =
      if (state.mode == WrapsOutOfBounds and state.ringLen > 0 and searchPos >= state.ringLen) state.ringLen
      else clockwiseIndex(state.ringLen, searchPos)
    state' = {
      ...state,
      lastKeySource: "mapping",
      deliveredTarget: idx,
      envelopeUnwrapped: true,
    },
    lastAction' = "sendMapped",
  }

  action sendEnvelope(searchPos: int): bool = all {
    val idx =
      if (state.mode == WrapsOutOfBounds and state.ringLen > 0 and searchPos >= state.ringLen) state.ringLen
      else clockwiseIndex(state.ringLen, searchPos)
    val unwrapped = state.mode != NoEnvelopeUnwrap
    state' = {
      ...state,
      lastKeySource: "envelope",
      deliveredTarget: idx,
      envelopeUnwrapped: unwrapped,
    },
    lastAction' = "sendEnvelope",
  }

  action sendHashable(searchPos: int): bool = all {
    val idx = clockwiseIndex(state.ringLen, searchPos)
    state' = {
      ...state,
      lastKeySource: "hashable",
      deliveredTarget: idx,
      envelopeUnwrapped: true,
    },
    lastAction' = "sendHashable",
  }

  action sendPlain = all {
    state' = {
      ...state,
      lastKeySource: "none",
      deliveredTarget: -1,
      envelopeUnwrapped: true,
    },
    lastAction' = "sendPlain",
  }

  action clearRoutees = all {
    state.ringLen > 0,
    state' = { ...state, ringLen: 0, lastKeySource: "none", deliveredTarget: -1, envelopeUnwrapped: true },
    lastAction' = "clearRoutees",
  }

  action step = any {
    applySectionFallback,
    sendMapped(0),
    sendMapped(3),
    sendEnvelope(1),
    sendEnvelope(3),
    sendHashable(2),
    sendPlain,
    clearRoutees,
  }

  val effectiveVnodesPositive = state.effectiveVnodes >= 1

  val clockwiseIndexInBounds =
    (state.deliveredTarget >= 0) implies (0 <= state.deliveredTarget and state.deliveredTarget < state.ringLen)

  val plainMessageGoesToDeadLetters =
    (state.lastKeySource == "none") implies (state.deliveredTarget == -1)

  val emptyRingGoesToDeadLetters =
    (state.ringLen == 0) implies (state.deliveredTarget == -1)

  val envelopeAlwaysUnwrapped =
    (state.lastKeySource == "envelope" and state.deliveredTarget >= 0) implies state.envelopeUnwrapped

  val mappingPreservedAcrossFallback =
    (state.mode == Fixed and state.fallbackApplied) implies state.hasMapping

  val invariant = all {
    effectiveVnodesPositive,
    clockwiseIndexInBounds,
    plainMessageGoesToDeadLetters,
    emptyRingGoesToDeadLetters,
    envelopeAlwaysUnwrapped,
    mappingPreservedAcrossFallback,
  }

  run mappingAndFallbackTest =
    initWith(3, 0, true, Fixed)
      .then(applySectionFallback)
      .then(sendMapped(3))
      .expect(state.hasMapping and state.deliveredTarget == 0 and state.effectiveVnodes == 10)

  run envelopeUnwrapAndWrapAroundTest =
    initWith(3, 17, false, Fixed)
      .then(sendEnvelope(3))
      .expect(state.deliveredTarget == 0 and state.envelopeUnwrapped and state.effectiveVnodes == 17)
      .then(sendHashable(1))
      .expect(state.deliveredTarget == 1)

  run plainAndEmptyToDeadLettersTest =
    initWith(3, 10, false, Fixed)
      .then(sendPlain)
      .expect(state.deliveredTarget == -1)
      .then(clearRoutees)
      .then(sendEnvelope(0))
      .expect(state.deliveredTarget == -1)

  run bugDropsHashMappingTest =
    initWith(3, 0, true, DropsHashMapping)
      .then(applySectionFallback)
      .expect(not(state.hasMapping))

  run bugNoEnvelopeUnwrapTest =
    initWith(3, 10, false, NoEnvelopeUnwrap)
      .then(sendEnvelope(1))
      .expect(not(envelopeAlwaysUnwrapped))
}
