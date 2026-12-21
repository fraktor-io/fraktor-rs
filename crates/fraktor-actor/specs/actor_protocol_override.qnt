// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// actor_protocol_override: default `fraktor://` URI scheme and typed `pekko://`
// override across `BootstrapSetup` / `ActorSystem` and `ArterySettings` (#2109).
//
// Rust-specific 3-point checklist (testing-and-verification.md §4.1):
// 1. in-flight / deferred callback: protocol selection is evaluated synchronously
//    at `ActorSystem` construction and in pure `ArterySettings` builders.
// 2. Drop before completion: `ActorProtocol` is a `Copy` enum with no heap
//    resources or drop glue.
// 3. callback re-entry: no callbacks are invoked during protocol resolution.
module actor_protocol_override {
  pure val FRAKTOR = "fraktor"
  pure val PEKKO = "pekko"
  pure val PROTOCOLS = Set(FRAKTOR, PEKKO)

  type ArteryOutcome =
    | Valid({ protocol: str, accepted: List[str] })
    | EmptyRejected

  var bootstrapOverride: str
  var systemProtocol: str
  var artery: ArteryOutcome

  pure def keepFirst(kept: List[str], entry: str): List[str] =
    if (kept.indices().exists(i => kept[i] == entry)) kept else kept.append(entry)

  pure def dedupe(values: List[str]): List[str] =
    values.foldl(List(), (acc, entry) => keepFirst(acc, entry))

  pure def resolveSystem(overrideProtocol: str, defaultToFraktor: bool): str =
    if (overrideProtocol != "") overrideProtocol
    else if (defaultToFraktor) FRAKTOR
    else PEKKO

  pure def applyArteryProtocol(current: ArteryOutcome, target: str, syncDefaultAccepted: bool): ArteryOutcome =
    match current {
      | Valid(s) =>
        val accepted =
          if (syncDefaultAccepted and s.accepted == List(s.protocol)) List(target)
          else s.accepted
        Valid({ protocol: target, accepted: accepted })
      | EmptyRejected => EmptyRejected
    }

  pure def applyArteryAccepted(current: ArteryOutcome, values: List[str], rejectEmpty: bool): ArteryOutcome =
    match current {
      | Valid(s) =>
        if (rejectEmpty and values.length() == 0) EmptyRejected
        else Valid({ protocol: s.protocol, accepted: dedupe(values) })
      | EmptyRejected => EmptyRejected
    }

  action initWith(defaultToFraktor: bool): bool = all {
    bootstrapOverride' = "",
    systemProtocol' = resolveSystem("", defaultToFraktor),
    artery' = Valid({
      protocol: if (defaultToFraktor) FRAKTOR else PEKKO,
      accepted: List(if (defaultToFraktor) FRAKTOR else PEKKO),
    }),
  }

  action init = initWith(true)

  action setBootstrapProtocol(protocol: str): bool = all {
    bootstrapOverride' = protocol,
    systemProtocol' = resolveSystem(protocol, true),
    artery' = artery,
  }

  action setArteryProtocolWith(protocol: str, syncDefaultAccepted: bool): bool = all {
    bootstrapOverride' = bootstrapOverride,
    systemProtocol' = systemProtocol,
    artery' = applyArteryProtocol(artery, protocol, syncDefaultAccepted),
  }

  action setArteryProtocol(protocol: str): bool = setArteryProtocolWith(protocol, true)

  action setArteryAcceptedWith(values: List[str], rejectEmpty: bool): bool = all {
    bootstrapOverride' = bootstrapOverride,
    systemProtocol' = systemProtocol,
    artery' = applyArteryAccepted(artery, values, rejectEmpty),
  }

  action setArteryAccepted(values: List[str]): bool = setArteryAcceptedWith(values, true)

  action step = {
    nondet p = PROTOCOLS.oneOf()
    any {
      init,
      setBootstrapProtocol(p),
      setArteryProtocol(p),
      setArteryAccepted(List(FRAKTOR)),
      setArteryAccepted(List(PEKKO)),
      setArteryAccepted(List(FRAKTOR, PEKKO)),
      setArteryAccepted(List(PEKKO, FRAKTOR, PEKKO)),
      setArteryAccepted(List()),
    }
  }

  val systemDefaultsToFraktor =
    (bootstrapOverride == "") implies (systemProtocol == FRAKTOR)

  val systemHonorsOverride =
    (bootstrapOverride != "") implies (systemProtocol == bootstrapOverride)

  val arteryAcceptedNonEmptyAndDistinct = match artery {
    | Valid(s) =>
      s.accepted.length() > 0
        and s.accepted.indices().forall(i => s.accepted.indices().forall(j => i < j implies s.accepted[i] != s.accepted[j]))
        and s.accepted.indices().forall(i => PROTOCOLS.contains(s.accepted[i]))
        and PROTOCOLS.contains(s.protocol)
    | EmptyRejected => true
  }

  val invariant = and {
    systemDefaultsToFraktor,
    systemHonorsOverride,
    arteryAcceptedNonEmptyAndDistinct,
  }

  run defaultAndPekkoOverrideTest =
    init
      .expect(systemProtocol == FRAKTOR and artery == Valid({ protocol: FRAKTOR, accepted: List(FRAKTOR) }))
      .then(setBootstrapProtocol(PEKKO))
      .expect(systemProtocol == PEKKO)
      .then(setBootstrapProtocol(FRAKTOR))
      .expect(systemProtocol == FRAKTOR)
      .then(setArteryProtocol(PEKKO))
      .expect(artery == Valid({ protocol: PEKKO, accepted: List(PEKKO) }))
      .then(setArteryAccepted(List(FRAKTOR, PEKKO, FRAKTOR)))
      .expect(artery == Valid({ protocol: PEKKO, accepted: List(FRAKTOR, PEKKO) }))
      .then(setArteryProtocol(FRAKTOR))
      .expect(artery == Valid({ protocol: FRAKTOR, accepted: List(FRAKTOR, PEKKO) }))

  run emptyAcceptedRejectedTest =
    init
      .then(setArteryAccepted(List()))
      .expect(artery == EmptyRejected)

  run bugDefaultIsPekkoTest =
    initWith(false)
      .expect(not(systemDefaultsToFraktor))
      .then(setArteryProtocol(PEKKO))

  run bugArteryProtocolKeepsStaleAcceptedTest =
    init
      .then(setArteryProtocolWith(PEKKO, false))
      .expect(artery == Valid({ protocol: PEKKO, accepted: List(FRAKTOR) }))

  run bugAcceptEmptyProtocolsTest =
    init
      .then(setArteryAcceptedWith(List(), false))
      .expect(not(arteryAcceptedNonEmptyAndDistinct))
}
