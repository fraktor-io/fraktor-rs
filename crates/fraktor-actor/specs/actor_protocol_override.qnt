// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// actor_protocol_override: default `fraktor://` URI scheme and typed `pekko://`
// override across `BootstrapSetup` / `ActorSystem` and `ArterySettings` (#2109).
//
// Rust-specific 3-point checklist (testing-and-verification.md §4.1):
// 1. in-flight / deferred callback: protocol selection and `AssociationRegistry`
//    alias correlation execute synchronously without deferred callbacks.
// 2. Drop before completion: `ActorProtocol` is a `Copy` enum and `AssociationRegistry`
//    owns its association map by value with no external drop handles.
// 3. callback re-entry: no callbacks are invoked during protocol resolution or
//    handshake request/response correlation.
module actor_protocol_override {
  pure val FRAKTOR = "fraktor"
  pure val PEKKO = "pekko"
  pure val PROTOCOLS = Set(FRAKTOR, PEKKO)

  type ArteryOutcome =
    | Valid({ protocol: str, accepted: List[str] })
    | EmptyRejected

  type HandshakeExchange =
    | Idle
    | Completed({ dialed: str, canonical: str, flushed: bool, orphaned: bool })
    | Denied({ dialed: str, canonical: str })

  var bootstrapOverride: str
  var systemProtocol: str
  var artery: ArteryOutcome
  var exchange: HandshakeExchange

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

  pure def acceptedContains(values: List[str], protocol: str): bool =
    values.indices().exists(i => values[i] == protocol)

  pure def evalAliasExchange(
    current: ArteryOutcome,
    dialed: str,
    canonical: str,
    correlateAlias: bool
  ): HandshakeExchange =
    match current {
      | Valid(s) =>
        if (acceptedContains(s.accepted, dialed) and acceptedContains(s.accepted, canonical))
          if (dialed == canonical or correlateAlias)
            Completed({ dialed: dialed, canonical: canonical, flushed: true, orphaned: false })
          else
            Completed({ dialed: dialed, canonical: canonical, flushed: false, orphaned: true })
        else
          Denied({ dialed: dialed, canonical: canonical })
      | EmptyRejected => Idle
    }

  pure def evalOutboundAliasSend(
    current: ArteryOutcome,
    prev: HandshakeExchange,
    aliasProtocol: str,
    reuseOutboundAlias: bool
  ): HandshakeExchange =
    match current {
      | Valid(s) =>
        match prev {
          | Completed(e) =>
            if (e.flushed and not(e.orphaned))
              if (
                aliasProtocol == e.dialed
                  or aliasProtocol == e.canonical
                  or reuseOutboundAlias
                  or acceptedContains(s.accepted, aliasProtocol)
              )
                Completed({ dialed: aliasProtocol, canonical: e.canonical, flushed: true, orphaned: false })
              else
                Completed({ dialed: aliasProtocol, canonical: e.canonical, flushed: false, orphaned: true })
            else prev
          | _ => prev
        }
      | EmptyRejected => Idle
    }

  action initWith(defaultToFraktor: bool): bool = all {
    bootstrapOverride' = "",
    systemProtocol' = resolveSystem("", defaultToFraktor),
    artery' = Valid({
      protocol: if (defaultToFraktor) FRAKTOR else PEKKO,
      accepted: List(if (defaultToFraktor) FRAKTOR else PEKKO),
    }),
    exchange' = Idle,
  }

  action init = initWith(true)

  action setBootstrapProtocol(protocol: str): bool = all {
    bootstrapOverride' = protocol,
    systemProtocol' = resolveSystem(protocol, true),
    artery' = artery,
    exchange' = exchange,
  }

  action setArteryProtocolWith(protocol: str, syncDefaultAccepted: bool): bool = all {
    bootstrapOverride' = bootstrapOverride,
    systemProtocol' = systemProtocol,
    artery' = applyArteryProtocol(artery, protocol, syncDefaultAccepted),
    exchange' = exchange,
  }

  action setArteryProtocol(protocol: str): bool = setArteryProtocolWith(protocol, true)

  action setArteryAcceptedWith(values: List[str], rejectEmpty: bool): bool = all {
    bootstrapOverride' = bootstrapOverride,
    systemProtocol' = systemProtocol,
    artery' = applyArteryAccepted(artery, values, rejectEmpty),
    exchange' = exchange,
  }

  action setArteryAccepted(values: List[str]): bool = setArteryAcceptedWith(values, true)

  action exchangeHandshakeWith(dialed: str, canonical: str, correlateAlias: bool): bool = all {
    bootstrapOverride' = bootstrapOverride,
    systemProtocol' = systemProtocol,
    artery' = artery,
    exchange' = evalAliasExchange(artery, dialed, canonical, correlateAlias),
  }

  action exchangeHandshake(dialed: str, canonical: str): bool =
    exchangeHandshakeWith(dialed, canonical, true)

  action sendOutboundAliasWith(aliasProtocol: str, reuseOutboundAlias: bool): bool = all {
    bootstrapOverride' = bootstrapOverride,
    systemProtocol' = systemProtocol,
    artery' = artery,
    exchange' = evalOutboundAliasSend(artery, exchange, aliasProtocol, reuseOutboundAlias),
  }

  action sendOutboundAlias(aliasProtocol: str): bool =
    sendOutboundAliasWith(aliasProtocol, true)

  action step = {
    nondet p = PROTOCOLS.oneOf()
    nondet q = PROTOCOLS.oneOf()
    any {
      init,
      setBootstrapProtocol(p),
      setArteryProtocol(p),
      setArteryAccepted(List(FRAKTOR)),
      setArteryAccepted(List(PEKKO)),
      setArteryAccepted(List(FRAKTOR, PEKKO)),
      setArteryAccepted(List(PEKKO, FRAKTOR, PEKKO)),
      setArteryAccepted(List()),
      exchangeHandshake(p, q),
      sendOutboundAlias(p),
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

  val acceptedAliasExchangeFlushes = match exchange {
    | Completed(e) => e.flushed and not(e.orphaned)
    | _ => true
  }

  val invariant = and {
    systemDefaultsToFraktor,
    systemHonorsOverride,
    arteryAcceptedNonEmptyAndDistinct,
    acceptedAliasExchangeFlushes,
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

  run dualProtocolAliasExchangeFlushesTest =
    init
      .then(setArteryAccepted(List(FRAKTOR, PEKKO)))
      .then(exchangeHandshake(PEKKO, FRAKTOR))
      .expect(exchange == Completed({ dialed: PEKKO, canonical: FRAKTOR, flushed: true, orphaned: false }))
      .then(exchangeHandshake(FRAKTOR, PEKKO))
      .expect(exchange == Completed({ dialed: FRAKTOR, canonical: PEKKO, flushed: true, orphaned: false }))
      .then(setArteryAccepted(List(FRAKTOR)))
      .then(exchangeHandshake(PEKKO, FRAKTOR))
      .expect(exchange == Denied({ dialed: PEKKO, canonical: FRAKTOR }))

  run canonicalFirstReusesEstablishedForOutboundAliasTest =
    init
      .then(exchangeHandshake(FRAKTOR, FRAKTOR))
      .expect(exchange == Completed({ dialed: FRAKTOR, canonical: FRAKTOR, flushed: true, orphaned: false }))
      .then(sendOutboundAlias(PEKKO))
      .expect(exchange == Completed({ dialed: PEKKO, canonical: FRAKTOR, flushed: true, orphaned: false }))
      .then(sendOutboundAlias(FRAKTOR))
      .expect(exchange == Completed({ dialed: FRAKTOR, canonical: FRAKTOR, flushed: true, orphaned: false }))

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

  run bugUncorrelatedCanonicalResponseTest =
    init
      .then(setArteryAccepted(List(FRAKTOR, PEKKO)))
      .then(exchangeHandshakeWith(PEKKO, FRAKTOR, false))
      .expect(not(acceptedAliasExchangeFlushes))

  run bugRejectOutboundAliasOnEstablishedTest =
    init
      .then(exchangeHandshake(FRAKTOR, FRAKTOR))
      .expect(exchange == Completed({ dialed: FRAKTOR, canonical: FRAKTOR, flushed: true, orphaned: false }))
      .then(sendOutboundAliasWith(PEKKO, false))
      .expect(not(acceptedAliasExchangeFlushes))
}
