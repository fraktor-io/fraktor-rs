# SPDX-License-Identifier: Apache-2.0
"""Fixture for crates/remote/kernel/specs/interface/actor_protocol_override_contract.qnt (#2109)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/actor_protocol_override_contract.qnt",
    out="crates/remote/kernel/tests/actor_protocol_override_traces.json",
    runs=(
        "defaultAndPekkoOverrideTest",
        "emptyAcceptedRejectedTest",
        "dualProtocolAliasExchangeFlushesTest",
        "canonicalFirstReusesEstablishedForOutboundAliasTest",
    ),
    fields=("bootstrapOverride", "systemProtocol", "artery", "exchange"),
    mutants=(
        Mutant(
            name="default_is_pekko",
            edits=(("action init = initWith(true)", "action init = initWith(false)"),),
            runs=("bugDefaultIsPekkoTest",),
            violates=("systemDefaultsToFraktor", "init"),
        ),
        Mutant(
            name="stale_accepted",
            edits=(
                (
                    "action setArteryProtocol(protocol: str): bool = setArteryProtocolWith(protocol, true)",
                    "action setArteryProtocol(protocol: str): bool = setArteryProtocolWith(protocol, false)",
                ),
            ),
            runs=("bugArteryProtocolKeepsStaleAcceptedTest",),
        ),
        Mutant(
            name="accept_empty",
            edits=(
                (
                    "action setArteryAccepted(values: List[str]): bool = setArteryAcceptedWith(values, true)",
                    "action setArteryAccepted(values: List[str]): bool = setArteryAcceptedWith(values, false)",
                ),
            ),
            runs=("bugAcceptEmptyProtocolsTest",),
            violates=("arteryAcceptedNonEmptyAndDistinct", "setArteryAccepted"),
        ),
        Mutant(
            name="uncorrelated_canonical_rsp",
            edits=(
                (
                    "action exchangeHandshake(dialed: str, canonical: str): bool =\n    exchangeHandshakeWith(dialed, canonical, true)",
                    "action exchangeHandshake(dialed: str, canonical: str): bool =\n    exchangeHandshakeWith(dialed, canonical, false)",
                ),
            ),
            runs=("bugUncorrelatedCanonicalResponseTest",),
            violates=("acceptedAliasExchangeFlushes", "exchangeHandshake"),
        ),
        Mutant(
            name="reject_outbound_alias",
            edits=(
                (
                    "action sendOutboundAlias(aliasProtocol: str): bool =\n    sendOutboundAliasWith(aliasProtocol, true)",
                    "action sendOutboundAlias(aliasProtocol: str): bool =\n    sendOutboundAliasWith(aliasProtocol, false)",
                ),
            ),
            runs=("bugRejectOutboundAliasOnEstablishedTest",),
            violates=("acceptedAliasExchangeFlushes", "sendOutboundAlias"),
        ),
    ),
)
