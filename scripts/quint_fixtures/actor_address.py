"""Build the Address contract and negative traces with Quint."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor/kernel/specs/interface/actor_address_contract.qnt",
    out="crates/actor/kernel/src/kernel/actor/address/actor_address_traces.json",
    runs=("constructionsTest", "comparisonsTest", "authorityTest", "actorPathUidTest"),
    fields=("observed",),
    mutants=(
        Mutant(
            "legacy_uri_lexer",
            (
                (
                    "    val address = if (c.authority.length() == 0) List() else fromAuthority(c.authority[0])",
                    '    val address = if (name == "hostWithFinalDot" or name == "encodedUser") List()\n'
                    "    else if (c.authority.length() == 0) List() else fromAuthority(c.authority[0])",
                ),
            ),
            runs=("hostWithFinalDotTest", "encodedUserTest"),
            violates=("parseMatches", "parseAddress"),
        ),
        Mutant(
            "port_without_user",
            (
                (
                    "    if (a.userInfo.length() != a.port.length()) List()",
                    "    if (a.userInfo.length() == 0 and a.port.length() == 1) List(local(a.scheme, a.host))\n"
                    "    else if (a.userInfo.length() != a.port.length()) List()",
                ),
            ),
            runs=("portWithoutUserTest",),
            violates=("parseMatches", "parseAddress"),
        ),
        Mutant(
            "utf8_order",
            (('"𐀀" -> 9, "" -> 10', '"𐀀" -> 10, "" -> 9'),),
            runs=("utf16BeforeBmpTest",),
            violates=("orderingMatches", "compareAddresses"),
        ),
        Mutant(
            "discard_path_uid_fragment",
            (
                (
                    "    val parsed = if (c.hasFragment) parseUidBytes(c.fragmentBytes) else { valid: true, uid: 0 }",
                    "    val parsed = { valid: true, uid: 0 }",
                ),
            ),
            runs=("nonNumericUidTest",),
            violates=("pathMatches", "parseActorPath"),
        ),
    ),
)
