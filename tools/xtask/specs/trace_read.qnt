// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module trace_read {
  var route: str
  var same: bool
  var accepted: bool

  pure val outerReads = Set("nestedBuild", "elseOuter", "forOuter", "ifOuter", "whileOuter", "nestedSource", "nestedPath", "localCall", "declared")
  pure val shadowed = Set("localBuild", "maskedSource", "maskedPath", "closureCall", "nestedCall", "paramCall", "hidden")
  pure val rebindings = Set("tuplePath", "elsePath", "structPath", "tupleSource", "elseSource", "structSource")

  pure def reachable(r: str): bool =
    outerReads.contains(r) or r == "direct" or r == "helper" or r == "constant" or r == "static" or
    r == "config" or r == "quoted" or r == "returned" or r == "restored" or r == "innerSpec" or
    r == "attribute" or r == "mutant" or r == "callback" or r == "into" or r == "fixtureHelper" or
    r == "named" or r == "local" or r == "runner" or r == "argument"

  action inspect(r: str, matches: bool): bool = all {
    route' = r,
    same' = matches,
    accepted' = (matches and reachable(r)),
  }

  action init = inspect("unused", true)
  action step = {
    nondet r = Set("direct", "helper", "constant", "static", "unused", "ambiguous",
                   "attribute", "mutant", "callback", "into", "fixtureHelper", "unrelated", "positiveCopy", "notDriver",
                   "config", "quoted", "returned", "unusedConfig", "wrongField", "nonConst", "wrongType",
                   "unusedNamed", "shadowSpec", "loopShadow", "tupleShadow", "closureShadow",
                   "restored", "innerSpec", "named", "local", "text", "sibling", "stringify", "runner", "argument", "outside").union(rebindings).union(outerReads).union(shadowed).oneOf()
    nondet matches = Bool.oneOf()
    inspect(r, matches)
  }

  val invariant = accepted == (same and not(Set(
    "unusedNamed", "shadowSpec", "loopShadow", "tupleShadow", "closureShadow",
    "unused", "ambiguous", "text", "sibling", "stringify", "outside",
    "unusedConfig", "wrongField", "nonConst", "wrongType", "unrelated", "positiveCopy", "notDriver").union(rebindings).union(shadowed).contains(route)))

  run fixtureTest = init
    .then(inspect("constant", true)).then(inspect("static", true))
    .then(inspect("local", true)).then(inspect("helper", true))
    .then(inspect("direct", true))
    .then(inspect("constant", false)).then(inspect("ambiguous", true))
    .then(inspect("text", true)).then(inspect("sibling", true))
    .then(inspect("stringify", true))
    .expect(invariant and not(accepted))

  run specTest = init
    .then(inspect("runner", true))
    .then(inspect("named", true)).then(inspect("named", false))
    .then(inspect("argument", true)).then(inspect("argument", false))
    .then(inspect("config", true)).then(inspect("config", false))
    .then(inspect("quoted", true))
    .then(inspect("returned", true)).then(inspect("returned", false))
    .then(inspect("unusedConfig", true)).then(inspect("wrongField", true))
    .then(inspect("nonConst", true)).then(inspect("wrongType", true))
    .then(inspect("attribute", true)).then(inspect("attribute", false))
    .then(inspect("mutant", true)).then(inspect("mutant", false))
    .then(inspect("callback", true)).then(inspect("callback", false))
    .then(inspect("into", true)).then(inspect("into", false))
    .then(inspect("fixtureHelper", true)).then(inspect("fixtureHelper", false))
    .then(inspect("unrelated", true)).then(inspect("positiveCopy", true))
    .then(inspect("notDriver", true))
    .then(inspect("unusedNamed", true)).then(inspect("shadowSpec", true))
    .then(inspect("loopShadow", true)).then(inspect("tupleShadow", true))
    .then(inspect("closureShadow", true))
    .then(inspect("restored", true)).then(inspect("innerSpec", true))
    .then(inspect("outside", true))
    .then(inspect("tuplePath", true)).then(inspect("elsePath", true))
    .then(inspect("structPath", true))
    .then(inspect("tupleSource", true)).then(inspect("elseSource", true))
    .then(inspect("structSource", true))
    .then(inspect("elseOuter", true))
    .then(inspect("forOuter", true))
    .then(inspect("ifOuter", true))
    .then(inspect("whileOuter", true))
    .then(inspect("nestedSource", true))
    .then(inspect("nestedPath", true))
    .then(inspect("localCall", true))
    .then(inspect("declared", true))
    .then(inspect("localBuild", true))
    .then(inspect("maskedSource", true))
    .then(inspect("maskedPath", true))
    .then(inspect("closureCall", true))
    .then(inspect("nestedCall", true))
    .then(inspect("paramCall", true))
    .then(inspect("hidden", true))
    .then(inspect("nestedBuild", true)).then(inspect("nestedBuild", false))
    .expect(invariant and not(accepted))
}
