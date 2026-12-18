// SPDX-License-Identifier: Apache-2.0
module trace_read {
  var route: str
  var same: bool
  var accepted: bool

  pure def reachable(r: str): bool =
    r == "direct" or r == "helper" or r == "constant" or r == "static" or
    r == "named" or r == "local" or r == "runner" or r == "argument"

  action inspect(r: str, matches: bool): bool = all {
    route' = r,
    same' = matches,
    accepted' = (matches and reachable(r)),
  }

  action init = inspect("unused", true)
  action step = {
    nondet r = Set("direct", "helper", "constant", "static", "unused", "ambiguous",
                   "named", "local", "text", "sibling", "stringify", "runner", "argument", "outside").oneOf()
    nondet matches = Bool.oneOf()
    inspect(r, matches)
  }

  val invariant = accepted == (same and not(Set("unused", "ambiguous", "text", "sibling", "stringify", "outside").contains(route)))

  run fixtureTest = init
    .then(inspect("constant", true))
    .then(inspect("static", true))
    .then(inspect("local", true))
    .then(inspect("helper", true))
    .then(inspect("direct", true))
    .then(inspect("constant", false))
    .then(inspect("ambiguous", true))
    .then(inspect("text", true))
    .then(inspect("sibling", true))
    .then(inspect("stringify", true))
    .expect(invariant and not(accepted))

  run specTest = init
    .then(inspect("runner", true))
    .then(inspect("named", true))
    .then(inspect("named", false))
    .then(inspect("argument", true))
    .then(inspect("argument", false))
    .then(inspect("outside", true))
    .expect(invariant and not(accepted))
}
