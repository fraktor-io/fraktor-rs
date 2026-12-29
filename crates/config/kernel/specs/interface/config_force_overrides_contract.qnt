// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A caller builds CONFIG_FORCE_ overrides from an environment snapshot and calls withFallback
// on them with the application. Paths use / between object keys to distinguish a nested
// path from a single key containing dots. The provider succeeds and all names are valid.
//
// Pekko delegates loading to config v1.4.9 (project/Dependencies.scala:63). The rules for the
// forced layer come from its README.md:673-685 and HOCON.md:1467-1490,1563-1565 (#974).
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:280
// spec: docs/src/test/scala/docs/config/ConfigDocSpec.scala:33-38, docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
// Differences: none.
module config_force_overrides_contract {
  // fraktor-added: the limit occurs in both layers, the zone only in the application and the host only in overrides.
  pure val APPLICATION: str -> str =
    Map("svc/http/max-conns_raw" -> "10", "svc/http/zone" -> "east")

  // fraktor-added: CONFIG_FORCE_svc, CONFIG_FORCE_svc_http_max__conns___raw and CONFIG_FORCE_svc_host.
  type Binding = Parent | Limit | Host

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
  type State = { env: Set[Binding], overrides: str -> str, merged: str -> str }

  // fraktor-added: observe the forced layer separately so fallback cannot conceal missing keys.
  var state: State

  // fraktor-added: no forced names leaves the application unchanged.
  pure val initial: State = { env: Set(), overrides: Map(), merged: APPLICATION }

  // fraktor-added: HOCON.md:1467-1490, a descendant displaces the string at its parent in either order.
  pure def forced(env: Set[Binding]): str -> str = {
    val nested = if (Limit.in(env)) Map("svc/http/max-conns_raw" -> "42") else Map()
    if (Host.in(env)) nested.put("svc/host", "edge")
    else if (env == Set(Parent)) Map("svc" -> "false")
    else nested
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/config/ConfigDocSpec.scala:33-38
  pure def withFallback(top: str -> str): str -> str =
    if ("svc".in(top.keys())) top
    else top.keys().fold(APPLICATION, (tree, key) => tree.put(key, top.get(key)))

  // fraktor-added: both observations follow the same call to construct the overrides.
  pure def load(env: Set[Binding]): State = {
    val top = forced(env)
    { env: env, overrides: top, merged: withFallback(top) }
  }

  // fraktor-added: start with no forced names.
  action init: bool = state' = initial

  // fraktor-added: add or remove one binding, then rebuild from the current snapshot.
  action toggle(binding: Binding): bool = {
    val env = if (binding.in(state.env)) state.env.exclude(Set(binding)) else state.env.union(Set(binding))
    state' = load(env)
  }

  // fraktor-added: explore overlaps, including both arrival orders of a parent and child.
  action step: bool = {
    nondet binding = Set(Parent, Limit, Host).oneOf()
    toggle(binding)
  }

  // fraktor-added: a negative walk starts with the broken snapshot, then resumes ordinary updates.
  action mutantLoad(broken: State): bool = any {
    all { state.env == Set(), state' = broken },
    all { state.env != Set(), step },
  }

  // fraktor-added: keep a dotted name as one key instead of constructing the intermediate objects.
  action mutantFlatKey: bool =
    mutantLoad({ ...load(Set(Limit)), overrides: Map("svc.http.max-conns_raw" -> "42") })

  // fraktor-added: keep the parent's scalar instead of its descendant.
  action mutantParentWins: bool =
    mutantLoad({ ...load(Set(Parent, Limit)), overrides: Map("svc" -> "false") })

  // fraktor-added: reverse the priority of the two layers.
  action mutantApplicationWins: bool =
    mutantLoad({ ...load(Set(Limit)), merged: APPLICATION })

  // fraktor-added: README.md:676-685, each child has its decoded path regardless of other bindings.
  val nestedKeys: bool = and {
    "svc/http/max-conns_raw".in(state.overrides.keys()) == Limit.in(state.env),
    "svc/host".in(state.overrides.keys()) == Host.in(state.env),
  }

  // fraktor-added: HOCON.md:1485-1490, the scalar is visible only in the absence of descendants.
  val objectWins: bool = "svc".in(state.overrides.keys()) == (state.env == Set(Parent))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
  val overridesWin: bool = state.overrides.keys().forall(key =>
    key.in(state.merged.keys()) and state.merged.get(key) == state.overrides.get(key))

  // fraktor-added: HOCON.md:188-204, objects keep unshadowed siblings, scalars replace the subtree.
  val fallbackSurvives: bool =
    if (state.env == Set(Parent)) state.merged == Map("svc" -> "false")
    else and {
      state.merged.keys() == APPLICATION.keys().union(state.overrides.keys()),
      APPLICATION.keys().exclude(state.overrides.keys()).forall(key =>
        state.merged.get(key) == APPLICATION.get(key)),
    }

  // fraktor-added: both the independent layer and the merged tree are observable.
  val invariant: bool = nestedKeys and objectWins and overridesWin and fallbackSurvives

  // fraktor-added: the forced scalar masks the application, then the child restores object merging.
  run parentThenChildTest = init
    .then(toggle(Parent))
    .expect(invariant and state.merged == Map("svc" -> "false"))
    .then(toggle(Limit))
    .expect(invariant and state.merged.get("svc/http/max-conns_raw") == "42")

  // fraktor-added: two children survive a later parent, and removing the limit exposes its fallback.
  run childrenThenParentTest = init
    .then(toggle(Host)).then(toggle(Limit)).then(toggle(Parent))
    .expect(invariant and state.overrides == Map("svc/host" -> "edge", "svc/http/max-conns_raw" -> "42"))
    .then(toggle(Limit))
    .expect(invariant and state.merged.get("svc/http/max-conns_raw") == "10" and state.merged.get("svc/host") == "edge")

  // fraktor-added: witness the wrong object shape.
  run flatKeyTest = init.then(mutantFlatKey).expect(not(nestedKeys))

  // fraktor-added: witness a lost descendant.
  run parentWinsTest = init.then(mutantParentWins).expect(not(objectWins))

  // fraktor-added: witness a lost override in the combined config.
  run applicationWinsTest = init.then(mutantApplicationWins).expect(not(overridesWin))
}
