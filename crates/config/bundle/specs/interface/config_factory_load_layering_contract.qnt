// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a load gives for two settings: the forced variables over the application over two registered references. The
// setting `base` is plain, and `copy` can be the substitution `${base}`. The variable `CONFIG_FORCE_base` is always set.
//
// Pekko hands its configuration files to config v1.4.9 (project/Dependencies.scala:63), so the rules are those of its
// `README.md:273-285` (#974). Its `config/src/main` was not read. The published jar gives the same answers.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:280, cluster-sharding/src/main/resources/reference.conf:370
// spec: docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
// Differences: how a caller names the references and turns on the forced variables, as the note below says.
//
// CAUTION (2026-12-18, #1023): config v1.4.9 finds every `reference.conf` on the class path, and the JVM system property
// `config.override_with_env_vars` turns on the forced variables. fraktor has neither. A caller registers each reference
// and opts in with `LoadOptions::override_with_env_vars` (decisions 5 and 6 of #974).
// See docs/pekko-differences/1023-config-explicit-load-inputs.yaml.
module config_factory_load_layering_contract {
  // fraktor-added: a document without a setting.
  pure val NOTHING: Document = { base: false, copy: NoCopy }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
  type Layer = Forced | Application | First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  type Copy = NoCopy | OwnCopy | ReadsBase

  // fraktor-added: what one document says about the two settings.
  type Document = { base: bool, copy: Copy }

  // fraktor-added: the layer whose text a setting has in the end, or none.
  type Value = NoValue | From(Layer)

  // fraktor-added: `README.md:281-285` of config v1.4.9, the substitution without a value is one of a reference, or of
  // the application.
  type Outcome = NotLoaded | Loaded({ base: Value, copy: Value }) | ReferenceIncomplete | ApplicationIncomplete

  // fraktor-added: the inputs of the load that ran last, and what it gave.
  type State = { application: Document, first: Document, second: Document, optIn: bool, outcome: Outcome }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: `base` in the references alone. The one that is registered first wins.
  pure def referenceBase(s: State): Value =
    if (s.first.base) From(First) else if (s.second.base) From(Second) else NoValue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
  pure def baseOf(s: State, forced: bool): Value =
    if (forced) From(Forced) else if (s.application.base) From(Application) else referenceBase(s)

  // fraktor-added: `copy` in the references alone.
  pure def referenceCopy(s: State): Copy = if (s.first.copy != NoCopy) s.first.copy else s.second.copy

  // fraktor-added: `README.md:281-283` of config v1.4.9, no substitution of the references may stay open.
  pure def referencesResolve(s: State): bool = referenceCopy(s) != ReadsBase or referenceBase(s) != NoValue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:280
  pure def merged(s: State, forced: bool): Outcome = {
    val base = baseOf(s, forced)
    val copy = if (s.application.copy != NoCopy) s.application.copy else referenceCopy(s)
    val owner = if (s.application.copy != NoCopy) Application else if (s.first.copy != NoCopy) First else Second
    if (copy == ReadsBase and base == NoValue) ApplicationIncomplete
    else Loaded({ base: base, copy: if (copy == NoCopy) NoValue else if (copy == OwnCopy) From(owner) else base })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:280
  pure def loaded(s: State): Outcome = if (referencesResolve(s)) merged(s, s.optIn) else ReferenceIncomplete

  // fraktor-added: nothing was loaded yet.
  action init: bool =
    state' = { application: NOTHING, first: NOTHING, second: NOTHING, optIn: false, outcome: NotLoaded }

  // fraktor-added: a load of these documents.
  action load(application: Document, first: Document, second: Document, optIn: bool): bool = {
    val asked = { application: application, first: first, second: second, optIn: optIn, outcome: NotLoaded }
    state' = { ...asked, outcome: loaded(asked) }
  }

  // fraktor-added: next-state relation of the model, a load of any documents.
  action step: bool = {
    nondet applicationBase = Set(true, false).oneOf()
    nondet applicationCopy = Set(NoCopy, OwnCopy, ReadsBase).oneOf()
    nondet firstBase = Set(true, false).oneOf()
    nondet firstCopy = Set(NoCopy, OwnCopy, ReadsBase).oneOf()
    nondet secondBase = Set(true, false).oneOf()
    nondet secondCopy = Set(NoCopy, OwnCopy, ReadsBase).oneOf()
    nondet optIn = Set(true, false).oneOf()
    load({ base: applicationBase, copy: applicationCopy }, { base: firstBase, copy: firstCopy },
      { base: secondBase, copy: secondCopy }, optIn)
  }

  // fraktor-added: negative control, the references are not checked alone, so the application completes one.
  action mutantResolveAfterMerge: bool = {
    val asked = { application: { base: true, copy: NoCopy }, first: { base: false, copy: ReadsBase },
      second: NOTHING, optIn: false, outcome: NotLoaded }
    state' = { ...asked, outcome: merged(asked, false) }
  }

  // fraktor-added: negative control, the forced variable counts though the caller did not opt in.
  action mutantForceEnvAlways: bool = {
    val asked = { application: { base: true, copy: NoCopy }, first: { base: true, copy: ReadsBase },
      second: NOTHING, optIn: false, outcome: NotLoaded }
    state' = { ...asked, outcome: merged(asked, true) }
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepResolveAfterMerge: bool = any { step, mutantResolveAfterMerge }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepForceEnvAlways: bool = any { step, mutantForceEnvAlways }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/config/ConfigDocSpec.scala:61-69
  val precedenceOrder: bool = match state.outcome {
    | Loaded(values) => {
      val copies = Set(
        state.application.copy == ReadsBase,
        state.application.copy == NoCopy and state.first.copy == ReadsBase,
        state.application.copy == NoCopy and state.first.copy == NoCopy and state.second.copy == ReadsBase)
      and {
        (values.base == From(Application)) iff (not(state.optIn) and state.application.base),
        (values.base == From(First)) iff (not(state.optIn) and not(state.application.base) and state.first.base),
        values.base == From(Second) implies not(state.application.base or state.first.base),
        values.base == NoValue implies not(state.application.base or state.first.base or state.second.base),
        copies.contains(true) implies (values.copy == values.base and values.copy != NoValue),
        state.application.copy == OwnCopy implies values.copy == From(Application),
        (state.application.copy == NoCopy and state.first.copy == OwnCopy) implies values.copy == From(First),
      }
    }
    | _ => true
  }

  // fraktor-added: `README.md:281-285` of config v1.4.9, no layer above completes a reference.
  val referencesResolveAlone: bool = state.outcome != NotLoaded implies
    ((state.outcome == ReferenceIncomplete) iff and {
      not(state.first.base or state.second.base),
      state.first.copy == ReadsBase or (state.first.copy == NoCopy and state.second.copy == ReadsBase),
    })

  // fraktor-added: `README.md:669-677` of config v1.4.9, forced values appear with the opt-in alone.
  val forceEnvOnlyWhenEnabled: bool = match state.outcome {
    | Loaded(values) => and {
      (values.base == From(Forced)) iff state.optIn,
      values.copy == From(Forced) implies state.optIn,
    }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:280
  val invariant: bool = and { precedenceOrder, referencesResolveAlone, forceEnvOnlyWhenEnabled }

  // fraktor-added: `README.md:283-285` of config v1.4.9, a reference reads the value that the application overrides.
  run applicationReachesTheReferenceTest = init
    .then(load({ base: true, copy: NoCopy }, { base: true, copy: ReadsBase }, NOTHING, false))
    .expect(state.outcome == Loaded({ base: From(Application), copy: From(Application) }) and invariant)
    .then(load({ base: true, copy: NoCopy }, { base: true, copy: ReadsBase }, NOTHING, true))
    .expect(state.outcome == Loaded({ base: From(Forced), copy: From(Forced) }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  run referencesCompleteEachOtherTest = init
    .then(load(NOTHING, { base: false, copy: ReadsBase }, { base: true, copy: OwnCopy }, false))
    .expect(state.outcome == Loaded({ base: From(Second), copy: From(Second) }) and invariant)
    .then(load(NOTHING, { base: true, copy: NoCopy }, { base: true, copy: ReadsBase }, false))
    .expect(state.outcome == Loaded({ base: From(First), copy: From(First) }) and invariant)

  // fraktor-added: `README.md:281-283` of config v1.4.9, neither the application nor a forced variable fills the gap.
  run incompleteTest = init
    .then(load({ base: true, copy: OwnCopy }, { base: false, copy: ReadsBase }, NOTHING, true))
    .expect(state.outcome == ReferenceIncomplete and invariant)
    .then(load({ base: false, copy: ReadsBase }, NOTHING, NOTHING, false))
    .expect(state.outcome == ApplicationIncomplete and invariant)

  // fraktor-added: each negative control breaks its invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantResolveAfterMerge).expect(not(referencesResolveAlone) and precedenceOrder and forceEnvOnlyWhenEnabled)
    .then(mutantForceEnvAlways).expect(not(forceEnvOnlyWhenEnabled) and referencesResolveAlone)
}
