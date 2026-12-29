// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// When two deployments are equal. `Deploy.equals` compares their `Config`s, in which a number counts by its value and
// not by its spelling: `1.50` equals `1.5`, and the number `2` does not equal the text "2".
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:68-70, actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:146-156
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/DeployerSpec.scala:93-141, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:127, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:205
// Differences: none.
//
// `Config.equals` belongs to com.typesafe:config:1.4.9. Its answers were observed on the published jar.
//
// One action compares two sections of any content, so one step of `quint verify` covers every pair.
module deploy_equality_contract {
  // fraktor-added: the numbers in tenths, a zero, a fraction and an integer.
  pure val TENTHS = Set(0, 15, 20)

  // fraktor-added: every way to write one of the numbers.
  pure val WRITINGS: Set[Written] =
    tuples(TENTHS, Set(Shortest, TrailingZero, Exponent)).map(((t, s)) => { tenths: t, spelling: s })

  // fraktor-added: every scalar.
  pure val SCALARS: Set[Scalar] = Set(
    WRITINGS.map(w => Number(w)),
    WRITINGS.map(w => Text(w)),
    Set(Flag(false), Flag(true), Nothing),
  ).flatten()

  // fraktor-added: what the key of the number of instances holds, which is nothing, a number or a text.
  pure val INSTANCE_SETTINGS: Set[Setting] = Set(
    Set(NotWritten),
    WRITINGS.map(w => Single(Number(w))),
    WRITINGS.map(w => Single(Text(w))),
  ).flatten()

  // fraktor-added: what a key that no field holds may hold, with lists of two items in both orders.
  pure val CUSTOM_SETTINGS: Set[Setting] = Set(
    Set(NotWritten),
    SCALARS.map(s => Single(s)),
    SCALARS.map(s => ListOf([s])),
    SCALARS.map(s => ObjectOf({ b: s })),
    WRITINGS.map(w => ListOf([Number(w), Flag(true)])),
    WRITINGS.map(w => ListOf([Flag(true), Number(w)])),
  ).flatten()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:70
  pure val EMPTY: Section = { instances: NotWritten, custom: NotWritten }

  // fraktor-added: ways to write one number: `1.5`, `1.50` and `15e-1`, or `2`, `2.0` and `20e-1`.
  type Spelling = Shortest | TrailingZero | Exponent

  // fraktor-added: what is written for a number, without quotes or as a text in quotes.
  type Written = { tenths: int, spelling: Spelling }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:70
  type Scalar = Number(Written) | Text(Written) | Flag(bool) | Nothing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:70
  type Setting = NotWritten | Single(Scalar) | ListOf(List[Scalar]) | ObjectOf({ b: Scalar })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/DeployerSpec.scala:99-107
  type Section = { instances: Setting, custom: Setting }

  // fraktor-added: the sections of the last comparison and its answer.
  type State = { left: Section, right: Section, equal: bool }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:149
  pure def sameScalar(left: Scalar, right: Scalar): bool =
    match left {
      | Number(l) => match right { | Number(r) => l.tenths == r.tenths | _ => false }
      | Text(l) => match right { | Text(r) => l == r | _ => false }
      | Flag(l) => match right { | Flag(r) => l == r | _ => false }
      | Nothing => right == Nothing
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:149
  pure def sameSetting(left: Setting, right: Setting): bool =
    match left {
      | NotWritten => right == NotWritten
      | Single(l) => match right { | Single(r) => sameScalar(l, r) | _ => false }
      | ListOf(l) => match right {
          | ListOf(r) => l.length() == r.length() and l.indices().forall(i => sameScalar(l[i], r[i]))
          | _ => false
        }
      | ObjectOf(l) => match right { | ObjectOf(r) => sameScalar(l.b, r.b) | _ => false }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:146-156
  pure def sameSection(left: Section, right: Section): bool =
    sameSetting(left.instances, right.instances) and sameSetting(left.custom, right.custom)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:205
  pure def shortest(scalar: Scalar): Scalar =
    match scalar {
      | Number(w) => Number({ ...w, spelling: Shortest })
      | _ => scalar
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:205
  pure def rendered(setting: Setting): Setting =
    match setting {
      | NotWritten => NotWritten
      | Single(s) => Single(shortest(s))
      | ListOf(items) => ListOf(items.foldl([], (done, s) => done.append(shortest(s))))
      | ObjectOf(o) => ObjectOf({ b: shortest(o.b) })
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:149
  pure def customNumber(tenths: int, spelling: Spelling): Section =
    { ...EMPTY, custom: Single(Number({ tenths: tenths, spelling: spelling })) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:146-156
  action init: bool = state' = { left: EMPTY, right: EMPTY, equal: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:146-156
  action compare(left: Section, right: Section): bool =
    state' = { left: left, right: right, equal: sameSection(left, right) }

  // fraktor-added: any two sections.
  action compareAny: bool = {
    nondet leftInstances = INSTANCE_SETTINGS.oneOf()
    nondet rightInstances = INSTANCE_SETTINGS.oneOf()
    nondet leftCustom = CUSTOM_SETTINGS.oneOf()
    nondet rightCustom = CUSTOM_SETTINGS.oneOf()
    compare(
      { instances: leftInstances, custom: leftCustom },
      { instances: rightInstances, custom: rightCustom },
    )
  }

  // fraktor-added: two sections with the same values, each written in a way of its own.
  action compareRespelled: bool = {
    nondet leftInstances = INSTANCE_SETTINGS.oneOf()
    nondet rightInstances = INSTANCE_SETTINGS.filter(s => rendered(s) == rendered(leftInstances)).oneOf()
    nondet leftCustom = CUSTOM_SETTINGS.oneOf()
    nondet rightCustom = CUSTOM_SETTINGS.filter(s => rendered(s) == rendered(leftCustom)).oneOf()
    compare(
      { instances: leftInstances, custom: leftCustom },
      { instances: rightInstances, custom: rightCustom },
    )
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { compareAny, compareRespelled }

  // fraktor-added: negative control, a number counts by its spelling.
  action mutantSpellingCounts: bool = {
    nondet written = WRITINGS.oneOf()
    nondet leftInstances = Set(NotWritten).oneOf()
    nondet rightInstances = Set(NotWritten).oneOf()
    nondet leftCustom = Set(Single(Number({ ...written, spelling: Shortest }))).oneOf()
    nondet rightCustom = Set(Single(Number({ ...written, spelling: TrailingZero }))).oneOf()
    state' = {
      left: { instances: leftInstances, custom: leftCustom },
      right: { instances: rightInstances, custom: rightCustom },
      equal: false,
    }
  }

  // fraktor-added: negative control, a number equals the text of the same characters.
  action mutantQuotesDoNotCount: bool = {
    nondet written = WRITINGS.oneOf()
    nondet leftInstances = Set(NotWritten).oneOf()
    nondet rightInstances = Set(NotWritten).oneOf()
    nondet leftCustom = Set(Single(Number(written))).oneOf()
    nondet rightCustom = Set(Single(Text(written))).oneOf()
    state' = {
      left: { instances: leftInstances, custom: leftCustom },
      right: { instances: rightInstances, custom: rightCustom },
      equal: true,
    }
  }

  // fraktor-added: negative control, the key that a field is read from counts by its spelling.
  action mutantFieldIsRespelled: bool = {
    nondet written = WRITINGS.oneOf()
    nondet leftInstances = Set(Single(Number({ ...written, spelling: Shortest }))).oneOf()
    nondet rightInstances = Set(Single(Number({ ...written, spelling: Exponent }))).oneOf()
    nondet leftCustom = Set(NotWritten).oneOf()
    nondet rightCustom = Set(NotWritten).oneOf()
    state' = {
      left: { instances: leftInstances, custom: leftCustom },
      right: { instances: rightInstances, custom: rightCustom },
      equal: false,
    }
  }

  // fraktor-added: next-state relation with the first negative control.
  action bugStepSpellingCounts: bool = any { step, mutantSpellingCounts }

  // fraktor-added: next-state relation with the second negative control.
  action bugStepQuotesDoNotCount: bool = any { step, mutantQuotesDoNotCount }

  // fraktor-added: next-state relation with the third negative control.
  action bugStepFieldIsRespelled: bool = any { step, mutantFieldIsRespelled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:127
  val equalWhenRenderedAlike: bool = state.equal == and {
    rendered(state.left.instances) == rendered(state.right.instances),
    rendered(state.left.custom) == rendered(state.right.custom),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:146-156
  val invariant: bool = and {
    equalWhenRenderedAlike,
    state.left == state.right implies state.equal,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:149
  run aTrailingZeroChangesNothingTest = init
    .then(compare(customNumber(15, TrailingZero), customNumber(15, Shortest))).expect(state.equal and invariant)
    .then(compare(customNumber(20, TrailingZero), customNumber(20, Shortest))).expect(state.equal and invariant)
    .then(compare(customNumber(20, Shortest), customNumber(15, Shortest))).expect(not(state.equal) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:149
  run aTextIsNoNumberTest = init
    .then(compare(
      customNumber(20, Shortest),
      { ...EMPTY, custom: Single(Text({ tenths: 20, spelling: Shortest })) },
    ))
    .expect(not(state.equal) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:149
  run aNestedNumberCountsByItsValueTest = init
    .then(compare(
      { ...EMPTY, custom: ObjectOf({ b: Number({ tenths: 20, spelling: TrailingZero }) }) },
      { ...EMPTY, custom: ObjectOf({ b: Number({ tenths: 20, spelling: Shortest }) }) },
    ))
    .expect(state.equal and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/DeployerSpec.scala:99-107
  run theNumberOfInstancesCountsByItsValueTest = init
    .then(compare(
      { ...EMPTY, instances: Single(Number({ tenths: 20, spelling: TrailingZero })) },
      { ...EMPTY, instances: Single(Number({ tenths: 20, spelling: Shortest })) },
    ))
    .expect(state.equal and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantSpellingCountsTest = init.then(mutantSpellingCounts).expect(not(invariant))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantQuotesDoNotCountTest = init.then(mutantQuotesDoNotCount).expect(not(invariant))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantFieldIsRespelledTest = init.then(mutantFieldIsRespelled).expect(not(invariant))
}
