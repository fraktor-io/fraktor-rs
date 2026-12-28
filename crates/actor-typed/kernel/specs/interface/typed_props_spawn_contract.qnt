// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Typed `Props` chain resolution and `Spawned` / `SpawnedAnonymous` effect
// recording (#1337), modeling Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/Props.scala`
//   (`Props.empty`, `withDispatcherDefault`, `withDispatcherFromConfig`,
//    `withDispatcherSameAsParent`, `withMailboxFromConfig`, `firstOrElse`,
//    `allOf`, `filterNot`)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala`
//   (`Effect.Spawned`, `Effect.SpawnedAnonymous`)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala`
//   (`spawn`, `spawnAnonymous`)
//
// Scope & check size: one parent actor building `Props` chains (up to 4 nodes)
// and spawning named/anonymous children, bounded by `max_steps` in
// `quint-verify/typed_props_spawn.json`.
module typed_props_spawn {
  pure val DispatcherDefault = 1
  pure val DispatcherSameAsParent = 2
  pure val DispatcherFromConfig = 3
  pure val MailboxBounded = 4
  pure val MailboxFromConfig = 5

  pure val MaxChainLen = 4
  pure val ChildNames = Set("child0", "child1")

  type SpawnEffect = {
    kind: str,
    name: str,
    props: List[int],
    resolvedDispatcher: int,
  }

  var currentProps: List[int]
  var children: Set[str]
  var anonSeq: int
  var effects: List[SpawnEffect]

  pure def isDispatcher(node: int): bool =
    node >= DispatcherDefault and node <= DispatcherFromConfig

  pure def isMailbox(node: int): bool =
    node == MailboxBounded or node == MailboxFromConfig

  pure def prependNode(node: int, chain: List[int]): List[int] =
    [node].concat(chain)

  pure def resolveDispatcher(chain: List[int]): int =
    chain.foldl(0, (acc, node) =>
      if (acc != 0) acc
      else if (isDispatcher(node)) node
      else 0
    )

  pure def resolveDispatcherOrDefault(chain: List[int]): int = {
    val found = resolveDispatcher(chain)
    if (found == 0) DispatcherDefault else found
  }

  pure def onlyDispatchers(chain: List[int]): List[int] =
    chain.select(node => isDispatcher(node))

  pure def withoutDispatchers(chain: List[int]): List[int] =
    chain.select(node => not(isDispatcher(node)))

  action init = all {
    currentProps' = [],
    children' = Set(),
    anonSeq' = 0,
    effects' = [],
  }

  action resetProps = all {
    currentProps' = [],
    children' = children,
    anonSeq' = anonSeq,
    effects' = effects,
  }

  action withDispatcher(code: int): bool = all {
    isDispatcher(code),
    currentProps.length() < MaxChainLen,
    currentProps' = prependNode(code, currentProps),
    children' = children,
    anonSeq' = anonSeq,
    effects' = effects,
  }

  action withMailbox(code: int): bool = all {
    isMailbox(code),
    currentProps.length() < MaxChainLen,
    currentProps' = prependNode(code, currentProps),
    children' = children,
    anonSeq' = anonSeq,
    effects' = effects,
  }

  action spawnNamed(name: str): bool = all {
    name.in(ChildNames),
    not(name.in(children)),
    val recorded = {
      kind: "named",
      name: name,
      props: currentProps,
      resolvedDispatcher: resolveDispatcherOrDefault(currentProps),
    }
    all {
      children' = children.union(Set(name)),
      effects' = effects.append(recorded),
      currentProps' = currentProps,
      anonSeq' = anonSeq,
    },
  }

  action spawnAnonymous: bool = all {
    anonSeq < 2,
    val genName = if (anonSeq == 0) "$a" else "$b"
    val recorded = {
      kind: "anon",
      name: "",
      props: currentProps,
      resolvedDispatcher: resolveDispatcherOrDefault(currentProps),
    }
    all {
      children' = children.union(Set(genName)),
      anonSeq' = anonSeq + 1,
      effects' = effects.append(recorded),
      currentProps' = currentProps,
    },
  }

  action step = any {
    resetProps,
    withDispatcher(DispatcherDefault),
    withDispatcher(DispatcherSameAsParent),
    withDispatcher(DispatcherFromConfig),
    withMailbox(MailboxBounded),
    withMailbox(MailboxFromConfig),
    nondet name = ChildNames.oneOf()
    spawnNamed(name),
    spawnAnonymous,
  }

  // Invariants
  val firstWinsDispatcher =
    (currentProps.length() > 0 and isDispatcher(currentProps[0])) implies
      resolveDispatcherOrDefault(currentProps) == currentProps[0]

  val emptyResolvesToDefault =
    resolveDispatcherOrDefault([]) == DispatcherDefault

  val mailboxDoesNotShadowDispatcher =
    resolveDispatcherOrDefault(currentProps) == resolveDispatcherOrDefault(onlyDispatchers(currentProps))

  val filterNotClearsDispatchers =
    onlyDispatchers(withoutDispatchers(currentProps)).length() == 0

  val effectsPreserveProps =
    effects.indices().forall(i =>
      effects[i].resolvedDispatcher == resolveDispatcherOrDefault(effects[i].props)
    )

  val childrenCountMatchesEffects =
    children.size() == effects.length()

  val invariant = all {
    firstWinsDispatcher,
    emptyResolvesToDefault,
    mailboxDoesNotShadowDispatcher,
    filterNotClearsDispatchers,
    effectsPreserveProps,
    childrenCountMatchesEffects,
  }

  // Named runs for 1:1 MBT fixtures
  run defaultAndOverridePropsTest =
    init
      .then(withDispatcher(DispatcherFromConfig))
      .then(withDispatcher(DispatcherDefault))
      .then(spawnNamed("child0"))
      .then(spawnAnonymous)
      .expect(
        resolveDispatcherOrDefault(currentProps) == DispatcherDefault and
        onlyDispatchers(currentProps) == [DispatcherDefault, DispatcherFromConfig] and
        effects.length() == 2 and
        effects[0].props == [DispatcherDefault, DispatcherFromConfig] and
        effects[1].props == [DispatcherDefault, DispatcherFromConfig]
      )

  run interleavedMailboxAndDispatcherTest =
    init
      .then(withDispatcher(DispatcherFromConfig))
      .then(withMailbox(MailboxFromConfig))
      .then(spawnNamed("child0"))
      .then(withDispatcher(DispatcherSameAsParent))
      .then(spawnNamed("child1"))
      .expect(
        effects.length() == 2 and
        effects[0].resolvedDispatcher == DispatcherFromConfig and
        effects[1].resolvedDispatcher == DispatcherSameAsParent
      )

  run emptyPropsSpawnTest =
    init
      .then(spawnNamed("child0"))
      .then(spawnAnonymous)
      .expect(
        effects.length() == 2 and
        effects[0].props == [] and
        effects[0].resolvedDispatcher == DispatcherDefault and
        effects[1].props == [] and
        effects[1].resolvedDispatcher == DispatcherDefault
      )
}
