// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// The adapter that a journal finds for an event, and what it does with it (#2587).
//
// Pekko v2.0.0 source, persistence/src/main/scala/org/apache/pekko/persistence/journal:
//   EventAdapters.scala
//     43-61      the first binding whose type covers the event, or the identity adapter
//     104-115    one adapter of a type is used as it is; several only read
//     137-148    each read adapter gets the stored event, and their events follow one another
//     163-171    a binding goes before the first one that covers its type, or to the end
//   EventAdapter.scala
//     128-154    what the identity adapter and the missing half of an adapter do
//
// Deliberate changes to Pekko's sequence:
//   - The settings are complete when Pekko makes the table. Here, each new binding makes a new table,
//     so that one run sees several tables.
//   - The table of adapters that were found already is not modelled. It only saves the search.
//   - Pekko knows the types through their classes. Here, the serialization setup declares them, and an
//     event of an undeclared type is covered by a binding of the root type only.
module event_adapters {
  // `Full` adapts in both directions, the other two in one.
  type Kind = str
  type Binding = { ty: str, kinds: List[Kind] }

  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Bind(Binding)
    | Look({ event: str })

  // Each type with everything it is, from itself to the root.
  pure val COVERED_BY: str -> Set[str] = Map(
    "Object" -> Set("Object"),
    "Marker" -> Set("Marker", "Object"),
    "Sample" -> Set("Sample", "Marker", "Object"),
    "Precise" -> Set("Precise", "Marker", "Object"),
    "Text" -> Set("Text", "Object"),
    "Undeclared" -> Set("Undeclared", "Object"),
  )
  pure val BINDABLE = Set("Object", "Marker", "Sample", "Precise", "Text")
  pure val EVENTS = Set("Sample", "Precise", "Text", "Undeclared")
  pure val KINDS = Set(["Full"], ["ReadOnly"], ["WriteOnly"], ["Full", "ReadOnly"], ["ReadOnly", "WriteOnly"])

  pure def covers(bound: str, ty: str): bool = COVERED_BY.get(ty).contains(bound)

  // --- the table ---

  pure def insert(table: List[Binding], binding: Binding): List[Binding] = {
    val covering = table.indices().filter(i => covers(table[i].ty, binding.ty))
    val at = covering.fold(table.length(), (first, i) => if (i < first) i else first)
    table.slice(0, at).append(binding).concat(table.slice(at, table.length()))
  }

  // The adapter of an event that no binding covers changes nothing.
  pure val IDENTITY: Binding = { ty: "", kinds: ["WriteOnly"] }

  pure def find(table: List[Binding], event: str): Binding = {
    val covering = table.select(binding => covers(binding.ty, event))
    if (covering.length() == 0) IDENTITY else covering[0]
  }

  pure def bindingsOf(table: List[Binding]): Set[Binding] = table.indices().map(i => table[i])

  // --- what an adapter does. An adapted event carries the name of the type its adapter is bound to ---

  pure def writes(binding: Binding): str =
    if (binding.kinds.length() == 1 and binding.kinds[0] != "ReadOnly") binding.ty else ""

  pure def reads(binding: Binding): List[str] =
    binding.kinds.foldl([], (events, kind) => events.append(if (kind == "WriteOnly") "as it was" else binding.ty))

  var lastAction: Action
  var table: List[Binding]
  // What a replay compares: the manifest and the events of the adapter that was looked up last.
  var written: str
  var read: List[str]

  action init = all {
    lastAction' = Init,
    table' = [],
    written' = "",
    read' = [],
  }

  action bind(ty: str, kinds: List[Kind]): bool = all {
    not(bindingsOf(table).exists(binding => binding.ty == ty)),
    lastAction' = Bind({ ty: ty, kinds: kinds }),
    table' = insert(table, { ty: ty, kinds: kinds }),
    written' = "",
    read' = [],
  }

  action look(event: str): bool = all {
    lastAction' = Look({ event: event }),
    table' = table,
    written' = writes(find(table, event)),
    read' = reads(find(table, event)),
  }

  action step = any {
    {
      nondet ty = oneOf(BINDABLE)
      nondet kinds = oneOf(KINDS)
      bind(ty, kinds)
    },
    {
      nondet event = oneOf(EVENTS)
      look(event)
    },
  }

  // --- invariants ---

  val mostSpecificIsFound = EVENTS.forall(event => {
    val found = find(table, event)
    val covering = bindingsOf(table).filter(binding => covers(binding.ty, event))
    if (covering == Set()) found == IDENTITY
    else covering.contains(found) and covering.forall(binding => covers(binding.ty, found.ty))
  })

  val severalOnlyRead = bindingsOf(table).forall(binding => binding.kinds.length() > 1 implies writes(binding) == "")

  val everyAdapterReads = match lastAction {
    | Look(looked) => read.length() == find(table, looked.event).kinds.length()
    | _ => read == []
  }

  val invariant = and {
    mostSpecificIsFound,
    severalOnlyRead,
    everyAdapterReads,
  }

  // --- runs ---

  run specificWinsTest = init
    .then(bind("Object", ["Full"]))
    .then(bind("Marker", ["Full"]))
    .then(bind("Precise", ["Full"]))
    .then(look("Precise"))
    .expect(invariant and written == "Precise")
    .then(look("Sample"))
    .expect(invariant and written == "Marker")
    .then(look("Text"))
    .expect(invariant and written == "Object")
    .then(look("Undeclared"))
    .expect(invariant and written == "Object")

  run unboundIsUnchangedTest = init
    .then(bind("Marker", ["Full"]))
    .then(look("Text"))
    .expect(invariant and written == "" and read == ["as it was"])
    .then(look("Undeclared"))
    .expect(invariant and written == "" and read == ["as it was"])

  run missingHalfTest = init
    .then(bind("Sample", ["ReadOnly"]))
    .then(bind("Precise", ["WriteOnly"]))
    .then(look("Sample"))
    .expect(invariant and written == "" and read == ["Sample"])
    .then(look("Precise"))
    .expect(invariant and written == "Precise" and read == ["as it was"])

  run severalReadTest = init
    .then(bind("Text", ["Full", "ReadOnly"]))
    .then(bind("Sample", ["ReadOnly", "WriteOnly"]))
    .then(look("Text"))
    .expect(invariant and written == "" and read == ["Text", "Text"])
    .then(look("Sample"))
    .expect(invariant and written == "" and read == ["Sample", "as it was"])
}
