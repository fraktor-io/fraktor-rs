// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which serializer a class gets from the configured bindings, and what the log says about it, with
// `allow-java-serialization = off`.
//
// - The bindings of subtypes come before those of their supertypes, and else the configured order
//   counts.
// - A class with a binding of its own has that serializer, and nothing is logged.
// - Any other class takes the first binding that covers it. When several unrelated ones do, the Java
//   serializer steps back, and the log says so if there still are several.
// - The first lookup of a class decides for all later ones, and only it logs what it chose.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:304-370, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-476, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:484-495, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:510-523, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:528-529, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:587-600, actor/src/main/resources/reference.conf:865-867
// spec: actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:206-251, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:292-296, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:475-479, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:554-564, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:580-590
// Differences: none.
module serialization_bindings_contract {
  // fraktor-added: bound of the bindings that a walk adds to the reference one.
  pure val MAX_ADDED = 3

  // fraktor-added: what a walk may bind. `Foreign` is for the warning at the start.
  pure val OFFERED: Set[Binding] = Set(
    { class: Marker, serializer: Noop },
    { class: Marker, serializer: Foreign },
    { class: Marker2, serializer: Noop2 },
    { class: Marker2, serializer: Noop },
    { class: AnotherInterface, serializer: Noop2 },
    { class: BigDecimal, serializer: Java },
  )

  // fraktor-added: the classes that a walk asks for.
  pure val CLASSES: Set[Class] = Set(
    Serializable, Marker, AnotherMessage, BothJava, BothMarkers, PlainMessage, Character, BigDecimal,
    NoVerification,
  )

  // `Foreign` is not implemented by Pekko. `Java` is what `DisabledJavaSerializer` stands for.
  // Pekko's test configuration names the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:43-45
  type Serializer = Java | Noop | Noop2 | Foreign

  // `Serializable` to `AnotherInterface` are interfaces. `Character` is one of `java.lang`,
  // `BigDecimal` one of `java.math`, and `NoVerification` extends
  // `NoSerializationVerificationNeeded`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:83-113
  type Class = Serializable | Marker | Marker2 | AnotherInterface | AnotherMessage | BothJava
    | BothMarkers | PlainMessage | Character | BigDecimal | NoVerification

  // Pekko's `ClassSerializer`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:41
  type Binding = { class: Class, serializer: Serializer }

  // `Several` and `JavaInUse` carry the marker SECURITY. `Using` is a debug message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:339-366
  type Message = Several | JavaInUse | NotByPekko | Using

  // fraktor-added: one event of the log, with the serializers that it names.
  type Event = { message: Message, class: Class, serializers: List[Serializer] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:299-303
  type Answer = NotAsked | NotSerializable | Found(Serializer)

  // `usage` is `warn-about-java-serializer-usage`, `noVerification` is
  // `warn-on-no-serialization-verification`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:575-578
  type Settings = { usage: bool, noVerification: bool }

  // fraktor-added: whether the actor system has started.
  type Phase = Configuring | Running

  // fraktor-added: `known` is the `serializerMap` behind the bindings. `asked`, `answer`, `first`
  // and `events` tell of the last step.
  type State = {
    phase: Phase,
    settings: Settings,
    bindings: List[Binding],
    known: Class -> Serializer,
    asked: Class,
    answer: Answer,
    first: bool,
    events: List[Event],
  }

  // fraktor-added: the one state variable.
  var state: State

  // Whether a binding for `base` covers the class, including the class itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:83-113
  pure def covers(base: Class, c: Class): bool = or {
    base == c,
    base == Marker and (c == AnotherInterface or c == AnotherMessage or c == BothJava or c == BothMarkers),
    base == AnotherInterface and c == AnotherMessage,
    base == Marker2 and c == BothMarkers,
    base == Serializable and (c == BothJava or c == Character or c == BigDecimal or c == NoVerification),
  }

  // Whether the name of the class begins with `org.apache.pekko.`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:484-486
  pure def ofPekko(c: Class): bool =
    not(c.in(Set(Serializable, Character, BigDecimal, NoVerification)))

  // fraktor-added: the bindings before the start.
  pure def configuring(settings: Settings): State = {
    phase: Configuring,
    settings: settings,
    bindings: List({ class: Serializable, serializer: Java }),
    known: Map(),
    asked: PlainMessage,
    answer: NotAsked,
    first: false,
    events: List(),
  }

  // Shift rows starting at the first supertype. Carrying the displaced row adds just
  // one slot to Apalache's sequence bound per insertion.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:514-522
  pure def inserted(sorted: List[Binding], b: Binding): List[Binding] = {
    val result = sorted.foldl({ rows: List(), pending: b, shifting: false }, (acc, row) => {
      val shift = acc.shifting or covers(row.class, b.class)
      {
        rows: acc.rows.append(if (shift) acc.pending else row),
        pending: if (shift) row else b,
        shifting: shift,
      }
    })
    result.rows.append(result.pending)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:510-523
  pure def sorted(rows: List[Binding]): List[Binding] =
    rows.foldl(List(), (acc, b) => inserted(acc, b))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:484-495
  pure def notByPekko(b: Binding): bool = ofPekko(b.class) and b.serializer == Foreign

  // What the log says of a binding, or of the answer to a lookup, that Pekko did not implement.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:487-492
  pure def foreignEvent(b: Binding): Event =
    { message: NotByPekko, class: b.class, serializers: List(b.serializer) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:474
  pure def startEvents(rows: List[Binding]): List[Event] =
    rows.foldl(List(), (events, b) => if (notByPekko(b)) events.append(foreignEvent(b)) else events)

  // The map starts with the bindings themselves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:528-529
  pure def knownFrom(rows: List[Binding]): Class -> Serializer =
    rows.foldl(Map(), (known, b) => known.put(b.class, b.serializer))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:319-320
  pure def candidates(rows: List[Binding], c: Class): List[Binding] =
    rows.select(b => covers(b.class, c))

  // At most two distinct bound classes can cover a lookup (see `candidateBoundTest`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:309-314
  pure def unique(found: List[Binding]): bool =
    if (found.length() < 2) true
    else covers(found[1].class, found[0].class) or found[0].serializer == found[1].serializer

  // The binding whose serializer the lookup takes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:324-345
  pure def chosen(found: List[Binding]): Binding =
    if (unique(found) or found[0].serializer != Java) found[0] else found[1]

  // Two unrelated choices remain only if neither serializer is Java.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:326-339
  pure def hasSeveral(found: List[Binding]): bool =
    if (unique(found)) false else found[0].serializer != Java and found[1].serializer != Java

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:339-344
  pure def severalEvents(c: Class, found: List[Binding]): List[Event] =
    if (hasSeveral(found))
      List({ message: Several, class: c, serializers: List(found[0].serializer, found[1].serializer) })
    else List()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:587-600
  pure def warnsOfJava(settings: Settings, b: Binding): bool = and {
    settings.usage,
    b.serializer == Java,
    not(ofPekko(b.class)),
    b.class != Character,
    settings.noVerification or b.class != NoVerification,
  }

  // What the lookup logs that puts its answer into the map.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:352-366
  pure def answerEvents(settings: Settings, b: Binding): List[Event] = {
    val java =
      if (warnsOfJava(settings, b)) List({ message: JavaInUse, class: b.class, serializers: List() })
      else List()
    val using =
      if (notByPekko(b)) foreignEvent(b)
      else { message: Using, class: b.class, serializers: List(b.serializer) }
    java.append(using)
  }

  // The answer from the map, without a word in the log.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:369
  pure def answered(s: State, c: Class): State =
    { ...s, asked: c, answer: Found(s.known.get(c)), first: false, events: List() }

  // The first lookup of a class. An overlapped one has searched when the other has not answered yet,
  // so both tell of several serializers, and the one that is late takes the answer of the other.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-368
  pure def lookedUp(s: State, c: Class, overlapped: bool): State = {
    val found = candidates(s.bindings, c)
    if (found.length() == 0) { ...s, asked: c, answer: NotSerializable, first: false, events: List() }
    else {
      val answer = { class: c, serializer: chosen(found).serializer }
      val several = severalEvents(c, found)
      val before = if (overlapped) several.concat(several) else several
      {
        ...s,
        known: s.known.put(c, answer.serializer),
        asked: c,
        answer: Found(answer.serializer),
        first: true,
        events: before.concat(answerEvents(s.settings, answer)),
      }
    }
  }

  // The serializers of the bindings that cover the class.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:299-301
  pure def covering(s: State, c: Class): Set[Serializer] =
    s.bindings.indices().filter(i => covers(s.bindings[i].class, c)).map(i => s.bindings[i].serializer)

  // fraktor-added: how many events of the last step have this message.
  pure def told(events: List[Event], message: Message): int =
    events.foldl(0, (n, e) => if (e.message == message) n + 1 else n)

  // fraktor-added: a start with the given settings.
  action configured(settings: Settings): bool = state' = configuring(settings)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:575-578
  action init: bool = {
    nondet usage = Set(true, false).oneOf()
    nondet noVerification = Set(true, false).oneOf()
    configured({ usage: usage, noVerification: noVerification })
  }

  // A row of `serialization-bindings` behind the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:865
  action bindRow(class: Class, serializer: Serializer): bool = all {
    state.phase == Configuring,
    state.bindings.length() <= MAX_ADDED,
    not(state.bindings.indices().exists(i => state.bindings[i].class == class)),
    state' = { ...state, bindings: state.bindings.append({ class: class, serializer: serializer }) },
  }

  // fraktor-added: any row that a walk may bind.
  action bind: bool = {
    nondet binding = OFFERED.oneOf()
    bindRow(binding.class, binding.serializer)
  }

  // The start of the actor system, which creates the extension.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-476
  action start: bool = {
    val rows = sorted(state.bindings)
    all {
      state.phase == Configuring,
      state' = {
        ...state,
        phase: Running,
        bindings: rows,
        known: knownFrom(rows),
        events: startEvents(rows),
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:304-370
  action lookupOf(class: Class): bool = all {
    state.phase == Running,
    state' = if (state.known.keys().contains(class)) answered(state, class) else lookedUp(state, class, false),
  }

  // fraktor-added: a lookup of any class.
  action lookup: bool = {
    nondet class = CLASSES.oneOf()
    lookupOf(class)
  }

  // Two lookups of one class overlap: the logger that hears of the several serializers asks for the
  // class, and its answer is in the map before the first lookup gets there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:352-368
  action overlap: bool = all {
    state.phase == Running,
    not(state.known.keys().contains(BothMarkers)),
    hasSeveral(candidates(state.bindings, BothMarkers)),
    state' = lookedUp(state, BothMarkers, true),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { bind, start, lookup, overlap }

  // fraktor-added: the walks of a replay, which mostly bind some rows before the start.
  action walk: bool = any { bind, bind, bind, step }

  // fraktor-added: negative control, the bindings keep the configured order.
  action mutantUnsorted: bool = all {
    state.phase == Configuring,
    sorted(state.bindings) != state.bindings,
    state' = {
      ...state,
      phase: Running,
      known: knownFrom(state.bindings),
      events: startEvents(state.bindings),
    },
  }

  // fraktor-added: negative control, the Java serializer does not step back.
  action mutantJavaFirst: bool = {
    val found = candidates(state.bindings, BothJava)
    all {
      state.phase == Running,
      not(state.known.keys().contains(BothJava)),
      found.length() == 2,
      found[0].serializer == Java,
      state' = {
        ...lookedUp(state, BothJava, false),
        known: state.known.put(BothJava, Java),
        answer: Found(Java),
        events: answerEvents(state.settings, { class: BothJava, serializer: Java }),
      },
    }
  }

  // fraktor-added: negative control, a class that is known is looked up again.
  action mutantForgets: bool = all {
    state.phase == Running,
    state.known.keys().contains(BigDecimal),
    not(state.bindings.indices().exists(i => state.bindings[i].class == BigDecimal)),
    state' = { ...lookedUp(state, BigDecimal, false), first: false },
  }

  // fraktor-added: negative control, the lookup that comes second also logs its answer.
  action mutantBothLog: bool = all {
    state.phase == Running,
    not(state.known.keys().contains(BothMarkers)),
    hasSeveral(candidates(state.bindings, BothMarkers)),
    state' = {
      val once = lookedUp(state, BothMarkers, true)
      { ...once, events: once.events.append(once.events[2]) }
    },
  }

  // fraktor-added: negative control, nothing tells of the several serializers.
  action mutantQuietChoice: bool = all {
    state.phase == Running,
    not(state.known.keys().contains(BothMarkers)),
    hasSeveral(candidates(state.bindings, BothMarkers)),
    state' = {
      val told = lookedUp(state, BothMarkers, false)
      { ...told, events: told.events.tail() }
    },
  }

  // fraktor-added: negative control, `warn-on-no-serialization-verification = off` has no effect.
  action mutantIgnoresNoVerification: bool = all {
    state.phase == Running,
    not(state.known.keys().contains(NoVerification)),
    state.settings == { usage: true, noVerification: false },
    state' = {
      ...lookedUp(state, NoVerification, false),
      events: answerEvents({ usage: true, noVerification: true }, { class: NoVerification, serializer: Java }),
    },
  }

  // fraktor-added: negative control, a serializer from outside Pekko is told of as any other.
  action mutantQuietForeign: bool = all {
    state.phase == Running,
    not(state.known.keys().contains(AnotherMessage)),
    covering(state, AnotherMessage) == Set(Foreign),
    state' = {
      ...lookedUp(state, AnotherMessage, false),
      events: List({ message: Using, class: AnotherMessage, serializers: List(Foreign) }),
    },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepUnsorted: bool = any { walk, mutantUnsorted }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepJavaFirst: bool = any { walk, mutantJavaFirst }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepForgets: bool = any { walk, mutantForgets }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepBothLog: bool = any { walk, mutantBothLog }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepQuietChoice: bool = any { walk, mutantQuietChoice }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepIgnoresNoVerification: bool = any { walk, mutantIgnoresNoVerification }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepQuietForeign: bool = any { walk, mutantQuietForeign }

  // A binding never comes behind one of its supertypes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:510-513
  val subtypesFirst: bool = state.phase == Running implies
    state.bindings.indices().forall(i => state.bindings.indices().forall(j =>
      i < j implies not(covers(state.bindings[i].class, state.bindings[j].class))))

  // Only a class that no binding covers has no serializer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:321-322
  val answerCoversTheClass: bool = match state.answer {
    | NotAsked => true
    | NotSerializable => covering(state, state.asked) == Set()
    | Found(s) => s.in(covering(state, state.asked))
  }

  // The class that `SerializeSpec` names `BothTestSerializableAndJavaSerializable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:230-232
  val javaStepsBack: bool =
    (state.asked == BothJava and state.answer == Found(Java)) implies
      covering(state, BothJava) == Set(Java)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:241-246
  val mostSpecificWins: bool =
    (state.asked == AnotherMessage and covering(state, AnotherInterface).contains(Noop2)) implies
      state.answer == Found(Noop2)

  // Later lookups take the answer from the map.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:304-306
  val answerIsKept: bool = match state.answer {
    | Found(s) => state.known.keys().contains(state.asked) and state.known.get(state.asked) == s
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:367-369
  val onlyTheFirstLookupLogs: bool =
    (state.answer != NotAsked and not(state.first)) implies state.events.length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:234-239
  val severalAreTold: bool =
    state.first implies
      (told(state.events, Several) > 0 iff
        (state.asked == BothMarkers and covering(state, BothMarkers).size() == 2))

  // Of two lookups that overlap, one logs the answer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:352-368
  val oneLookupLogsTheAnswer: bool = state.first implies
    told(state.events, Using) + told(state.events, NotByPekko) == 1

  // Only classes of Pekko are bound to `Foreign`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:292-296
  val foreignIsTold: bool = state.first implies
    (told(state.events, NotByPekko) == 1 iff state.answer == Found(Foreign))

  // `java.lang` and Pekko's own classes are exempt.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:475-485
  val javaUseIsTold: bool = and {
    not(state.settings.usage) implies told(state.events, JavaInUse) == 0,
    state.asked.in(Set(BothJava, Character)) implies told(state.events, JavaInUse) == 0,
    (state.settings.usage and state.first and state.asked == BigDecimal) implies
      told(state.events, JavaInUse) == 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:560-590
  val noVerificationIsExemptWhenOff: bool =
    (state.settings.usage and state.first and state.asked == NoVerification) implies
      told(state.events, JavaInUse) == (if (state.settings.noVerification) 1 else 0)

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    subtypesFirst,
    answerCoversTheClass,
    javaStepsBack,
    mostSpecificWins,
    answerIsKept,
    onlyTheFirstLookupLogs,
    severalAreTold,
    oneLookupLogsTheAnswer,
    foreignIsTold,
    javaUseIsTold,
    noVerificationIsExemptWhenOff,
  }

  // fraktor-added: check the bound used by `unique` against every possible binding class.
  run candidateBoundTest = configured({ usage: false, noVerification: false })
    .expect(CLASSES.forall(c =>
      OFFERED.map(b => b.class).union(Set(Serializable)).filter(base => covers(base, c)).size() <= 2))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:241-246
  run mostSpecificBindingFirstTest = init
    .then(bindRow(Marker, Noop))
    .then(bindRow(AnotherInterface, Noop2))
    .then(start)
    .expect(invariant and state.bindings.length() == 3 and state.bindings[1].class == AnotherInterface)
    .then(lookupOf(AnotherMessage))
    .expect(invariant and state.answer == Found(Noop2))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:230-232
  run javaHasLowerPriorityTest = init
    .then(bindRow(Marker, Noop))
    .then(start)
    .then(lookupOf(BothJava))
    .expect(invariant and state.answer == Found(Noop) and state.events.length() == 1)
    .then(lookupOf(BothJava))
    .expect(invariant and state.answer == Found(Noop) and state.events.length() == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:234-239
  run severalSerializersTest = init
    .then(bindRow(Marker, Noop))
    .then(bindRow(Marker2, Noop2))
    .then(start)
    .then(overlap)
    .expect(invariant and state.answer == Found(Noop) and told(state.events, Several) == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:292-296
  run foreignSerializerTest = init
    .then(bindRow(Marker, Foreign))
    .then(start)
    .expect(invariant and told(state.events, NotByPekko) == 1)
    .then(lookupOf(AnotherMessage))
    .expect(invariant and told(state.events, NotByPekko) == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:254-258
  run noBindingTest = init
    .then(start)
    .then(lookupOf(PlainMessage))
    .expect(invariant and state.answer == NotSerializable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:554-564
  run javaUseIsToldOnceTest = configured({ usage: true, noVerification: true })
    .then(start)
    .then(lookupOf(NoVerification))
    .expect(invariant and told(state.events, JavaInUse) == 1)
    .then(lookupOf(Character))
    .expect(invariant and told(state.events, JavaInUse) == 0)

  // fraktor-added: the negative control breaks the contract.
  run mutantUnsortedTest = init
    .then(bindRow(Marker, Noop))
    .then(bindRow(AnotherInterface, Noop2))
    .then(mutantUnsorted)
    .expect(not(subtypesFirst))

  // fraktor-added: the negative control breaks the contract.
  run mutantJavaFirstTest = init
    .then(bindRow(Marker, Noop))
    .then(start)
    .then(mutantJavaFirst)
    .expect(not(javaStepsBack))

  // fraktor-added: the negative control breaks the contract.
  run mutantForgetsTest = init
    .then(start)
    .then(lookupOf(BigDecimal))
    .then(mutantForgets)
    .expect(not(onlyTheFirstLookupLogs))

  // fraktor-added: the negative control breaks the contract.
  run mutantBothLogTest = init
    .then(bindRow(Marker, Noop))
    .then(bindRow(Marker2, Noop2))
    .then(start)
    .then(mutantBothLog)
    .expect(not(oneLookupLogsTheAnswer))

  // fraktor-added: the negative control breaks the contract.
  run mutantQuietChoiceTest = init
    .then(bindRow(Marker, Noop))
    .then(bindRow(Marker2, Noop2))
    .then(start)
    .then(mutantQuietChoice)
    .expect(not(severalAreTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantIgnoresNoVerificationTest = configured({ usage: true, noVerification: false })
    .then(start)
    .then(mutantIgnoresNoVerification)
    .expect(not(noVerificationIsExemptWhenOff))

  // fraktor-added: the negative control breaks the contract.
  run mutantQuietForeignTest = init
    .then(bindRow(Marker, Foreign))
    .then(start)
    .then(mutantQuietForeign)
    .expect(not(foreignIsTold))
}
