// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which files an include reads from a file system with a symbolic link: the ones of every known format, JSON before
// HOCON, and none that lies outside the root directory once every link is followed.
//
// Pekko hands its configuration files to Lightbend `config` v1.4.9, so the rules are those of its `HOCON.md` (#974).
// Its `config/src/main` was not read. What `HOCON.md` leaves open was observed on the published jar.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/resources/reference.conf:11, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:280
// spec: no counterpart.
// Differences: a document outside the root directory is refused by default, as the note below says.
//
// CAUTION (2026-12-18, #1022): Pekko loads its files with `config` v1.4.9, which reads an included file wherever it
// lies. fraktor refuses one whose canonical path is outside the root directory, unless the caller opts in (OD-12 of
// `docs/design/config-hocon-architecture.md`). See docs/pekko-differences/1022-config-include-sandbox.yaml.
module config_include_sandbox_contract {
  // fraktor-added: `HOCON.md:1091-1092` of config v1.4.9, the order in which the formats are parsed.
  pure val FORMATS = List(Json, Conf)

  // fraktor-added: `Below` is a directory in the root, and `Outside` one beside it.
  type Dir = Root | Below | Outside

  // fraktor-added: `HOCON.md:1094-1098` of config v1.4.9, without the formats that fraktor does not have.
  type Format = Json | Conf

  // fraktor-added: what stands at the name of a document. `Broken` exists and cannot be read.
  type Document = Absent | Readable | Broken

  // fraktor-added: the symbolic link in the root, to a directory or to the HOCON document of one.
  type Link = ToDirectory(Dir) | ToDocument(Dir)

  // fraktor-added: the path in the statement: `doc`, `below/doc`, `../outside/doc`, `below/../doc`, or by the link.
  type Place = InRoot | InBelow | Climbing | Roundabout | ThroughLink

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  type Extension = NoExtension | WithExtension(Format)

  // fraktor-added: what one include statement asks for.
  type Request = { place: Place, extension: Extension }

  // fraktor-added: a document that was read. Its text is the one in `owner`, and `beside` is where the names that it
  // includes are looked up.
  type Source = { owner: Dir, beside: Dir, format: Format }

  // fraktor-added: a document, or none.
  type MaybeSource = NoSource | OneSource(Source)

  // fraktor-added: what the include reads, or why it fails.
  type Answer = NotAsked | Found(List[Source]) | Missing | OutsideRoot | CannotBeRead

  // fraktor-added: the file system, the opt-in, and the include that was answered last.
  type State = {
    documents: Dir -> { json: Document, conf: Document }, link: Link, optIn: bool, request: Request, answer: Answer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: what stands at the name of the document `format` in `dir`.
  pure def documentIn(s: State, dir: Dir, format: Format): Document =
    if (format == Json) s.documents.get(dir).json else s.documents.get(dir).conf

  // fraktor-added: `HOCON.md:1154-1156` of config v1.4.9, a document lies where its path leads and is adjacent to the
  // directory of that path. The link to a document has the extension `.conf`, and it stands in the root.
  pure def at(s: State, place: Place, format: Format): MaybeSource = match place {
    | InRoot => OneSource({ owner: Root, beside: Root, format: format })
    | InBelow => OneSource({ owner: Below, beside: Below, format: format })
    | Climbing => OneSource({ owner: Outside, beside: Outside, format: format })
    | Roundabout => OneSource({ owner: Root, beside: Root, format: format })
    | ThroughLink => match s.link {
      | ToDirectory(dir) => OneSource({ owner: dir, beside: dir, format: format })
      | ToDocument(dir) => if (format == Conf) OneSource({ owner: dir, beside: Root, format: Conf }) else NoSource
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  pure def asksFor(request: Request, format: Format): bool =
    request.extension == NoExtension or request.extension == WithExtension(format)

  // fraktor-added: `HOCON.md:1088-1089` of config v1.4.9, everything that exists is loaded.
  pure def withSource(answer: Answer, source: Source): Answer = match answer {
    | Found(sources) => Found(sources.append(source))
    | _ => Found(List(source))
  }

  // fraktor-added: reads one format. Only a document that does not exist is passed over. `inside` judges the others.
  pure def readOne(s: State, answer: Answer, format: Format, inside: Source => bool): Answer =
    match at(s, s.request.place, format) {
      | NoSource => answer
      | OneSource(source) => {
        val document = documentIn(s, source.owner, format)
        if (document == Absent) answer
        else if (not(inside(source))) OutsideRoot
        else if (document == Broken) CannotBeRead
        else withSource(answer, source)
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  pure def answered(s: State, request: Request, inside: Source => bool): State = {
    val asking = { ...s, request: request }
    val answer = FORMATS.foldl(Missing, (sofar, format) =>
      if (sofar == OutsideRoot or sofar == CannotBeRead or not(asksFor(request, format))) sofar
      else readOne(asking, sofar, format, inside))
    { ...asking, answer: answer }
  }

  // fraktor-added: OD-12 of the design, the place of the document itself decides.
  pure def allowed(s: State, source: Source): bool = s.optIn or source.owner != Outside

  // fraktor-added: whether an answer has documents.
  pure def isFound(answer: Answer): bool = match answer {
    | Found(_) => true
    | _ => false
  }

  // fraktor-added: whether one of the documents satisfies the predicate.
  pure def anySource(sources: List[Source], matches: Source => bool): bool =
    sources.foldl(false, (found, source) => found or matches(source))

  // fraktor-added: any file system, with any policy.
  action init: bool = {
    nondet rootJson = Set(Absent, Readable, Broken).oneOf()
    nondet rootConf = Set(Absent, Readable, Broken).oneOf()
    nondet belowJson = Set(Absent, Readable, Broken).oneOf()
    nondet belowConf = Set(Absent, Readable, Broken).oneOf()
    nondet outsideJson = Set(Absent, Readable, Broken).oneOf()
    nondet outsideConf = Set(Absent, Readable, Broken).oneOf()
    nondet link = Set(ToDirectory(Root), ToDirectory(Below), ToDirectory(Outside),
      ToDocument(Root), ToDocument(Below), ToDocument(Outside)).oneOf()
    nondet optIn = Set(true, false).oneOf()
    state' = {
      documents: Map(
        Root -> { json: rootJson, conf: rootConf },
        Below -> { json: belowJson, conf: belowConf },
        Outside -> { json: outsideJson, conf: outsideConf }),
      link: link, optIn: optIn, request: { place: InRoot, extension: NoExtension }, answer: NotAsked,
    }
  }

  // fraktor-added: a file system of the scenarios below, with nothing in the root but the link.
  action tree(below: { json: Document, conf: Document }, outside: { json: Document, conf: Document },
      link: Link, optIn: bool): bool =
    state' = {
      documents: Map(Root -> { json: Absent, conf: Absent }, Below -> below, Outside -> outside),
      link: link, optIn: optIn, request: { place: InRoot, extension: NoExtension }, answer: NotAsked,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  action include(place: Place, extension: Extension): bool =
    state' = answered(state, { place: place, extension: extension }, source => allowed(state, source))

  // fraktor-added: next-state relation of the model, any include.
  action step: bool = {
    nondet place = Set(InRoot, InBelow, Climbing, Roundabout, ThroughLink).oneOf()
    nondet extension = Set(NoExtension, WithExtension(Json), WithExtension(Conf)).oneOf()
    include(place, extension)
  }

  // fraktor-added: negative control, the text of the path decides, so the link leads out of the root.
  action mutantLexicalOnly: bool = {
    val request = { place: ThroughLink, extension: NoExtension }
    val wrong = answered(state, request, _ => true)
    all {
      isFound(wrong.answer),
      answered(state, request, source => allowed(state, source)).answer == OutsideRoot,
      state' = wrong,
    }
  }

  // fraktor-added: negative control, what lies outside is refused though the caller opted in.
  action mutantOptInIgnored: bool = {
    val request = { place: Climbing, extension: NoExtension }
    val wrong = answered(state, request, source => source.owner != Outside)
    all {
      wrong.answer == OutsideRoot,
      isFound(answered(state, request, source => allowed(state, source)).answer),
      state' = wrong,
    }
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepLexicalOnly: bool = any { step, mutantLexicalOnly }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepOptInIgnored: bool = any { step, mutantOptInIgnored }

  // fraktor-added: OD-12 of the design, nothing outside the root is read without the opt-in, and with it nothing is
  // refused.
  val canonicalInsideRootUnlessOptIn: bool = match state.answer {
    | Found(sources) => state.optIn or not(anySource(sources, source => source.owner == Outside))
    | OutsideRoot => not(state.optIn)
    | _ => true
  }

  // fraktor-added: OD-12 of the design. Without the link, the path alone tells what is refused.
  val lexicalAndCanonicalAgreeWithoutLinks: bool = state.answer != NotAsked and state.request.place != ThroughLink
    implies ((state.answer == OutsideRoot) iff and {
      not(state.optIn),
      state.request.place == Climbing,
      Set(Json, Conf).exists(format =>
        asksFor(state.request, format) and documentIn(state, Outside, format) != Absent),
    })

  // fraktor-added: `HOCON.md:1091-1092` of config v1.4.9, HOCON is parsed last, so it overrides JSON.
  val hoconComesLast: bool = match state.answer {
    | Found(sources) => or {
      sources.length() == 1,
      sources.length() == 2 and sources.nth(0).format == Json and sources.nth(1).format == Conf,
    }
    | _ => true
  }

  // fraktor-added: `HOCON.md:1069-1071` of config v1.4.9, only a document that does not exist is passed over.
  val onlyAbsentIsPassedOver: bool = state.answer != NotAsked implies {
    val existing = Set(Json, Conf).filter(format => asksFor(state.request, format) and
      match at(state, state.request.place, format) {
        | OneSource(source) => documentIn(state, source.owner, format) != Absent
        | NoSource => false
      })
    match state.answer {
      | Found(sources) =>
        existing == Set(Json, Conf).filter(format => anySource(sources, source => source.format == format))
      | Missing => existing == Set()
      | _ => existing != Set()
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  val invariant: bool = and {
    canonicalInsideRootUnlessOptIn,
    lexicalAndCanonicalAgreeWithoutLinks,
    hoconComesLast,
    onlyAbsentIsPassedOver,
  }

  // fraktor-added: OD-12 of the design, a directory and a document that a link leads to outside the root.
  run linkOutOfTheRootTest =
    tree({ json: Absent, conf: Absent }, { json: Absent, conf: Readable }, ToDirectory(Outside), false)
      .then(include(ThroughLink, NoExtension)).expect(state.answer == OutsideRoot and invariant)
      .then(tree({ json: Absent, conf: Absent }, { json: Absent, conf: Readable }, ToDocument(Outside), false))
      .then(include(ThroughLink, WithExtension(Conf))).expect(state.answer == OutsideRoot and invariant)

  // fraktor-added: OD-12 of the design, the same paths with the opt-in.
  run optInTest =
    tree({ json: Absent, conf: Absent }, { json: Absent, conf: Readable }, ToDocument(Outside), true)
      .then(include(ThroughLink, NoExtension))
      .expect(state.answer == Found(List({ owner: Outside, beside: Root, format: Conf })) and invariant)
      .then(include(Climbing, NoExtension))
      .expect(state.answer == Found(List({ owner: Outside, beside: Outside, format: Conf })) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  run everyFormatOfABasenameTest =
    tree({ json: Readable, conf: Readable }, { json: Absent, conf: Absent }, ToDirectory(Below), false)
      .then(include(InBelow, NoExtension)).expect(state.answer == Found(List(
        { owner: Below, beside: Below, format: Json }, { owner: Below, beside: Below, format: Conf })) and invariant)
      .then(include(ThroughLink, WithExtension(Json)))
      .expect(state.answer == Found(List({ owner: Below, beside: Below, format: Json })) and invariant)

  // fraktor-added: `HOCON.md:1069-1071` of config v1.4.9. A link to nothing is a missing document, and one that cannot
  // be read is none.
  run missingAndBrokenTest =
    tree({ json: Readable, conf: Broken }, { json: Absent, conf: Absent }, ToDocument(Outside), false)
      .then(include(ThroughLink, NoExtension)).expect(state.answer == Missing and invariant)
      .then(include(Climbing, NoExtension)).expect(state.answer == Missing and invariant)
      .then(include(InBelow, NoExtension)).expect(state.answer == CannotBeRead and invariant)

  // fraktor-added: each negative control breaks its invariant.
  run mutantsBreakTheInvariantTest =
    tree({ json: Absent, conf: Absent }, { json: Absent, conf: Readable }, ToDirectory(Outside), false)
      .then(mutantLexicalOnly).expect(not(canonicalInsideRootUnlessOptIn))
      .then(tree({ json: Absent, conf: Absent }, { json: Absent, conf: Readable }, ToDirectory(Outside), true))
      .then(mutantOptInIgnored).expect(not(canonicalInsideRootUnlessOptIn))
      .expect(not(lexicalAndCanonicalAgreeWithoutLinks))
}
