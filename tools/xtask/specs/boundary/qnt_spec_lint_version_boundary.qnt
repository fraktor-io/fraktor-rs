// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `xtask qnt-spec-lint` reads `// spec-version:` and judges a row of
// `docs/verification/spec-version-legacy.lock` (#3000, docs/design/spec-kind.md section 9.1).
//
// A version is a version core of Semantic Versioning 2.0.0, items 2 and 9 to 11: three numerals
// between dots, without leading zeros. The gate and the ratchet are the policy of issue #3000.
//
// Pekko: no counterpart.
module qnt_spec_lint_version_rules {
  // fraktor-added: the largest number that a version may hold, 32 bits.
  pure val MAX_NUMBER = 4294967295

  // fraktor-added: what stands between two dots, by the grammar of Semantic Versioning, item 2.
  type Component = Numeral(int) | Blank | ZeroLed | TooLarge | Foreign

  // fraktor-added: why a text is no version. The first fault from the left counts.
  type Fault =
    | NoFault
    | EmptyComponent
    | MissingComponent
    | ExtraComponent
    | LeadingZero
    | Overflow
    | UnexpectedByte

  // fraktor-added: what the version lines of a spec say.
  type Header = Omitted | Repeated | Written(List[Component])

  // fraktor-added: the three numbers of a version.
  type Version = { major: int, minor: int, patch: int }

  // fraktor-added: the verdict on a spec, one for each cell of the table in section 9.1.
  type Gate = Strict | Legacy | StaleRow | UnlistedLegacy | Unsupported | Malformed | Duplicate

  // fraktor-added: what holds for a row, and for the move that it claims.
  type Row = {
    onDisk: bool, baseHasLock: bool, inBase: bool,
    claimsMove: bool, sourceListed: bool, sourceGone: bool, unchanged: bool, onlyClaim: bool,
  }

  // fraktor-added: the verdict on a row.
  type RowVerdict = Kept | Moved | Added | ImpureMove | Missing

  // fraktor-added: what goes into the two decisions and what comes out.
  type Contract = {
    header: Header, listed: bool, fault: Fault, version: Version, gate: Gate,
    row: Row, verdict: RowVerdict,
  }

  // fraktor-added: Semantic Versioning, items 2 and 9 to 11, without the optional suffixes.
  pure def isCore(header: Header): bool =
    match header {
      | Written(parts) => parts.length() == 3 and parts.indices().forall(i =>
          match parts[i] {
            | Numeral(n) => 0 <= n and n <= MAX_NUMBER
            | _ => false
          })
      | _ => false
    }

  // fraktor-added: whether a header has a readable version of this line.
  pure def isLine(c: Contract, major: int, minor: int): bool =
    isCore(c.header) and c.version.major == major and c.version.minor == minor

  // fraktor-added: the specs from before the rules have no version or `0.1.x`.
  pure def isOlder(c: Contract): bool = c.header == Omitted or isLine(c, 0, 1)

  // fraktor-added: a move takes one row of the base along and changes nothing in the spec.
  pure def isPureMove(row: Row): bool = and {
    row.claimsMove, row.sourceListed, row.sourceGone, row.unchanged, row.onlyClaim,
  }

  // fraktor-added: the table of section 9.1, and the ratchet that never grows.
  pure def contractHolds(c: Contract): bool = and {
    isCore(c.header) iff (c.fault == NoFault and c.header != Omitted and c.header != Repeated),
    c.gate == Strict iff (isLine(c, 0, 2) and not(c.listed)),
    c.gate == StaleRow iff (isLine(c, 0, 2) and c.listed),
    c.gate == Legacy iff (isOlder(c) and c.listed),
    c.gate == UnlistedLegacy iff (isOlder(c) and not(c.listed)),
    c.gate == Malformed iff (c.fault != NoFault),
    c.gate == Duplicate iff (c.header == Repeated),
    c.verdict == Missing iff not(c.row.onDisk),
    c.verdict == Kept iff (c.row.onDisk and (c.row.baseHasLock implies c.row.inBase)),
    c.verdict == Moved iff
      (c.row.onDisk and c.row.baseHasLock and not(c.row.inBase) and isPureMove(c.row)),
    c.verdict == Added iff
      (c.row.onDisk and c.row.baseHasLock and not(c.row.inBase) and not(c.row.claimsMove)),
  }
}

module qnt_spec_lint_version_boundary {
  import qnt_spec_lint_version_rules.*

  // fraktor-added: the texts of the model, each with its parts between the dots.
  pure val TEXTS: str -> List[Component] = Map(
    "0.2.0" -> [Numeral(0), Numeral(2), Numeral(0)],
    "0.2.17" -> [Numeral(0), Numeral(2), Numeral(17)],
    "0.1.9" -> [Numeral(0), Numeral(1), Numeral(9)],
    "0.3.0" -> [Numeral(0), Numeral(3), Numeral(0)],
    "1.2.0" -> [Numeral(1), Numeral(2), Numeral(0)],
    "0.2.4294967295" -> [Numeral(0), Numeral(2), Numeral(MAX_NUMBER)],
    "0.2.4294967296" -> [Numeral(0), Numeral(2), TooLarge],
    "" -> [Blank],
    "0" -> [Numeral(0)],
    "0.2" -> [Numeral(0), Numeral(2)],
    "0.2." -> [Numeral(0), Numeral(2), Blank],
    "0..0" -> [Numeral(0), Blank, Numeral(0)],
    ".2.0" -> [Blank, Numeral(2), Numeral(0)],
    "0.2.0.0" -> [Numeral(0), Numeral(2), Numeral(0), Numeral(0)],
    "0.2.0." -> [Numeral(0), Numeral(2), Numeral(0), Blank],
    "0.02.0" -> [Numeral(0), ZeroLed, Numeral(0)],
    "00.2.x" -> [ZeroLed, Numeral(2), Foreign],
    "0.2.0-rc1" -> [Numeral(0), Numeral(2), Foreign],
    "v0.2.0" -> [Foreign, Numeral(2), Numeral(0)],
    "0.2.0 " -> [Numeral(0), Numeral(2), Foreign]
  )

  // fraktor-added: the version of a header without a readable one.
  pure val NO_VERSION: Version = { major: 0, minor: 0, patch: 0 }

  // fraktor-added: a row that the base has, without a claim.
  pure val PLAIN_ROW: Row = {
    onDisk: true, baseHasLock: true, inBase: true,
    claimsMove: false, sourceListed: false, sourceGone: false, unchanged: false, onlyClaim: false,
  }

  // fraktor-added: the row of a spec that moved without a change.
  pure val MOVED_ROW: Row = {
    onDisk: true, baseHasLock: true, inBase: false,
    claimsMove: true, sourceListed: true, sourceGone: true, unchanged: true, onlyClaim: true,
  }

  // fraktor-added: one record, whose contract holds the inputs and the verdicts.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes, with its arguments.
  type Action =
    | Init
    | ReadText({ text: str, listed: bool })
    | ReadNone({ listed: bool })
    | ReadTwo({ listed: bool })
    | JudgeRow(Row)
    | MutantEditedMove

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: a new spec without a version, and a row that stands.
  pure val initial: State = {
    seen: {
      header: Omitted, listed: false, fault: NoFault, version: NO_VERSION, gate: UnlistedLegacy,
      row: PLAIN_ROW, verdict: Kept,
    },
  }

  // fraktor-added: the fault of one part, Semantic Versioning item 2.
  pure def faultOf(part: Component): Fault =
    match part {
      | Numeral(_) => NoFault
      | Blank => EmptyComponent
      | ZeroLed => LeadingZero
      | TooLarge => Overflow
      | Foreign => UnexpectedByte
    }

  // fraktor-added: the first fault from the left. Nothing behind a third dot is read.
  pure def faultIn(parts: List[Component]): Fault = {
    val count = parts.length()
    val first = faultOf(parts[0])
    val second = if (count > 1) faultOf(parts[1]) else MissingComponent
    val third = if (count > 2) faultOf(parts[2]) else MissingComponent
    if (first != NoFault) first
    else if (second != NoFault) second
    else if (third != NoFault) third
    else if (count > 3) ExtraComponent
    else NoFault
  }

  // fraktor-added: the number of a part that has no fault.
  pure def numberOf(part: Component): int =
    match part {
      | Numeral(n) => n
      | _ => 0
    }

  // fraktor-added: the gate of issue #3000 for a readable version.
  pure def gateOf(version: Version, listed: bool): Gate =
    if (version.major != 0) Unsupported
    else if (version.minor == 1) { if (listed) Legacy else UnlistedLegacy }
    else if (version.minor == 2) { if (listed) StaleRow else Strict }
    else Unsupported

  // fraktor-added: a spec whose version line holds `parts`.
  pure def withText(c: Contract, parts: List[Component], listed: bool): Contract = {
    val fault = faultIn(parts)
    val version =
      if (fault == NoFault)
        { major: numberOf(parts[0]), minor: numberOf(parts[1]), patch: numberOf(parts[2]) }
      else NO_VERSION
    val gate = if (fault == NoFault) gateOf(version, listed) else Malformed
    { ...c, header: Written(parts), listed: listed, fault: fault, version: version, gate: gate }
  }

  // fraktor-added: a spec without a readable version line, and the gate for it.
  pure def withoutText(c: Contract, header: Header, listed: bool, gate: Gate): Contract =
    { ...c, header: header, listed: listed, fault: NoFault, version: NO_VERSION, gate: gate }

  // fraktor-added: the ratchet of issue #3000. A row that the base lacks stands for a pure move only.
  pure def verdictOf(row: Row): RowVerdict =
    if (not(row.onDisk)) Missing
    else if (not(row.baseHasLock) or row.inBase) Kept
    else if (not(row.claimsMove)) Added
    else if (isPureMove(row)) Moved
    else ImpureMove

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: `parse_version` and `judge_version` on one version line.
  action readText(text: str, listed: bool): bool = all {
    state' = { seen: withText(state.seen, TEXTS.get(text), listed) },
    lastAction' = ReadText({ text: text, listed: listed }),
  }

  // fraktor-added: `judge_version` on a spec without a version line.
  action readNone(listed: bool): bool = all {
    state' = { seen: withoutText(state.seen, Omitted, listed, if (listed) Legacy else UnlistedLegacy) },
    lastAction' = ReadNone({ listed: listed }),
  }

  // fraktor-added: `judge_version` on a spec with two version lines.
  action readTwo(listed: bool): bool = all {
    state' = { seen: withoutText(state.seen, Repeated, listed, Duplicate) },
    lastAction' = ReadTwo({ listed: listed }),
  }

  // fraktor-added: `judge_legacy_row` on one row.
  action judgeRow(row: Row): bool = all {
    state' = { seen: { ...state.seen, row: row, verdict: verdictOf(row) } },
    lastAction' = JudgeRow(row),
  }

  // fraktor-added: every text and every row, the claims of a row without a move included.
  action step: bool = {
    nondet text = TEXTS.keys().oneOf()
    nondet listed = Set(false, true).oneOf()
    nondet onDisk = Set(false, true).oneOf()
    nondet baseHasLock = Set(false, true).oneOf()
    nondet inBase = Set(false, true).oneOf()
    nondet claimsMove = Set(false, true).oneOf()
    nondet sourceListed = Set(false, true).oneOf()
    nondet sourceGone = Set(false, true).oneOf()
    nondet unchanged = Set(false, true).oneOf()
    nondet onlyClaim = Set(false, true).oneOf()
    any {
      readText(text, listed),
      readNone(listed),
      readTwo(listed),
      judgeRow({
        onDisk: onDisk, baseHasLock: baseHasLock, inBase: inBase, claimsMove: claimsMove,
        sourceListed: sourceListed, sourceGone: sourceGone, unchanged: unchanged, onlyClaim: onlyClaim,
      }),
    }
  }

  // fraktor-added: negative control, a ratchet that lets a changed spec move.
  action mutantEditedMove: bool = all {
    state' = { seen: { ...state.seen, row: { ...MOVED_ROW, unchanged: false }, verdict: Moved } },
    lastAction' = MutantEditedMove,
  }

  // fraktor-added: only a new `0.2.x` spec and an older one with a row pass.
  val passesByTheTable: bool =
    (state.seen.gate == Strict or state.seen.gate == Legacy) implies
      (isLine(state.seen, 0, 2) or isOlder(state.seen))

  // fraktor-added: the contract at every step.
  val invariant: bool = and { passesByTheTable, contractHolds(state.seen) }

  // fraktor-added: one text for each fault, and the largest number.
  run faultsTest = init
    .then(readText("0.2.4294967295", false)).expect(state.seen.version.patch == MAX_NUMBER and invariant)
    .then(readText("0.2.4294967296", false)).expect(state.seen.fault == Overflow and invariant)
    .then(readText("0.02.0", false)).expect(state.seen.fault == LeadingZero and invariant)
    .then(readText("0.2.0-rc1", false)).expect(state.seen.fault == UnexpectedByte and invariant)
    .then(readText("0.2", false)).expect(state.seen.fault == MissingComponent and invariant)
    .then(readText("0.2.", false)).expect(state.seen.fault == EmptyComponent and invariant)
    .then(readText("0.2.0.", true)).expect(state.seen.fault == ExtraComponent and invariant)

  // fraktor-added: every cell of the table in section 9.1.
  run gateTest = init
    .then(readText("0.2.0", false)).expect(state.seen.gate == Strict and invariant)
    .then(readText("0.2.0", true)).expect(state.seen.gate == StaleRow and invariant)
    .then(readText("0.1.9", true)).expect(state.seen.gate == Legacy and invariant)
    .then(readText("0.1.9", false)).expect(state.seen.gate == UnlistedLegacy and invariant)
    .then(readNone(true)).expect(state.seen.gate == Legacy and invariant)
    .then(readNone(false)).expect(state.seen.gate == UnlistedLegacy and invariant)
    .then(readText("0.3.0", true)).expect(state.seen.gate == Unsupported and invariant)
    .then(readText("1.2.0", false)).expect(state.seen.gate == Unsupported and invariant)
    .then(readText("v0.2.0", true)).expect(state.seen.gate == Malformed and invariant)
    .then(readTwo(true)).expect(state.seen.gate == Duplicate and invariant)

  // fraktor-added: a row stands once the base has it, or before the base has the lockfile.
  run rowTest = init
    .then(judgeRow({ ...PLAIN_ROW, baseHasLock: false, inBase: false })).expect(state.seen.verdict == Kept and invariant)
    .then(judgeRow({ ...PLAIN_ROW, inBase: false })).expect(state.seen.verdict == Added and invariant)
    .then(judgeRow({ ...PLAIN_ROW, onDisk: false })).expect(state.seen.verdict == Missing and invariant)

  // fraktor-added: a pure move stands, and each way to break it does not.
  run moveTest = init
    .then(judgeRow(MOVED_ROW)).expect(state.seen.verdict == Moved and invariant)
    .then(judgeRow({ ...MOVED_ROW, unchanged: false })).expect(state.seen.verdict == ImpureMove and invariant)
    .then(judgeRow({ ...MOVED_ROW, sourceListed: false })).expect(state.seen.verdict == ImpureMove and invariant)
    .then(judgeRow({ ...MOVED_ROW, sourceGone: false })).expect(state.seen.verdict == ImpureMove and invariant)
    .then(judgeRow({ ...MOVED_ROW, onlyClaim: false })).expect(state.seen.verdict == ImpureMove and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantEditedMoveTest = init.then(mutantEditedMove).expect(not(invariant))
}
