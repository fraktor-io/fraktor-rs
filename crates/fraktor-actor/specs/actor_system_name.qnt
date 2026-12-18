// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// ActorSystem name validation contract (GAP-LC-003, #132), from Pekko v2.0.0:
// - ActorSystem.scala:837-840 (`ActorSystemImpl` constructor name check)
// - ActorSystemSpec.scala:138-165:
//   - "reject common invalid names" (lines 138-153)
//   - "reject all invalid names" (lines 155-161)
//   - "allow valid names" (lines 163-165)
//
// An ActorSystem name must match `^[a-zA-Z0-9][a-zA-Z0-9-_]*$` (ASCII only):
// - Non-empty
// - Starts with an ASCII alphanumeric character (`AsciiAlnum`)
// - Remaining characters are ASCII alphanumeric, `-` (`Hyphen`), or `_` (`Underscore`)
//
// `Normal` models Pekko v2.0.0 semantics. Broken modes (`AllowsEmpty`,
// `AllowsLeadingSymbol`, `AllowsInvalidInner`) model validation defects that
// violate `invariant` and serve as negative controls.
// Lean 4 correspondence: `tools/lean/ActorSystemName/`.
module actor_system_name {
  type Mode =
    | Normal
    | AllowsEmpty
    | AllowsLeadingSymbol
    | AllowsInvalidInner

  type CharClass =
    | AsciiAlnum
    | Hyphen
    | Underscore
    | Other

  type NameCase =
    | Empty
    | LeadingHyphen
    | LeadingUnderscore
    | InvalidInner
    | ValidSingle
    | ValidWithSymbols

  type NameCheckState = {
    mode: Mode,
    lastCase: NameCase,
    checked: bool,
    accepted: bool,
    systemCreated: bool,
  }

  var state: NameCheckState

  pure def isLeadingAllowed(c: CharClass): bool =
    c == AsciiAlnum

  pure def isInnerAllowed(c: CharClass): bool =
    c == AsciiAlnum or c == Hyphen or c == Underscore

  pure def isValidSystemName(chars: List[CharClass]): bool =
    chars.length() > 0
      and isLeadingAllowed(chars[0])
      and chars.indices().forall(i => i == 0 or isInnerAllowed(chars[i]))

  pure def evaluateForMode(m: Mode, chars: List[CharClass]): bool = match m {
    | Normal => isValidSystemName(chars)
    | AllowsEmpty =>
        if (chars.length() == 0) true
        else isValidSystemName(chars)
    | AllowsLeadingSymbol =>
        chars.length() > 0
          and isInnerAllowed(chars[0])
          and chars.indices().forall(i => i == 0 or isInnerAllowed(chars[i]))
    | AllowsInvalidInner =>
        chars.length() > 0 and isLeadingAllowed(chars[0])
  }

  pure def nameChars(c: NameCase): List[CharClass] = match c {
    | Empty => []
    | LeadingHyphen => [Hyphen, AsciiAlnum]
    | LeadingUnderscore => [Underscore, AsciiAlnum]
    | InvalidInner => [AsciiAlnum, Other, AsciiAlnum]
    | ValidSingle => [AsciiAlnum]
    | ValidWithSymbols => [AsciiAlnum, Hyphen, Underscore, AsciiAlnum]
  }

  pure val allCases: Set[NameCase] = Set(
    Empty,
    LeadingHyphen,
    LeadingUnderscore,
    InvalidInner,
    ValidSingle,
    ValidWithSymbols
  )

  pure def initialState(m: Mode): NameCheckState = {
    mode: m,
    lastCase: Empty,
    checked: false,
    accepted: false,
    systemCreated: false,
  }

  action initWith(m: Mode): bool = {
    state' = initialState(m)
  }

  action init = initWith(Normal)
  action initAllowsEmpty = initWith(AllowsEmpty)
  action initAllowsLeadingSymbol = initWith(AllowsLeadingSymbol)
  action initAllowsInvalidInner = initWith(AllowsInvalidInner)

  action checkCase(c: NameCase): bool = {
    val ok = evaluateForMode(state.mode, nameChars(c))
    state' = {
      ...state,
      lastCase: c,
      checked: true,
      accepted: ok,
      systemCreated: ok,
    }
  }

  action checkEmpty = checkCase(Empty)
  action checkLeadingHyphen = checkCase(LeadingHyphen)
  action checkLeadingUnderscore = checkCase(LeadingUnderscore)
  action checkInvalidInner = checkCase(InvalidInner)
  action checkValidSingle = checkCase(ValidSingle)
  action checkValidWithSymbols = checkCase(ValidWithSymbols)

  action step = {
    nondet c = allCases.oneOf()
    checkCase(c)
  }

  val emptyAlwaysRejected: bool =
    (state.checked and state.lastCase == Empty) implies (not(state.accepted) and not(state.systemCreated))

  val leadingSymbolAlwaysRejected: bool =
    (state.checked and (state.lastCase == LeadingHyphen or state.lastCase == LeadingUnderscore))
      implies (not(state.accepted) and not(state.systemCreated))

  val invalidInnerAlwaysRejected: bool =
    (state.checked and state.lastCase == InvalidInner) implies (not(state.accepted) and not(state.systemCreated))

  val validAlwaysAccepted: bool =
    (state.checked and (state.lastCase == ValidSingle or state.lastCase == ValidWithSymbols))
      implies (state.accepted and state.systemCreated)

  val outcomeMatchesPredicate: bool =
    state.checked implies (state.accepted == isValidSystemName(nameChars(state.lastCase)))

  val createdIffAccepted: bool =
    state.systemCreated == state.accepted

  val invariant: bool = all {
    emptyAlwaysRejected,
    leadingSymbolAlwaysRejected,
    invalidInnerAlwaysRejected,
    validAlwaysAccepted,
    outcomeMatchesPredicate,
    createdIffAccepted,
  }

  // Positive runs (Normal mode)

  run rejectEmptyNameTest =
    init
      .then(checkEmpty)
      .expect(state.checked and not(state.accepted) and not(state.systemCreated) and invariant)

  run rejectLeadingSymbolNamesTest =
    init
      .then(checkLeadingHyphen)
      .expect(not(state.accepted) and invariant)
      .then(checkLeadingUnderscore)
      .expect(not(state.accepted) and invariant)

  run rejectInvalidInnerNameTest =
    init
      .then(checkInvalidInner)
      .expect(not(state.accepted) and not(state.systemCreated) and invariant)

  run acceptValidNamesTest =
    init
      .then(checkValidSingle)
      .expect(state.accepted and state.systemCreated and invariant)
      .then(checkValidWithSymbols)
      .expect(state.accepted and state.systemCreated and invariant)

  // Negative-control runs (broken modes violate `invariant`)

  run allowsEmptyBreaksInvariantTest =
    initAllowsEmpty
      .then(checkEmpty)
      .expect(state.accepted and not(emptyAlwaysRejected) and not(invariant))

  run allowsLeadingSymbolBreaksInvariantTest =
    initAllowsLeadingSymbol
      .then(checkLeadingHyphen)
      .expect(state.accepted and not(leadingSymbolAlwaysRejected) and not(invariant))

  run allowsInvalidInnerBreaksInvariantTest =
    initAllowsInvalidInner
      .then(checkInvalidInner)
      .expect(state.accepted and not(invalidInnerAlwaysRejected) and not(invariant))
}
