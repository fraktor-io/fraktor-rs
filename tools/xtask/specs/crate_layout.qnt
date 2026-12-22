// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// State machine for the Stage 4 crate-layout and old-path guard (#2183).
// Models the truth table for:
// 1. Workspace member directory validation (`crates/<group>/<role>` vs package name)
// 2. Tracked paths under `crates/` belonging to no workspace member (any file extension)
// 3. Text references to old flat paths vs the allowlist (every entry requires a line count)
//
// `step` chooses all boolean facts nondeterministically so `quint verify` covers every
// combination of simultaneous violations; `replayStep` walks the deterministic scenario
// sequence for `quint-connect` replay.
module crate_layout {
  type MemberState = { validName: bool, matchesDir: bool }
  type PathState = { inMember: bool, hasReplacement: bool }
  type RefState = { hasRef: bool, listed: bool, countMatches: bool }

  var phase: int
  var actionName: str
  var member: MemberState
  var tracked: PathState
  var textRef: RefState
  var memberVerdict: str
  var pathVerdict: str
  var refVerdict: str
  var passes: bool

  pure def decideMember(m: MemberState): str =
    if (not(m.validName)) "invalid-package-name"
    else if (m.matchesDir) "valid"
    else "wrong-directory"

  pure def decidePath(p: PathState): str =
    if (p.inMember) "in-workspace-member"
    else if (p.hasReplacement) "stray-with-replacement"
    else "stray-unknown"

  pure def decideRef(r: RefState): str =
    if (not(r.hasRef) and not(r.listed)) "clean"
    else if (r.hasRef and not(r.listed)) "unlisted-reference"
    else if (not(r.hasRef) and r.listed) "stale-allowlist-entry"
    else if (r.countMatches) "allowed"
    else "count-mismatch"

  pure def decidePass(mv: str, pv: str, rv: str): bool =
    and {
      mv == "valid",
      pv == "in-workspace-member",
      rv == "clean" or rv == "allowed",
    }

  action apply(nextPhase: int, name: str, m: MemberState, p: PathState, r: RefState): bool = all {
    val mv = decideMember(m)
    val pv = decidePath(p)
    val rv = decideRef(r)
    all {
      phase' = nextPhase,
      actionName' = name,
      member' = m,
      tracked' = p,
      textRef' = r,
      memberVerdict' = mv,
      pathVerdict' = pv,
      refVerdict' = rv,
      passes' = decidePass(mv, pv, rv),
    }
  }

  action init = apply(
    0,
    "init",
    { validName: true, matchesDir: true },
    { inMember: true, hasReplacement: false },
    { hasRef: false, listed: false, countMatches: false }
  )

  // Nondeterministic transition covering all combinations of violations for `quint verify`.
  action step = {
    nondet validName = Bool.oneOf()
    nondet matchesDir = Bool.oneOf()
    nondet inMember = Bool.oneOf()
    nondet hasReplacement = Bool.oneOf()
    nondet hasRef = Bool.oneOf()
    nondet listed = Bool.oneOf()
    nondet countMatches = Bool.oneOf()
    apply(
      0,
      "nondetStep",
      { validName: validName, matchesDir: matchesDir },
      { inMember: inMember, hasReplacement: hasReplacement },
      { hasRef: hasRef, listed: listed, countMatches: countMatches }
    )
  }

  action allowedRef = all {
    phase == 0,
    apply(
      1,
      "allowedRef",
      { validName: true, matchesDir: true },
      { inMember: true, hasReplacement: false },
      { hasRef: true, listed: true, countMatches: true }
    ),
  }

  action wrongMemberDir = all {
    phase == 1,
    apply(
      2,
      "wrongMemberDir",
      { validName: true, matchesDir: false },
      { inMember: true, hasReplacement: false },
      { hasRef: false, listed: false, countMatches: false }
    ),
  }

  action invalidPackageName = all {
    phase == 2,
    apply(
      3,
      "invalidPackageName",
      { validName: false, matchesDir: false },
      { inMember: true, hasReplacement: false },
      { hasRef: false, listed: false, countMatches: false }
    ),
  }

  action strayKnownCrate = all {
    phase == 3,
    apply(
      4,
      "strayKnownCrate",
      { validName: true, matchesDir: true },
      { inMember: false, hasReplacement: true },
      { hasRef: false, listed: false, countMatches: false }
    ),
  }

  action strayUnknownPath = all {
    phase == 4,
    apply(
      5,
      "strayUnknownPath",
      { validName: true, matchesDir: true },
      { inMember: false, hasReplacement: false },
      { hasRef: false, listed: false, countMatches: false }
    ),
  }

  action unlistedRef = all {
    phase == 5,
    apply(
      6,
      "unlistedRef",
      { validName: true, matchesDir: true },
      { inMember: true, hasReplacement: false },
      { hasRef: true, listed: false, countMatches: false }
    ),
  }

  action staleAllowlist = all {
    phase == 6,
    apply(
      7,
      "staleAllowlist",
      { validName: true, matchesDir: true },
      { inMember: true, hasReplacement: false },
      { hasRef: false, listed: true, countMatches: false }
    ),
  }

  action countMismatch = all {
    phase == 7,
    apply(
      8,
      "countMismatch",
      { validName: true, matchesDir: true },
      { inMember: true, hasReplacement: false },
      { hasRef: true, listed: true, countMatches: false }
    ),
  }

  action cleanTree = all {
    phase == 8,
    apply(
      0,
      "cleanTree",
      { validName: true, matchesDir: true },
      { inMember: true, hasReplacement: false },
      { hasRef: false, listed: false, countMatches: false }
    ),
  }

  action replayStep = any {
    allowedRef,
    wrongMemberDir,
    invalidPackageName,
    strayKnownCrate,
    strayUnknownPath,
    unlistedRef,
    staleAllowlist,
    countMismatch,
    cleanTree,
  }

  val memberRule = and {
    (not(member.validName)) implies (memberVerdict == "invalid-package-name" and not(passes)),
    (member.validName and not(member.matchesDir)) implies (memberVerdict == "wrong-directory" and not(passes)),
  }

  val strayPathRule = and {
    (not(tracked.inMember) and tracked.hasReplacement) implies (pathVerdict == "stray-with-replacement" and not(passes)),
    (not(tracked.inMember) and not(tracked.hasReplacement)) implies (pathVerdict == "stray-unknown" and not(passes)),
  }

  val refRule = and {
    (textRef.hasRef and not(textRef.listed)) implies (refVerdict == "unlisted-reference" and not(passes)),
    (not(textRef.hasRef) and textRef.listed) implies (refVerdict == "stale-allowlist-entry" and not(passes)),
    (textRef.hasRef and textRef.listed and not(textRef.countMatches))
      implies (refVerdict == "count-mismatch" and not(passes)),
    (textRef.hasRef and textRef.listed and textRef.countMatches) implies (refVerdict == "allowed"),
    (not(textRef.hasRef) and not(textRef.listed)) implies (refVerdict == "clean"),
  }

  val passExact = passes == and {
    member.validName,
    member.matchesDir,
    tracked.inMember,
    textRef.hasRef == textRef.listed,
    not(textRef.hasRef and textRef.listed and not(textRef.countMatches)),
  }

  val invariant = and {
    memberRule,
    strayPathRule,
    refRule,
    passExact,
  }

  run allScenariosTest =
    init
      .then(allowedRef)
      .then(wrongMemberDir)
      .then(invalidPackageName)
      .then(strayKnownCrate)
      .then(strayUnknownPath)
      .then(unlistedRef)
      .then(staleAllowlist)
      .then(countMismatch)
      .then(cleanTree)
      .expect(passes and invariant)
}
