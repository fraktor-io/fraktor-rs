// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The coverage badge pipeline (#1134): verified llvm.info -> coverage.json.
module coverage_badge {
  // kind: how the llvm.info input is shaped.
  //   valid        consistent SF/DA/LF/LH/end_of_record records totalling `lf` lines, `lh` hit
  //   missing      no file at the --lcov path
  //   empty        a zero-byte file
  //   malformed    a record key the collector never writes
  //   inconsistent an LH header that disagrees with the DA hit count
  type Input = { kind: str, lf: int, lh: int }

  var index: int
  var lastKind: str
  var lastLf: int
  var lastLh: int
  var lastExit: int
  var lastWritten: bool
  var lastTenths: int
  var lastColor: str

  pure def rounded(lh: int, lf: int): int = {
    val q = (lh * 1000) / lf
    val r = (lh * 1000) % lf
    if (r >= lf - r) q + 1 else q
  }

  pure def tier(t: int): str =
    if (t >= 900) "brightgreen"
    else if (t >= 800) "green"
    else if (t >= 700) "yellowgreen"
    else if (t >= 600) "yellow"
    else if (t >= 500) "orange"
    else "red"

  pure def accepted(i: Input): bool = i.kind == "valid" and i.lf > 0 and i.lh <= i.lf

  pure val inputs: List[Input] = [
    { kind: "valid", lf: 1000, lh: 784 },
    { kind: "valid", lf: 1000, lh: 1000 },
    { kind: "valid", lf: 1000, lh: 900 },
    { kind: "valid", lf: 1000, lh: 899 },
    { kind: "valid", lf: 1000, lh: 800 },
    { kind: "valid", lf: 1000, lh: 799 },
    { kind: "valid", lf: 1000, lh: 700 },
    { kind: "valid", lf: 1000, lh: 699 },
    { kind: "valid", lf: 1000, lh: 600 },
    { kind: "valid", lf: 1000, lh: 599 },
    { kind: "valid", lf: 1000, lh: 500 },
    { kind: "valid", lf: 1000, lh: 499 },
    { kind: "valid", lf: 20000, lh: 17999 },
    { kind: "valid", lf: 20000, lh: 17990 },
    { kind: "valid", lf: 20000, lh: 17989 },
    { kind: "valid", lf: 3, lh: 2 },
    { kind: "valid", lf: 3, lh: 1 },
    { kind: "valid", lf: 7, lh: 0 },
    { kind: "valid", lf: 0, lh: 0 },
    { kind: "missing", lf: 10, lh: 5 },
    { kind: "empty", lf: 0, lh: 0 },
    { kind: "malformed", lf: 10, lh: 5 },
    { kind: "inconsistent", lf: 10, lh: 11 },
    { kind: "inconsistent", lf: 10, lh: 4 },
  ]

  action init = all {
    index' = 0,
    lastKind' = "none",
    lastLf' = 0,
    lastLh' = 0,
    lastExit' = -1,
    lastWritten' = false,
    lastTenths' = -1,
    lastColor' = "",
  }

  action apply(i: Input): bool = {
    val ok = accepted(i)
    val t = if (ok) rounded(i.lh, i.lf) else -1
    all {
      index' = index + 1,
      lastKind' = i.kind,
      lastLf' = i.lf,
      lastLh' = i.lh,
      lastExit' = if (ok) 0 else 1,
      lastWritten' = ok,
      lastTenths' = t,
      lastColor' = if (ok) tier(t) else "",
    }
  }

  action step = {
    nondet k = 0.to(inputs.length() - 1).oneOf()
    apply(inputs[k])
  }

  action replay = apply(inputs[index % inputs.length()])

  // A badge exists only for a valid, non-empty ratio, and then the process exits 0.
  val failClosed = and {
    lastWritten iff lastExit == 0,
    lastWritten implies (lastKind == "valid" and lastLf > 0 and lastLh <= lastLf),
    not(lastWritten) implies (lastTenths == -1 and lastColor == ""),
  }

  // The rounded percentage stays within 0.0%..100.0% and is 100.0% for full coverage.
  val bounded = lastWritten implies and {
    0 <= lastTenths,
    lastTenths <= 1000,
    lastLh == lastLf implies lastTenths == 1000,
    lastLh == 0 implies lastTenths == 0,
  }

  // Rounding is to the nearest tenth with halves going up: 2*lf*t <= 2000*lh + lf < 2*lf*(t + 1).
  val nearest = lastWritten implies and {
    2 * lastLf * lastTenths <= 2000 * lastLh + lastLf,
    2000 * lastLh + lastLf < 2 * lastLf * (lastTenths + 1),
  }

  // Each color starts exactly at its ten-percent boundary.
  val tiers = lastWritten implies and {
    lastTenths >= 900 iff lastColor == "brightgreen",
    (lastTenths >= 800 and lastTenths < 900) iff lastColor == "green",
    (lastTenths >= 700 and lastTenths < 800) iff lastColor == "yellowgreen",
    (lastTenths >= 600 and lastTenths < 700) iff lastColor == "yellow",
    (lastTenths >= 500 and lastTenths < 600) iff lastColor == "orange",
    lastTenths < 500 iff lastColor == "red",
  }

  val safe = failClosed and bounded and nearest and tiers

  run rejectsNoLinesTest =
    init.then(apply({ kind: "valid", lf: 0, lh: 0 })).expect(not(lastWritten) and lastExit == 1)

  run roundsOntoBoundaryTest =
    init.then(apply({ kind: "valid", lf: 20000, lh: 17999 })).expect(lastTenths == 900 and lastColor == "brightgreen")

  run rejectsExcessTest =
    init.then(apply({ kind: "inconsistent", lf: 10, lh: 11 })).expect(not(lastWritten) and lastTenths == -1)
}
