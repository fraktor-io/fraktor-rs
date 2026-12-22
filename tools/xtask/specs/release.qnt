// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module release {
  var phase: int
  var selected: str

  // First-parent positions: audited baseline 0, bump 1, later unrelated tip 2.
  pure val baseline = 0
  pure val bump = 1
  pure def nominate(main: int, observed: int, tag: int, manifest: int): str =
    if (main != observed or (tag != 0 and tag != bump) or
        (manifest != 0 and manifest != tag)) "reject"
    else if (bump <= baseline or bump > main or manifest == bump) "none"
    else if (tag == bump) "publish"
    else "tag"

  action read(n: int, main: int, observed: int, tag: int, manifest: int): bool = all {
    phase' = n,
    selected' = nominate(main, observed, tag, manifest)
  }
  action init = read(0, 1, 1, 0, 0)
  action cancel = all { phase == 0, read(1, 2, 2, 0, 0) }
  action equalRefs = all { phase == 1, read(2, 2, 2, 0, 0) }
  action stale = all { phase == 2, read(3, 1, 2, 0, 0) }
  action reserved = all { phase == 3, read(4, 2, 2, 1, 0) }
  action completed = all { phase == 4, read(5, 2, 2, 1, 1) }
  action replay = all { phase == 5 or phase == 6, read(6, 2, 2, 1, 1) }
  action step = any { cancel, equalRefs, stale, reserved, completed, replay }
  val safe = and {
    (selected == "tag") == (phase <= 2),
    (selected == "reject") == (phase == 3),
    (selected == "publish") == (phase == 4),
    (selected == "none") == (phase >= 5),
    nominate(2, 2, 2, 0) == "reject",
    nominate(2, 2, 1, 2) == "reject"
  }

  run tagThenPublishThenNothingTest =
    init
      .expect(selected == "tag")
      .then(cancel)
      .then(equalRefs)
      .expect(selected == "tag")
      .then(stale)
      .expect(selected == "reject")
      .then(reserved)
      .expect(selected == "publish")
      .then(completed)
      .expect(selected == "none")
      .then(replay)
      .expect(selected == "none" and safe)
}
