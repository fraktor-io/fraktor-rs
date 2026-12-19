// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The branch-protection pin of CI Success (#1269, G5). After the switch-over, main's required
// status checks must be exactly CI Success, pinned to the App that publishes it. A pin that is
// removed (any source), set to another App, widened to any App (-1), or joined by another required
// check is rejected. `xtask protection-pin` decides it from the required_status_checks JSON.
module protection_pin {
  // pinned, unpinned, other-app, any-app, extra-check or six-checks (the configuration before it).
  var phase: int
  var shape: str
  var verdict: str

  pure def judge(s: str): str = if (s == "pinned") "pinned" else "rejected"
  action become(at: int, s: str): bool = all { phase == at, phase' = at + 1, shape' = s, verdict' = judge(s) }
  action init = all { phase' = 0, shape' = "six-checks", verdict' = judge("six-checks") }
  action switched = become(0, "pinned")
  action pinRemoved = become(1, "unpinned")
  action otherApp = become(2, "other-app")
  action anyApp = become(3, "any-app")
  action extraCheck = become(4, "extra-check")
  action restored = become(5, "pinned")
  // The walk ends once the pin is restored; the settings then stay as they are.
  action settled = all { phase == 6, phase' = phase, shape' = shape, verdict' = verdict }
  action step = any { switched, pinRemoved, otherApp, anyApp, extraCheck, restored, settled }

  val safe = (verdict == "pinned") == (shape == "pinned")

  run walkTest = init.then(all { assert(verdict == "rejected"), switched })
    .then(all { assert(verdict == "pinned"), pinRemoved })
    .then(all { assert(verdict == "rejected"), otherApp })
    .then(all { assert(verdict == "rejected"), anyApp })
    .then(all { assert(verdict == "rejected"), extraCheck })
    .then(all { assert(verdict == "rejected"), restored })
    .then(all { assert(safe and verdict == "pinned"), init })
}
