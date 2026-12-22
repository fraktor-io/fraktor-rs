// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module recovery {
  var phase: int
  var result: str
  pure def query(found: bool, same: bool): str =
    if (not(found)) "reconcile-only" else if (same) "confirmed-no-resend" else "reject"
  pure def draft(actor: int, now: int): str =
    if (actor == 42 and 10 <= now and now < 20) "reviewed-draft" else "reject"
  action see(n: int, answer: str): bool = all {phase' = n, result' = answer}
  action init = see(0, "unsent 1")
  action lost = all { phase == 0, see(1, "reconcile 1 unsent 2") }
  action absent = all { phase == 1, see(2, query(false, false)) }
  action wrong = all { phase == 2, see(3, query(true, false)) }
  action confirmed = all { phase == 3, see(4, query(true, true)) }
  action impersonator = all { phase == 4, see(5, draft(13, 19)) }
  action owner = all { phase == 5, see(6, draft(42, 19)) }
  action expired = all { phase == 6, see(7, draft(42, 20)) }
  action substituted = all { phase == 7 or phase == 8, see(8, query(true, false)) }
  action step = any {lost, absent, wrong, confirmed, impersonator, owner, expired, substituted}
  val safe = and {
    (result == "confirmed-no-resend") == (phase == 4),
    (result == "reviewed-draft") == (phase == 6),
    (result == "reject") == Set(3,5,7,8).contains(phase),
    result != "resend"
  }

  run lostAnswerIsNeverResentTest =
    init
      .then(lost)
      .then(absent)
      .expect(result == "reconcile-only")
      .then(wrong)
      .expect(result == "reject")
      .then(confirmed)
      .expect(result == "confirmed-no-resend" and safe)

  run onlyTheOwnerReviewsInTimeTest =
    init
      .then(lost)
      .then(absent)
      .then(wrong)
      .then(confirmed)
      .then(impersonator)
      .expect(result == "reject")
      .then(owner)
      .expect(result == "reviewed-draft")
      .then(expired)
      .expect(result == "reject" and safe)
}
