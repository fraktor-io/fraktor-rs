// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{check_refusal, reconcile_outcome, refusal_fatal, Reconcile, Scan};

#[test]
fn a_refusal_requires_proof_that_every_pr_moved() {
  for current in [true, false] {
    for observed in [true, false] {
      let fatal = refusal_fatal(check_refusal(current, observed));
      let result = reconcile_outcome(Scan::Complete, fatal, true);
      if observed && !current {
        assert!(matches!(result, Reconcile::Warning));
      } else {
        assert!(matches!(result, Reconcile::Failure));
      }
    }
  }
}
