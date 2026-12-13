-- Prints the axioms of each theorem; check.sh fails on any beyond the standard three.
import HeavyQueueGuard
import LedgerDomain
open ledger_domain
#print axioms not_built_done
#print axioms mixed_done
#print axioms green_done_has_no_ignored_tests
#print axioms green_counts_clean
#print axioms goal_complete_iff
#print axioms green_done_counts
#print axioms green_with_mismatched_counts_is_not_done
#print axioms record_rules_agree
#print axioms padded_not_built_name
