-- SPDX-License-Identifier: Apache-2.0
import PrReadiness
#print axioms PrReadiness.transient_never_fatal
#print axioms PrReadiness.retry_preserves_pending
#print axioms PrReadiness.blocked_unknown_failure
#print axioms PrReadiness.green_requires_evidence
#print axioms PrReadiness.error_iff_fatal
#print axioms PrReadiness.exhausted_clear_pending
#print axioms PrReadiness.rate_limit_is_transient
#print axioms PrReadiness.partial_is_transient
#print axioms PrReadiness.permission_denied_fatal
#print axioms PrReadiness.ack_never_settles_lost_write
#print axioms PrReadiness.observed_overwrite_requires_repair
#print axioms PrReadiness.blocked_sends_nothing
#print axioms PrReadiness.failed_correction_blocks
#print axioms PrReadiness.only_observation_settles_loss
#print axioms PrReadiness.no_repair_iff_settled
#print axioms PrReadiness.next_run_may_repair
