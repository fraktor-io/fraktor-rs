-- SPDX-License-Identifier: Apache-2.0
import XtaskReleaseDomain

#print axioms ReleasePolicy.stale_rejected
#print axioms ReleasePolicy.only_complete_advances
#print axioms ReleasePolicy.pending_survives
#print axioms ReleasePolicy.reserved_never_retags
#print axioms ReleasePolicy.exact_evidence
#print axioms ReleasePolicy.only_verified
#print axioms ReleasePolicy.dependency_identity
#print axioms ReleasePolicy.eligible_exact
#print axioms ReleasePolicy.increasing_stable
#print axioms RecoveryPolicy.reservation_with_digest_rejected
#print axioms RecoveryPolicy.completion_exact
#print axioms RecoveryPolicy.registry_exact
#print axioms RecoveryPolicy.approval_exact
#print axioms RecoveryPolicy.grant_half_open
#print axioms RecoveryPolicy.missing_receipt
#print axioms RecoveryPolicy.last_package
#print axioms RecoveryPolicy.lost_response
#print axioms RecoveryPolicy.external_never_advances
#print axioms RecoveryPolicy.intent_matches_exact
