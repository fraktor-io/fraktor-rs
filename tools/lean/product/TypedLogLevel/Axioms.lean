-- SPDX-License-Identifier: Apache-2.0
import TypedLogLevel

#print axioms TypedLogLevel.Proofs.rank_strict_order
#print axioms TypedLogLevel.Proofs.rank_injective
#print axioms TypedLogLevel.Proofs.classic_code_round_trip
#print axioms TypedLogLevel.Proofs.from_classic_code_off_is_none
#print axioms TypedLogLevel.Proofs.trace_has_no_classic_level
#print axioms TypedLogLevel.Proofs.off_disables_all_levels
#print axioms TypedLogLevel.Proofs.debug_stream_enables_all_levels
#print axioms TypedLogLevel.Proofs.info_stream_disables_debug_and_trace
#print axioms TypedLogLevel.Proofs.trace_enabled_iff_debug_stream
#print axioms TypedLogLevel.Proofs.matches_filter_none_accepts_all
#print axioms TypedLogLevel.Proofs.matches_filter_exact
#print axioms TypedLogLevel.Proofs.trace_filter_matches_only_trace
#print axioms TypedLogLevel.Proofs.keeps_cause_spec
#print axioms TypedLogLevel.Proofs.trace_filter_rejects_debug
#print axioms TypedLogLevel.Proofs.debug_filter_rejects_trace
