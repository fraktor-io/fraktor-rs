-- SPDX-License-Identifier: Apache-2.0
import Wasm32Check

#print axioms wasm32_check_domain.total
#print axioms wasm32_check_domain.unclassified_iff
#print axioms wasm32_check_domain.layer_checks
#print axioms wasm32_check_domain.adaptor_follows_graph
#print axioms wasm32_check_domain.bundle_without_defaults_follows_graph
#print axioms wasm32_check_domain.bundle_default_follows_graph
#print axioms wasm32_check_domain.testkit_follows_graph
#print axioms wasm32_check_domain.check_iff
#print axioms wasm32_check_domain.exclude_iff
#print axioms wasm32_check_domain.layer_never_excluded
#print axioms wasm32_check_domain.cause_getrandom_first
#print axioms wasm32_check_domain.cause_mio_before_zstd_sys
#print axioms wasm32_check_domain.cause_zstd_sys
