import HeavyQueueGuard
import Address.Proofs
import Address.TraitLaws

#print axioms Address.Proofs.with_optional_host_port_preserves_fields
#print axioms Address.Proofs.new_is_local
#print axioms Address.Proofs.with_host_port_preserves_fields
#print axioms Address.Proofs.scope_matches_host_presence
#print axioms Address.Proofs.uri_authority_absent_user_and_port_is_local
#print axioms Address.Proofs.uri_authority_user_and_port_is_remote
#print axioms Address.Proofs.uri_authority_rejects_mismatched_user_and_port
#print axioms Address.Proofs.invalid_host_suffix_matches
#print axioms Address.Proofs.absent_host_has_no_invalid_characters
#print axioms Address.Proofs.present_host_checks_its_final_label
#print axioms Address.Proofs.compare_units_refines
#print axioms Address.Proofs.ordering_is_lexicographic
#print axioms Address.Proofs.equality_is_fieldwise
#print axioms Address.Proofs.compare_text_refines
#print axioms Address.Proofs.absent_host_sorts_before_present
#print axioms Address.Proofs.from_authority_accepts_iff_valid_authority
#print axioms Address.Proofs.constructor_accepts_iff_predicate
#print axioms Address.TraitLaws.cmp_refines
#print axioms Address.TraitLaws.partial_cmp_refines
#print axioms Address.TraitLaws.eq_refl
#print axioms Address.TraitLaws.eq_symm
#print axioms Address.TraitLaws.eq_trans
#print axioms Address.TraitLaws.cmp_refl
#print axioms Address.TraitLaws.partial_cmp_refl
#print axioms Address.TraitLaws.cmp_swap
#print axioms Address.TraitLaws.cmp_antisymm
#print axioms Address.TraitLaws.cmp_lt_trans
#print axioms Address.TraitLaws.cmp_le_trans
#print axioms Address.TraitLaws.cmp_total
#print axioms Address.TraitLaws.partial_cmp_coherent_with_cmp
#print axioms Address.TraitLaws.cmp_eq_iff_eq
#print axioms Address.TraitLaws.partial_cmp_eq_iff_eq
