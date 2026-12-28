/- Proofs about the roles that only the data center may have (#884).

`Roles::new` refuses a role when `is_reserved` holds for its bytes. No model has the names of roles, so the
rule comes from the lines of Apache Pekko v2.0.0 that `Spec.Reserved` cites. -/
import ClusterDomain.Funs
import ClusterDomain.Spec

namespace ClusterDomain.RoleProofs

open Aeneas Aeneas.Std Result fraktor_cluster_kernel_domain ClusterDomain.Spec
open member.reserved_role

/-- The slice holds the UTF-8 bytes of the text, as `str::as_bytes` gives them. -/
def IsUtf8Of (bytes : Slice U8) (text : String) : Prop :=
  bytes.val.map (·.val) = text.toByteArray.data.toList.map UInt8.toNat

/-- For every sequence of bytes, also one that is no text, the crate answers, and says yes exactly when the
bytes start with `d`, `c` and `-`. -/
theorem is_reserved_bytes (role : Slice U8) :
    is_reserved role = ok (decide ([100#u8, 99#u8, 45#u8] <+: role.val)) := by
  rcases h : role.val with _ | ⟨a, _ | ⟨b, _ | ⟨c, l⟩⟩⟩
  · simp [is_reserved, Slice.len, h]
  · simp [is_reserved, Slice.len, h]
  · simp [is_reserved, Slice.len, h]
  · by_cases first : a = 100#u8
    · by_cases second : b = 99#u8
      · subst first second
        simp [is_reserved, Slice.len, Slice.index_usize, h, eq_comm (a := c)]
      · subst first
        simp [is_reserved, Slice.len, Slice.index_usize, h, second, Ne.symm second]
    · simp [is_reserved, Slice.len, Slice.index_usize, h, first, Ne.symm first]

private theorem prefix_map {α β : Type} {f : α → β} (injective : Function.Injective f) (l m : List α) :
    l.map f <+: m.map f ↔ l <+: m := by
  rw [List.prefix_iff_eq_take, List.prefix_iff_eq_take, List.length_map, ← List.map_take]
  exact (List.map_injective_iff.mpr injective).eq_iff

/-- Reading the prefix as bytes is the same as reading it as characters. -/
theorem reserved_iff_bytes (text : String) :
    Reserved text ↔ dcRolePrefix.toByteArray.data.toList <+: text.toByteArray.data.toList := by
  unfold Reserved
  constructor
  · rintro ⟨rest, h⟩
    refine ⟨rest.utf8Encode.data.toList, ?_⟩
    rw [← String.utf8Encode_toList (b := text), ← h, List.utf8Encode_append,
      String.utf8Encode_toList]
    simp
  · rintro ⟨rest, h⟩
    apply List.isPrefix_of_utf8Encode_append_eq_utf8Encode ⟨rest.toArray⟩
    rw [String.utf8Encode_toList, String.utf8Encode_toList]
    apply ByteArray.ext
    apply Array.toList_inj.mp
    simpa using h

/-- For every role, the crate refuses it exactly when upstream does. -/
theorem is_reserved_refines (role : Slice U8) (text : String) (h : IsUtf8Of role text) :
    ∃ answer, is_reserved role = ok answer ∧ (answer = true ↔ Reserved text) := by
  refine ⟨_, is_reserved_bytes role, ?_⟩
  rw [decide_eq_true_iff, reserved_iff_bytes,
    ← prefix_map (f := UInt8.toNat) (fun _ _ => UInt8.toNat_inj.mp),
    ← prefix_map (f := fun byte : U8 => byte.val) (fun _ _ => UScalar.eq_of_val_eq), h]
  rfl

/-- The prefix itself is reserved, and nothing shorter is, nor a text in capitals. -/
theorem the_ends_of_the_rule :
    Reserved "dc-" ∧ Reserved "dc-west" ∧ ¬ Reserved "" ∧ ¬ Reserved "dc" ∧ ¬ Reserved "DC-west" ∧
      ¬ Reserved "adc-" := by
  unfold Reserved
  decide

/-- The role that names the data center (`ClusterSettings.scala:168`) is one that no member may configure. -/
theorem the_role_of_a_data_center_is_reserved (data_center : String) :
    Reserved (dcRolePrefix ++ data_center) := by
  simp [Reserved]

/-- Whatever roles the crate accepts, only the added one names a data center, and it names this one. Without a
configured role this is the default (`ClusterSettings.scala:163-169`). -/
theorem one_role_names_the_data_center (configured : Set String) (data_center : String)
    (accepted : ∀ role ∈ configured, ∃ bytes, IsUtf8Of bytes role ∧ is_reserved bytes = ok false) :
    ∀ role ∈ insert (dcRolePrefix ++ data_center) configured,
      Reserved role ↔ role = dcRolePrefix ++ data_center := by
  intro role member
  constructor
  · intro reserved
    rcases member with same | member
    · exact same
    · obtain ⟨bytes, utf8, no⟩ := accepted role member
      obtain ⟨answer, yes, rule⟩ := is_reserved_refines bytes role utf8
      rw [no, ok.injEq] at yes
      exact absurd (yes ▸ rule.mpr reserved) (by simp)
  · rintro rfl
    exact the_role_of_a_data_center_is_reserved data_center

/-- The roles of two data centers differ. -/
theorem the_role_tells_the_data_center (a b : String) (same : dcRolePrefix ++ a = dcRolePrefix ++ b) :
    a = b := by
  have chars := congrArg String.toList same
  simp only [String.toList_append] at chars
  exact String.toList_inj.mp (List.append_cancel_left chars)

end ClusterDomain.RoleProofs
