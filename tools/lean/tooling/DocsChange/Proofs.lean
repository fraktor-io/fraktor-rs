-- SPDX-License-Identifier: Apache-2.0
import DocsChange.Funs
import DocsChange.Spec

/-! Proofs about `is_docs_change`, the rule by which a change takes the light documentation route,
over every path and both kinds of file.

`accepted_iff` and `rejected_iff` say that the function always answers and that its answer is
`Spec.Accepted`. The other theorems follow from these two for whole families of paths.

`tools/xtask/specs/boundary/docs_change_boundary.qnt` states the same rules on paths whose parts are
apart. `tools/xtask/tests/docs_change_mbt.rs` replays it on the classifier. Each negative control in
the last column breaks the invariant of its row.

| Theorem | Quint invariant | Negative control |
|---|---|---|
| `accepted_iff`, `rejected_iff` | `contractHolds` with `isAccepted` | every `mutant...Test` |
| `irregular_is_rejected` | `irregularIsRejected` | `mutantSymbolicLinkTest` |
| `ledger_file_iff` | `ledgerFile` | `mutantLedgerDataTest` |
| `crate_file_is_rejected` | `crateFileIsRejected` | `mutantCratePageTest` |
| `script_is_rejected` | `scriptIsRejected` | |
| `workflow_file_iff` | `workflowFile` | |
| `github_code_is_rejected` | `githubCodeIsRejected` | `mutantActionPageTest` |
| `test_page_is_rejected` | `testPageIsRejected` | |
| `tool_source_is_rejected` | `toolSourceIsRejected` | |
| `model_is_rejected` | `modelIsRejected` | `mutantQuintModelTest` |
| `docs_file_iff` | `docsFile` | |
| `root_file_iff` | `rootFile` | |
| `github_document_is_accepted` | `githubDocumentIsAccepted` | |
| `site_file_iff` | `siteFile` | `mutantQuintModelTest` |

The second half of `contractHolds`, about a change of several paths, has no theorem here. The model
covers it for a sample of changes, with `mixedChangeTest` and `mutantMixedChangeTest`. -/

namespace DocsChange.Proofs
open Aeneas Aeneas.Std Result xtask_domain DocsChange.Spec

/-! ### Texts -/

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ r => p r ⦄) :
    ∃ r, m = ok r ∧ p r := by
  cases hm : m with
  | ret r => exact ⟨r, rfl, by simpa [hm] using h⟩
  | _ => simp_all

private theorem equal_loop_eq (left right : Slice U8) (index : Usize)
    (same : left.val.length = right.val.length) :
    docs_change.equal_loop left right index =
      ok (decide (left.val.drop index.val = right.val.drop index.val)) := by
  unfold docs_change.equal_loop
  by_cases hi : index.val < left.val.length
  · have hr : index.val < right.val.length := same ▸ hi
    have ci : index < Slice.len left := by scalar_tac
    obtain ⟨a, ea, ha⟩ := ok_of (Slice.index_usize_spec left index hi)
    obtain ⟨b, eb, hb⟩ := ok_of (Slice.index_usize_spec right index hr)
    obtain ⟨next, en, hn⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have hn : next.val = index.val + 1 := by scalar_tac
    simp only [ci, ite_true, ea, eb, bind_ok, en]
    rw [List.drop_eq_getElem_cons hi, List.drop_eq_getElem_cons hr, ← ha, ← hb]
    by_cases e : a = b
    · simp only [e, bne_self_eq_false, Bool.false_eq_true, ite_false]
      rw [equal_loop_eq left right next same, hn]
      simp
    · have : a.val ≠ b.val := fun h => e (UScalar.eq_of_val_eq h)
      simp [this]
  · have ci : ¬ index < Slice.len left := by scalar_tac
    have hr : ¬ index.val < right.val.length := same ▸ hi
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi), List.drop_eq_nil_of_le (not_lt.mp hr)]
termination_by left.val.length - index.val
decreasing_by scalar_tac

private theorem equal_eq (left right : Slice U8) :
    docs_change.equal left right = ok (decide (left.val = right.val)) := by
  unfold docs_change.equal
  by_cases h : left.val.length = right.val.length
  · have c : (Slice.len left != Slice.len right) = false := by
      simp only [bne_eq_false_iff_eq]
      scalar_tac
    simp only [c, Bool.false_eq_true, ite_false]
    simpa using equal_loop_eq left right 0#usize h
  · have c : (Slice.len left != Slice.len right) = true := by
      simp only [bne_iff_ne]
      scalar_tac
    have : left.val ≠ right.val := fun e => h (congrArg List.length e)
    simp [c, this]

private theorem starts_with_eq (text start : Slice U8) :
    docs_change.starts_with text start = ok (decide (start.val <+: text.val)) := by
  unfold docs_change.starts_with
  by_cases h : start.val.length ≤ text.val.length
  · have c : ¬ Slice.len start > Slice.len text := by scalar_tac
    obtain ⟨⟨a, b⟩, e, _, _, ha, _⟩ :=
      ok_of (core.slice.Slice.split_at.spec text (Slice.len start) (by scalar_tac))
    have hlen : (Slice.len start).val = start.val.length := by scalar_tac
    rw [hlen] at ha
    simp only [c, ite_false, e, bind_ok, equal_eq]
    change ok (decide (a.val = start.val)) = _
    rw [ha]
    congr 1
    exact decide_eq_decide.mpr (eq_comm.trans List.prefix_iff_eq_take.symm)
  · have c : Slice.len start > Slice.len text := by scalar_tac
    have : ¬ start.val <+: text.val := fun p => h p.length_le
    simp [c, this]

private theorem ends_with_eq (text last : Slice U8) :
    docs_change.ends_with text last = ok (decide (last.val <:+ text.val)) := by
  unfold docs_change.ends_with
  by_cases h : last.val.length ≤ text.val.length
  · have c : ¬ Slice.len last > Slice.len text := by scalar_tac
    obtain ⟨start, es, hs⟩ :=
      ok_of (Usize.sub_spec (x := Slice.len text) (y := Slice.len last) (by scalar_tac))
    have hs : start.val = text.val.length - last.val.length := by scalar_tac
    obtain ⟨⟨a, b⟩, e, _, _, _, hb⟩ :=
      ok_of (core.slice.Slice.split_at.spec text start (by scalar_tac))
    rw [hs] at hb
    simp only [c, ite_false, es, e, bind_ok, equal_eq]
    change ok (decide (b.val = last.val)) = _
    rw [hb]
    congr 1
    exact decide_eq_decide.mpr (eq_comm.trans List.suffix_iff_eq_drop.symm)
  · have c : Slice.len last > Slice.len text := by scalar_tac
    have : ¬ last.val <:+ text.val := fun p => h p.length_le
    simp [c, this]

private theorem contains_loop_eq (text part : Slice U8) (nonempty : part.val ≠ []) (index : Usize) :
    docs_change.contains_loop text part index =
      ok (decide (part.val <:+: text.val.drop index.val)) := by
  unfold docs_change.contains_loop
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    obtain ⟨⟨a, b⟩, e, _, _, _, hb⟩ :=
      ok_of (core.slice.Slice.split_at.spec text index (by scalar_tac))
    obtain ⟨next, en, hn⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have hn : next.val = index.val + 1 := by scalar_tac
    simp only [ci, ite_true, e, bind_ok, starts_with_eq, en]
    change (if decide (part.val <+: b.val) = true then ok true
      else docs_change.contains_loop text part next) = _
    rw [hb]
    have split : part.val <:+: text.val.drop index.val ↔
        part.val <+: text.val.drop index.val ∨ part.val <:+: text.val.drop next.val := by
      rw [hn, List.drop_eq_getElem_cons hi, List.infix_cons_iff]
    by_cases p : part.val <+: text.val.drop index.val
    · simp [p, split]
    · simp only [p, decide_false, Bool.false_eq_true, ite_false]
      rw [contains_loop_eq text part nonempty next]
      simp [split, p]
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi), nonempty]
termination_by text.val.length - index.val
decreasing_by scalar_tac

private theorem contains_eq (text part : Slice U8) (nonempty : part.val ≠ []) :
    docs_change.contains text part = ok (decide (part.val <:+: text.val)) := by
  simpa using contains_loop_eq text part nonempty 0#usize

/-! ### The names of the rules -/

private theorem ledger_data_eq : (Array.to_slice docs_change.LEDGER_DATA).val =
    ascii "ledger/nodes.yaml" := by
  rw [Array.val_to_slice]
  simp only [docs_change.LEDGER_DATA]
  decide

private theorem website_eq : (Array.to_slice docs_change.WEBSITE).val = ascii "website/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.WEBSITE]
  decide

private theorem semantic_verify_eq : (Array.to_slice docs_change.SEMANTIC_VERIFY).val =
    ascii "tools/doc-semantic-verify/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.SEMANTIC_VERIFY]
  decide

private theorem quint_suffix_eq : (Array.to_slice docs_change.QUINT_SUFFIX).val = ascii ".qnt" := by
  rw [Array.val_to_slice]
  simp only [docs_change.QUINT_SUFFIX]
  decide

private theorem github_eq : (Array.to_slice docs_change.GITHUB).val = ascii ".github/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.GITHUB]
  decide

private theorem github_actions_eq : (Array.to_slice docs_change.GITHUB_ACTIONS).val =
    ascii ".github/actions/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.GITHUB_ACTIONS]
  decide

private theorem github_tests_eq : (Array.to_slice docs_change.GITHUB_TESTS).val =
    ascii ".github/tests/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.GITHUB_TESTS]
  decide

private theorem codeowners_eq : (Array.to_slice docs_change.CODEOWNERS).val =
    ascii ".github/CODEOWNERS" := by
  rw [Array.val_to_slice]
  simp only [docs_change.CODEOWNERS]
  decide

private theorem issue_templates_eq : (Array.to_slice docs_change.ISSUE_TEMPLATES).val =
    ascii ".github/ISSUE_TEMPLATE/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.ISSUE_TEMPLATES]
  decide

private theorem yaml_suffix_eq : (Array.to_slice docs_change.YAML_SUFFIX).val = ascii ".yaml" := by
  rw [Array.val_to_slice]
  simp only [docs_change.YAML_SUFFIX]
  decide

private theorem yml_suffix_eq : (Array.to_slice docs_change.YML_SUFFIX).val = ascii ".yml" := by
  rw [Array.val_to_slice]
  simp only [docs_change.YML_SUFFIX]
  decide

private theorem markdown_suffix_eq : (Array.to_slice docs_change.MARKDOWN_SUFFIX).val =
    ascii ".md" := by
  rw [Array.val_to_slice]
  simp only [docs_change.MARKDOWN_SUFFIX]
  decide

private theorem png_suffix_eq : (Array.to_slice docs_change.PNG_SUFFIX).val = ascii ".png" := by
  rw [Array.val_to_slice]
  simp only [docs_change.PNG_SUFFIX]
  decide

private theorem spec_kind_page_eq : (Array.to_slice docs_change.SPEC_KIND_PAGE).val =
    ascii "docs/design/spec-kind.md" := by
  rw [Array.val_to_slice]
  simp only [docs_change.SPEC_KIND_PAGE]
  decide

private theorem spec_kind_page_ja_eq : (Array.to_slice docs_change.SPEC_KIND_PAGE_JA).val =
    ascii "docs/design/spec-kind.ja.md" := by
  rw [Array.val_to_slice]
  simp only [docs_change.SPEC_KIND_PAGE_JA]
  decide

private theorem crates_eq : (Array.to_slice docs_change.CRATES).val = ascii "crates/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.CRATES]
  decide

private theorem tools_eq : (Array.to_slice docs_change.TOOLS).val = ascii "tools/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.TOOLS]
  decide

private theorem sources_eq : (Array.to_slice docs_change.SOURCES).val = ascii "/src/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.SOURCES]
  decide

private theorem tests_eq : (Array.to_slice docs_change.TESTS).val = ascii "/tests/" := by
  rw [Array.val_to_slice]
  simp only [docs_change.TESTS]
  decide

/-! ### Rules -/

/-- Two directories of which neither holds the other share no path. -/
private theorem apart {one other path : List U8} (h : ¬ one <+: other ∧ ¬ other <+: one)
    (p : one <+: path) : ¬ other <+: path := fun q =>
  (List.prefix_or_prefix_of_prefix p q).elim h.1 h.2

/-- Two suffixes of which neither holds the other end no common path. -/
private theorem other_suffix {one other path : List U8} (h : ¬ one <:+ other ∧ ¬ other <:+ one)
    (p : one <:+ path) : ¬ other <:+ path := fun q =>
  (List.suffix_or_suffix_of_suffix p q).elim h.1 h.2

private theorem text_or_image_eq (path : Slice U8) [Decidable (TextOrImage path.val)] :
    docs_change.is_text_or_image path = ok (decide (TextOrImage path.val)) := by
  unfold docs_change.is_text_or_image
  simp only [lift, bind_ok, ends_with_eq, markdown_suffix_eq, png_suffix_eq]
  by_cases h : ascii ".md" <:+ path.val <;> simp [TextOrImage, Named, h]

private theorem read_by_tests_eq (path : Slice U8) :
    docs_change.is_read_by_tests path = ok (decide (path.val ∈ testPages)) := by
  unfold docs_change.is_read_by_tests
  simp only [lift, bind_ok, equal_eq, spec_kind_page_eq, spec_kind_page_ja_eq]
  by_cases h : path.val = ascii "docs/design/spec-kind.md" <;> simp [testPages, h]

private theorem code_directory_eq (path : Slice U8) [Decidable (InCode path.val)] :
    docs_change.is_code_directory path = ok (decide (InCode path.val)) := by
  unfold docs_change.is_code_directory
  have hs : (Array.to_slice docs_change.SOURCES).val ≠ [] := by rw [sources_eq]; decide
  have ht : (Array.to_slice docs_change.TESTS).val ≠ [] := by rw [tests_eq]; decide
  simp only [lift, bind_ok, starts_with_eq, contains_eq _ _ hs, contains_eq _ _ ht, crates_eq,
    tools_eq, sources_eq, tests_eq]
  by_cases c : ascii "crates/" <+: path.val <;> by_cases t : ascii "tools/" <+: path.val <;>
    by_cases s : ascii "/src/" <:+: path.val <;> simp [InCode, Below, Through, c, t, s]

/-- What `is_github_docs` accepts below `.github/`. -/
private def GithubDocs (path : List U8) : Prop :=
  ¬ Below ".github/actions/" path ∧ ¬ Below ".github/tests/" path ∧
    (path = ascii ".github/CODEOWNERS" ∨ Named ".md" path ∨
      Below ".github/ISSUE_TEMPLATE/" path ∧ (Named ".yaml" path ∨ Named ".yml" path))

private theorem github_docs_eq (path : Slice U8) [Decidable (GithubDocs path.val)] :
    docs_change.is_github_docs path = ok (decide (GithubDocs path.val)) := by
  unfold docs_change.is_github_docs docs_change.is_issue_template
  simp only [lift, bind_ok, starts_with_eq, ends_with_eq, equal_eq, github_actions_eq,
    github_tests_eq, codeowners_eq, markdown_suffix_eq, issue_templates_eq, yaml_suffix_eq,
    yml_suffix_eq]
  by_cases a : ascii ".github/actions/" <+: path.val
  · simp [GithubDocs, Below, a]
  by_cases t : ascii ".github/tests/" <+: path.val
  · simp [GithubDocs, Below, a, t]
  by_cases o : path.val = ascii ".github/CODEOWNERS"
  · rw [o] at a t
    simp [GithubDocs, Below, a, t, o]
  by_cases m : ascii ".md" <:+ path.val <;>
    by_cases i : ascii ".github/ISSUE_TEMPLATE/" <+: path.val <;>
    by_cases y : ascii ".yaml" <:+ path.val <;>
    simp [GithubDocs, Below, Named, a, t, o, m, i, y]

/-- The documentation paths, in the order in which `is_docs_path` asks. -/
private theorem docs_iff (path : List U8) :
    Docs path ↔ path = ascii "ledger/nodes.yaml" ∨ path ≠ ascii "ledger/nodes.yaml" ∧
      (InSite path ∧ ¬ Named ".qnt" path ∨ ¬ InSite path ∧
        (Below ".github/" path ∧ GithubDocs path ∨ ¬ Below ".github/" path ∧
          TextOrImage path ∧ path ∉ testPages ∧ ¬ InCode path)) := by
  have site_github : InSite path → ¬ Below ".github/" path := by
    rintro (h | h)
    · exact apart (by decide) h
    · exact apart (by decide) h
  have form_github : Below ".github/ISSUE_TEMPLATE/" path → Below ".github/" path :=
    List.IsPrefix.trans (by decide)
  have form_actions : Below ".github/ISSUE_TEMPLATE/" path → ¬ Below ".github/actions/" path :=
    apart (by decide)
  have form_tests : Below ".github/ISSUE_TEMPLATE/" path → ¬ Below ".github/tests/" path :=
    apart (by decide)
  constructor
  · intro h
    by_cases l : path = ascii "ledger/nodes.yaml"
    · exact .inl l
    refine .inr ⟨l, ?_⟩
    cases h with
    | ledger_data h => exact absurd h l
    | site s q => exact .inl ⟨s, q⟩
    | code_owners h =>
      subst h
      refine .inr ⟨?_, .inl ⟨?_, ?_, ?_, .inl rfl⟩⟩
      · rintro (h | h) <;> exact absurd h (by unfold Below; decide)
      all_goals unfold Below; decide
    | github_page g m a t =>
      exact .inr ⟨fun s => site_github s g, .inl ⟨g, a, t, .inr (.inl m)⟩⟩
    | issue_form f y =>
      exact .inr ⟨fun s => site_github s (form_github f),
        .inl ⟨form_github f, form_actions f, form_tests f, .inr (.inr ⟨f, y⟩)⟩⟩
    | page t r s g c => exact .inr ⟨s, .inr ⟨g, t, r, c⟩⟩
  · rintro (h | ⟨_, ⟨s, q⟩ | ⟨s, ⟨g, a, t, o | m | ⟨f, y⟩⟩ | ⟨g, t, r, c⟩⟩⟩)
    · exact .ledger_data h
    · exact .site s q
    · exact .code_owners o
    · exact .github_page g m a t
    · exact .issue_form f y
    · exact .page t r s g c

private theorem docs_path_eq (path : Slice U8) [Decidable (Docs path.val)] :
    docs_change.is_docs_path path = ok (decide (Docs path.val)) := by
  classical
  unfold docs_change.is_docs_path
  simp only [lift, bind_ok, starts_with_eq, ends_with_eq, equal_eq, ledger_data_eq, website_eq,
    semantic_verify_eq, quint_suffix_eq, github_eq, github_docs_eq, text_or_image_eq,
    read_by_tests_eq, code_directory_eq, docs_iff]
  by_cases l : path.val = ascii "ledger/nodes.yaml"
  · simp [l]
  by_cases w : ascii "website/" <+: path.val
  · simp [l, w, InSite, Below, Named]
  by_cases v : ascii "tools/doc-semantic-verify/" <+: path.val
  · simp [l, w, v, InSite, Below, Named]
  by_cases g : ascii ".github/" <+: path.val
  · simp [l, w, v, g, InSite, Below]
  by_cases t : TextOrImage path.val <;> by_cases r : path.val ∈ testPages <;>
    simp [l, w, v, g, t, r, InSite, Below]

/-! ### The answer for every path -/

private theorem docs_change_eq (path : Slice U8) (regular : Bool)
    [Decidable (Accepted path.val regular)] :
    docs_change.is_docs_change path regular = ok (decide (Accepted path.val regular)) := by
  classical
  unfold docs_change.is_docs_change
  cases regular <;> simp [Accepted, docs_path_eq]

/-- A change takes the documentation route exactly when it is a documentation change. -/
theorem accepted_iff (path : Slice U8) (regular : Bool) :
    docs_change.is_docs_change path regular = ok true ↔ Accepted path.val regular := by
  classical
  simp [docs_change_eq]

/-- Every other change keeps the regular route. With `accepted_iff`, the function always answers. -/
theorem rejected_iff (path : Slice U8) (regular : Bool) :
    docs_change.is_docs_change path regular = ok false ↔ ¬ Accepted path.val regular := by
  classical
  simp [docs_change_eq]

private theorem rejected {path : Slice U8} {regular : Bool} (h : ¬ Docs path.val) :
    docs_change.is_docs_change path regular = ok false :=
  (rejected_iff _ _).mpr fun d => h d.2

private theorem accepted {path : Slice U8} (h : Docs path.val) :
    docs_change.is_docs_change path true = ok true := (accepted_iff _ _).mpr ⟨rfl, h⟩

/-! ### Kinds of files -/

/-- A symbolic link or a submodule never passes, whatever its name, `ledger/nodes.yaml` included. -/
theorem irregular_is_rejected (path : Slice U8) :
    docs_change.is_docs_change path false = ok false :=
  (rejected_iff _ _).mpr fun d => Bool.false_ne_true d.1

/-! ### Families of paths -/

private theorem docs_elsewhere_iff {path : List U8} (l : path ≠ ascii "ledger/nodes.yaml")
    (s : ¬ InSite path) (g : ¬ Below ".github/" path) :
    Docs path ↔ TextOrImage path ∧ path ∉ testPages ∧ ¬ InCode path := by
  simp [docs_iff, l, s, g]

/-- Below a directory that shares nothing with those that have a rule of their own, the rule for
all other places holds. -/
private theorem docs_below_iff {directory path : List U8}
    (own : ∀ other ∈ [ascii "ledger/", ascii "website/", ascii "tools/doc-semantic-verify/",
      ascii ".github/"], ¬ directory <+: other ∧ ¬ other <+: directory)
    (h : directory <+: path) :
    Docs path ↔ TextOrImage path ∧ path ∉ testPages ∧ ¬ InCode path := by
  refine docs_elsewhere_iff ?_ ?_ (apart (own _ (by simp)) h)
  · intro e
    exact apart (own (ascii "ledger/") (by simp)) h (by rw [e]; decide)
  · rintro (q | q) <;> exact apart (own _ (by simp)) h q

/-- Below `ledger/`, only the data itself, a text or an image passes. A script or any other data
file, such as those of `ledger/tools/`, does not. -/
theorem ledger_file_iff (path : Slice U8) (h : Below "ledger/" path.val) :
    docs_change.is_docs_change path true = ok true ↔
      path.val = ascii "ledger/nodes.yaml" ∨ TextOrImage path.val := by
  rw [accepted_iff]
  have s : ¬ InSite path.val := by
    rintro (q | q) <;> exact apart (by decide) h q
  have g : ¬ Below ".github/" path.val := apart (by decide) h
  have r : path.val ∉ testPages := by
    intro m
    simp only [testPages, List.mem_cons, List.not_mem_nil, or_false] at m
    rcases m with m | m <;> rw [m] at h <;> exact absurd h (by unfold Below; decide)
  have c : ¬ InCode path.val := by
    rintro (q | ⟨q, _⟩) <;> exact apart (by decide) h q
  by_cases l : path.val = ascii "ledger/nodes.yaml"
  · simp [l, Accepted, Docs.ledger_data]
  · simp [Accepted, docs_elsewhere_iff l s g, l, r, c]

/-- Nothing below `crates/` passes, not even a text. -/
theorem crate_file_is_rejected (path : Slice U8) (regular : Bool) (h : Below "crates/" path.val) :
    docs_change.is_docs_change path regular = ok false :=
  rejected fun d => ((docs_below_iff (by decide) h).mp d).2.2 (.inl h)

/-- A file below `scripts/` that is neither a text nor an image does not pass. -/
theorem script_is_rejected (path : Slice U8) (regular : Bool) (h : Below "scripts/" path.val)
    (t : ¬ TextOrImage path.val) : docs_change.is_docs_change path regular = ok false :=
  rejected fun d => t ((docs_below_iff (by decide) h).mp d).1

/-- Below `.github/workflows/`, only a page passes. No workflow does. -/
theorem workflow_file_iff (path : Slice U8) (h : Below ".github/workflows/" path.val) :
    docs_change.is_docs_change path true = ok true ↔ Named ".md" path.val := by
  rw [accepted_iff]
  have g : Below ".github/" path.val := List.IsPrefix.trans (by decide) h
  constructor
  · rintro ⟨_, d⟩
    cases d with
    | ledger_data e => rw [e] at h; exact absurd h (by unfold Below; decide)
    | site s _ => rcases s with s | s <;> exact absurd s (apart (by decide) h)
    | code_owners e => rw [e] at h; exact absurd h (by unfold Below; decide)
    | github_page _ m => exact m
    | issue_form f => exact absurd f (apart (by decide) h)
    | page _ _ _ n => exact absurd g n
  · exact fun m => ⟨rfl, .github_page g m (apart (by decide) h) (apart (by decide) h)⟩

/-- Nothing below the two directories of `.github/` that a workflow executes passes. -/
theorem github_code_is_rejected (path : Slice U8) (regular : Bool)
    (h : Below ".github/actions/" path.val ∨ Below ".github/tests/" path.val) :
    docs_change.is_docs_change path regular = ok false := by
  refine rejected fun d => ?_
  have g : Below ".github/" path.val :=
    h.elim (List.IsPrefix.trans (by decide)) (List.IsPrefix.trans (by decide))
  cases d with
  | ledger_data e => rw [e] at g; exact absurd g (by unfold Below; decide)
  | site s _ => rcases s with s | s <;> exact apart (by decide) g s
  | code_owners e => rw [e] at h; exact absurd h (by unfold Below; decide)
  | github_page _ _ a t => exact h.elim a t
  | issue_form f => exact h.elim (apart (by decide) f) (apart (by decide) f)
  | page _ _ _ n => exact n g

/-- The two pages that a test reads do not pass. -/
theorem test_page_is_rejected (path : Slice U8) (regular : Bool) (h : path.val ∈ testPages) :
    docs_change.is_docs_change path regular = ok false := by
  have b : ascii "docs/" <+: path.val := by
    simp only [testPages, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with h | h <;> rw [h] <;> decide
  exact rejected fun d => ((docs_below_iff (by decide) b).mp d).2.1 h

/-- A tool's sources and tests do not pass, not even their texts. -/
theorem tool_source_is_rejected (path : Slice U8) (regular : Bool) (h : Below "tools/" path.val)
    (s : ¬ Below "tools/doc-semantic-verify/" path.val)
    (c : Through "/src/" path.val ∨ Through "/tests/" path.val) :
    docs_change.is_docs_change path regular = ok false := by
  refine rejected fun d => ?_
  cases d with
  | ledger_data e => rw [e] at h; exact absurd h (by unfold Below; decide)
  | site t _ => exact t.elim (apart (by decide) h) s
  | code_owners e => rw [e] at h; exact absurd h (by unfold Below; decide)
  | github_page g => exact apart (by decide) h g
  | issue_form f => exact apart (by decide) h f
  | page _ _ _ _ n => exact n (.inr ⟨h, c⟩)

/-- No Quint model passes, in whatever directory it is. -/
theorem model_is_rejected (path : Slice U8) (regular : Bool) (h : Named ".qnt" path.val) :
    docs_change.is_docs_change path regular = ok false := by
  refine rejected fun d => ?_
  cases d with
  | ledger_data e => rw [e] at h; exact absurd h (by unfold Named; decide)
  | site _ q => exact q h
  | code_owners e => rw [e] at h; exact absurd h (by unfold Named; decide)
  | github_page _ m => exact other_suffix (by decide) h m
  | issue_form _ y => exact y.elim (other_suffix (by decide) h) (other_suffix (by decide) h)
  | page t => exact t.elim (other_suffix (by decide) h) (other_suffix (by decide) h)

/-- Below `docs/`, the texts and images pass, except the two pages that a test reads. -/
theorem docs_file_iff (path : Slice U8) (h : Below "docs/" path.val) :
    docs_change.is_docs_change path true = ok true ↔
      TextOrImage path.val ∧ path.val ∉ testPages := by
  have c : ¬ InCode path.val := by
    rintro (q | ⟨q, _⟩) <;> exact apart (by decide) h q
  simp [accepted_iff, Accepted, docs_below_iff (by decide) h, c]

/-- In the root directory, the texts and images pass. `Cargo.toml` or `LICENSE-MIT` does not. -/
theorem root_file_iff (path : Slice U8) (h : ¬ Through "/" path.val) :
    docs_change.is_docs_change path true = ok true ↔ TextOrImage path.val := by
  rw [accepted_iff]
  have outside {directory : List U8} (d : ascii "/" <:+: directory) : ¬ directory <+: path.val :=
    fun p => h (d.trans p.isInfix)
  have l : path.val ≠ ascii "ledger/nodes.yaml" := fun e =>
    outside (directory := path.val) (by rw [e]; decide) List.prefix_rfl
  have s : ¬ InSite path.val := not_or.mpr ⟨outside (by decide), outside (by decide)⟩
  have g : ¬ Below ".github/" path.val := outside (by decide)
  have c : ¬ InCode path.val := by
    rintro (q | ⟨q, _⟩) <;> exact outside (by decide) q
  have r : path.val ∉ testPages := by
    intro m
    simp only [testPages, List.mem_cons, List.not_mem_nil, or_false] at m
    rcases m with m | m <;>
      exact outside (directory := path.val) (by rw [m]; decide) List.prefix_rfl
  simp [Accepted, docs_elsewhere_iff l s g, c, r]

/-- The documents of `.github/`: the pages, the owners of the code and the forms for issues. -/
theorem github_document_is_accepted (path : Slice U8)
    (h : path.val = ascii ".github/CODEOWNERS" ∨ Below ".github/ISSUE_TEMPLATE/" path.val ∧
      (Named ".md" path.val ∨ Named ".yaml" path.val ∨ Named ".yml" path.val)) :
    docs_change.is_docs_change path true = ok true := by
  refine accepted ?_
  rcases h with h | ⟨f, m | y⟩
  · exact .code_owners h
  · exact .github_page (List.IsPrefix.trans (by decide) f) m (apart (by decide) f)
      (apart (by decide) f)
  · exact .issue_form f y

/-- In the two trees with a workflow of their own, everything but a Quint model passes. -/
theorem site_file_iff (path : Slice U8) (h : InSite path.val) :
    docs_change.is_docs_change path true = ok true ↔ ¬ Named ".qnt" path.val := by
  constructor
  · intro a q
    simp [model_is_rejected path true q] at a
  · exact fun q => accepted (.site h q)

end DocsChange.Proofs
