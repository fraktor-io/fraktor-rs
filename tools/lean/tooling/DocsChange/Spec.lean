-- SPDX-License-Identifier: Apache-2.0
import DocsChange.Types

/-! Which changed paths are documentation, over every path. The rules are those of
`docs/design/ci-md-only-skip-design.md:85-107` (section 3) and `scripts/select_pr_ci_jobs.py`
(`_is_docs_only_path`). Each rule is a constructor of its own, so no rule depends on the order in
which a program asks. -/

namespace DocsChange.Spec
open Aeneas.Std

/-- The bytes of a text in ASCII. -/
def ascii (text : String) : List U8 := text.toList.map fun c => ⟨BitVec.ofNat _ c.toNat⟩

/-- `path` is below `directory`, which ends in a slash. -/
def Below (directory : String) (path : List U8) : Prop := ascii directory <+: path

/-- The file name of `path` ends in `suffix`. -/
def Named (suffix : String) (path : List U8) : Prop := ascii suffix <:+ path

/-- `path` goes through `directory`, which has a slash on both sides. -/
def Through (directory : String) (path : List U8) : Prop := ascii directory <:+: path

/-- Text, or an image that a text shows. -/
def TextOrImage (path : List U8) : Prop := Named ".md" path ∨ Named ".png" path

/-- The two trees whose own workflow checks them. -/
def InSite (path : List U8) : Prop :=
  Below "website/" path ∨ Below "tools/doc-semantic-verify/" path

/-- The pages that a test reads. -/
def testPages : List (List U8) :=
  [ascii "docs/design/spec-kind.md", ascii "docs/design/spec-kind.ja.md"]

/-- Where a build or a test may read any file, its text files included. The page writes
`tools/*/src/`; `tools/src/` counts as well, which keeps a change on the regular route. -/
def InCode (path : List U8) : Prop :=
  Below "crates/" path ∨ Below "tools/" path ∧ (Through "/src/" path ∨ Through "/tests/" path)

/-- The documentation paths. -/
inductive Docs (path : List U8) : Prop where
  /-- The data of the ledger, by its full name alone. -/
  | ledger_data : path = ascii "ledger/nodes.yaml" → Docs path
  /-- Everything but a Quint model in the two trees that have a workflow of their own. -/
  | site : InSite path → ¬ Named ".qnt" path → Docs path
  /-- The owners of the code. -/
  | code_owners : path = ascii ".github/CODEOWNERS" → Docs path
  /-- A page below `.github/`, outside the directories that a workflow executes. -/
  | github_page : Below ".github/" path → Named ".md" path → ¬ Below ".github/actions/" path →
      ¬ Below ".github/tests/" path → Docs path
  /-- A form for a new issue. -/
  | issue_form : Below ".github/ISSUE_TEMPLATE/" path → Named ".yaml" path ∨ Named ".yml" path →
      Docs path
  /-- Text and images anywhere else, unless a build or a test reads them. -/
  | page : TextOrImage path → path ∉ testPages → ¬ InSite path → ¬ Below ".github/" path →
      ¬ InCode path → Docs path

/-- A documentation change: a documentation path that the caller reports as a regular file, which
a symbolic link and a submodule are not. -/
def Accepted (path : List U8) (regular : Bool) : Prop := regular = true ∧ Docs path

end DocsChange.Spec
