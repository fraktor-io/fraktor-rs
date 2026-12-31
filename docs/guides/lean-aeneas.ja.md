# Lean 4 / Aeneas による形式検証ガイド

[English](lean-aeneas.md) | 日本語

`fraktor-rs` で Lean 4 と Charon / Aeneas を用いて証明を書くときの対象範囲、定理の作法、証明の書き方、計算時間の上限、実行手順をまとめる。
道具の版構成・試行結果・CI の置き方は [docs/design/lean-pilot.ja.md](../design/lean-pilot.ja.md) を参照する。

## 1. 位置づけと対象範囲

- Lean 4 の証明は、`crates/` の Rust が対象なら `tools/lean/product/`、`examples/` の Rust なら `tools/lean/examples/`、それ以外の道具なら `tools/lean/tooling/` に置く。対象の Rust ファイルや証明を変更する PR は `Lean Verify Gate` で検証する。新しい対象は `tools/lean/targets/<Name>.json` を 1 つ足して登録する。登録ファイルの名前がターゲットと `lean_lib` の名前になる。[Lean Verify のワークフロー](../../.github/workflows/lean-verify.yml)
  - 書く欄：`rust_paths`（変わったら再抽出と証明を流す Rust のパス）、`lean_paths`（証明のパス）、`axioms_file`（`tools/lean` からのパス、無ければ `null`）、`extract`（Charon・Aeneas の引数と生成物、手書きだけなら `null`）、`depends_on`（import するほかのターゲット）。`src_dir`（`lean_lib` の `srcDir`。証明を置くディレクトリを `tools/lean` からのパスで書く）、`group`（`product`・`tooling`・`examples` のどれか。`rust_paths` が空なら必須で、空でなければ書けない）、`"default_target": false`（引数なしの `lake build` から外す）は要るときだけ書く。`src_dir` と `group` は `xtask lean-layout` が検査する（#2224）。
  - Lake は `lakefile.lean` が変わるまで設定を使い回すので、`tools/lean/scripts/build.sh` はターゲットのファイルが変わったときだけ `lake -R` で流して設定を作り直す。`scripts/check_lean_targets.py` は、`lakefile.lean` にターゲットの `lean_lib` を書くことと、廃止した `tools/lean/targets.json` を置くことを落とす。
  - 出どころ：オーナー決定（2026-12-07）、#2426、`scripts/lean_verify_ci.py`、`tools/lean/lakefile.lean`
- バグ修正・機能追加・改善では、Quint と該当する MBT・負の対照に加え、純粋な判定・値オブジェクト・状態遷移規則の Lean 4 証明を同じ PR に入れる。対象となる証明を後続 issue に回す場合は実装完了としない。`sorry` や `admit` を残さない。
- ロックや手続きコードに埋まった判定は `crates/*-domain`（`fraktor-actor-domain`・`fraktor-actor-typed-domain`・`fraktor-stream-domain`・`fraktor-remote-domain`）などのドメイン層へ切り出す。`crates/*-domain` にドメインオブジェクトを追加・移設するときは、実装ファイルの正確なパスを `rust_paths` に明記し、同じ PR に対応する定理を添える。[ドメイン実装と証明の照合](../../scripts/check_domain_lean_coverage.py)
- Rust の抽出元（`rust_paths`・`extract.crate_dir`・`extract.cargo_args` のパッケージ）が `crates/*/kernel` にある新しいターゲットを登録しない。純粋な型や判定を `crates/<group>/domain` へ移し、そこで証明する。`scripts/check_lean_kernel_targets.py` が、ターゲットを `scripts/lean-kernel-targets-baseline.json` と照合する。この一覧には、理由を付けた例外と、#3844 でこれから移すターゲットを載せる。
- Aeneas は `&mut` を後ろ向きの関数（backward function）に翻訳する。可変状態（`&mut self`）や入れ子でないループを持つ safe Rust も証明の対象にできる。

### Lean 対象外にできる変更

対象外にできるのは次の 4 類に限る。PR 本文（英語）には `Lean exempt: <reason>` とともに、該当箇所の `file:line` と、代わりに検証する Quint・MBT・試験を書く。

1. 内部可変性・ロック・スレッド・並行処理・スケジューラ駆動。ロックの外で計算できる選択規則や状態遷移の判定は切り出して証明する。
2. I/O・FFI・外部環境の adaptor。ソケット、標準入出力、`no_std` の実行環境の違いが当たる。
3. CI ワークフロー、Python や Shell のスクリプト、文書、試験ハーネスだけの変更。判定器のロジックは、`tools/syn-check/judge` や `tools/ledger-domain` のように純粋な判定として切り出して証明する。
4. 新しい判定を含まない委譲と型の配線。

条件分岐、優先順位、照合規則、数値の境界、値オブジェクトの不変条件は証明の対象にする。Aeneas が扱えない借用が判定に混じっている場合は、借用を扱う処理と判定を分ける。

## 2. 定理の文の出どころ（マスターは Quint）

- **振る舞いのマスターは Quint である**。新規・今後の Lean の定理の文（`Spec.lean`）は、Quint Verify が通った `.qnt` の不変条件と action（事前・事後条件）を翻訳して作る。Pekko 原典から直接書かない（なお、本規約より前に作成された既存の `Bits`・`RoundUp` の定理は Quint ではなく Rust 関数の性質から書かれている。[docs/design/verification-chain.md](../design/verification-chain.md) を参照）。
- 対応する `.qnt` が無い場合は、先に `.qnt` に足して Quint Verify を通す。原典の `file:line` は `.qnt` 側に書く。
- `Proofs.lean` の冒頭に、翻訳元の `.qnt` のファイルパスと不変条件・action の名前を書く。
  - 出どころ：オーナー（2026-12-07「振る舞いのマスターはQuintになりますね。Quint Verify済みのqntファイルから命題を翻訳するイメージ」）
- 値オブジェクトの状態遷移は `&mut self` が目標だが、原典から写した結果が `&self` で新しい値を返す不変スタイルであってもよい。証明や切り出しのために形を変えようとして振る舞いを変えない。
  - 出どころ：オーナー（2026-12-07「これは仕方ないです。着地してから、随時Rustらしく最適化すればいい」）
- Quint Verify に登録した仕様の不変条件・action や Lean の定理・補題を追加したときは、英語のコミットメッセージに項目名と Lean との対応を記録する。対応を追う issue がある場合は `Lean #<issue>: <item>`、対象外の場合は `Lean exempt: <item> (<reason>)` と書く。`.qnt` や `.lean` の名前をそのまま使う。[Quint と Lean の対応表](../design/quint-lean-coverage.md)

## 3. 抽出

- ループは `-loops-to-rec` で抽出する（既定の不動点表現は証明支援が未熟なため）。証明は `unfold` と `step` を基本とする。
  - 出どころ：オーナー（2026-12-07、原典 [Aeneas tips-and-tricks.md](https://github.com/AeneasVerif/aeneas/blob/main/documentation/tips-and-tricks.md)）

## 4. 証明の書き方

原典：[AeneasVerif/aeneas `documentation/tips-and-tricks.md`](https://github.com/AeneasVerif/aeneas/blob/main/documentation/tips-and-tricks.md)（着手前に全文を読むこと）。以下は要点である。

1. 書く前に、非形式の証明の筋をコメントに書く。
2. `if`・`match` は fold 定理つきの補助関数に切り出して小さく分ける。
3. 大きな `exact <..., fun x => by ...>` を書かない。`refine <..., ?_, ?_>` または `apply` でゴールを分け、`·` で 1 つずつ証明する。
4. 関数が `match`・`if` で始まるときは、`step` の前に `split` を入れる（入れないと証明中の定理を自身に適用して termination error になる）。
5. `Nat` の引き算は 0 で止まるため、引き算は `Int` にするか、前提 `(h : a ≥ b)` を付けるか、`z + y = x` の形に書き換える。
6. `simp_all` は必要な仮説を消すことがあるため、`simp [h1, h2]` または `simp [*]` を使う。
7. `grind` よりも `agrind` を使う。`agrind` が落ちたら `simp [*]; agrind` を試す。
8. **`omega` は使わない**（機械整数・`U32.max`・リストの長さを扱えない）。`scalar_tac`・`agrind` を使う。
9. 生成されたモデルの名前を並べた大きな `simp only [...]` を書かない（再抽出で名前が変わると壊れる）。`simp [*]`・`agrind`・絞った書き換えを使い、未使用の `simp` 引数は消す。
10. `Aeneas.Std` の定義（`Slice`・`Array`・`UScalar`・`core.*` 等）を `unfold` しない。`unfold` したくなったら補題不足の合図なので、既存補題を grep で探し、無ければ補題を足す。
11. 後ろの条件が前の条件に依存する事後条件は `a ∧ b` ではなく `∃ (_ : a), b` で書く。
12. `step*?` で展開した証明を出し、局所の `agrind` 補題を足して `step*` を回し直すことで短くする。

- 出どころ：オーナー（2026-12-07「ここは気を付けてね」、Aeneas `tips-and-tricks.md`）

### 制御された展開（Opaque by Default）

リポジトリの Lean ターゲットが 100 件を超える規模になると、複雑な `Spec.lean` の抽象化関数や生成された Aeneas の項を `simp` や `agrind` に暗黙展開させる証明は、再抽出で壊れやすく heartbeat の消費も膨らみやすい。補助定義や仕様の抽象化は原則 **opaque by default（既定で不透明）** として扱う。

- **非自明な補助定義は `@[irreducible]` を付けるか `@[simp]` から外す**：`Spec.lean` や `Proofs.lean` で複数段の仕様述語、キー射影、中間の抽象化関数を定義するときは、`@[irreducible]` を付ける（または `@[simp]` を付けない）ことで、タクティクが本体を暗黙に展開しないようにする。
- **明示的な fold / unfold 補題を通して推論する**：不透明な定義には、呼び出し側が必要とする代数的性質や場合分けだけを表す小さな書き換え補題（例：`theorem foo_eq ...` や `*_fold` / `*_unfold`）を対にして用意する。定義本体の展開（`unfold foo` や `simp only [foo]`）はその境界補題の内部に閉じ込める。
- **`Aeneas.Std` と生成内部は不透明のまま保つ**：`Aeneas.Std` の定義（`Slice`・`Array`・`UScalar`・`core.*` 等）は `unfold` せず、再抽出で名前が変わり得る生成ヘルパを並べた長い `simp only [...]` を避ける。名前付きの仕様補題・`simp [*]`・`scalar_tac`・`agrind` で書き換える。

### 仕様弱体化の禁止（Anti-Spec-Weakening）

証明が通らないときに、**通す目的で仕様や公理監査を改変してはならない**。

- `Spec.lean` の事後条件を弱めない。
- `Spec.lean` の事前条件を強めない（翻訳元の `.qnt` 仕様や Rust の型不変条件に根拠のない仮定を足さない）。
- 独自の `axiom` 宣言、`sorry`、`admit` を追加しない。
- 公理監査をすり抜けるために、`Axioms.lean` の `#print axioms ...` から公開定理を省いたり、コメントアウト・削除したりしない。

現行の仕様のまま証明を閉じられない場合は、`Spec.lean` と `Axioms.lean` を変えずに残ったオープンゴール（定理名、ファイルと行番号、局所仮説、目標ゴール、詰まっている補題や抽出との食い違い）をそのまま報告する。解消は、不足している補題の証明、Rust 実装の修正、または仕様自体に誤りがある場合は上流の `.qnt` 仕様の更新と再検証を先に行ってから進める。

## 5. 時間の目安と上限

| 関数の大きさ | 検査時間の目安 | 超えたら |
|---|---|---|
| `bind` 3〜5 | 0.5〜2 秒 | — |
| `bind` 10〜15 | 2〜10 秒 | — |
| `bind` 20 以上 | 10〜60 秒 | 分割を検討する |
| 60 秒超 | — | 分割する（fold 定理・補助補題） |

- `set_option maxHeartbeats ... in` と `maxRecDepth` は最後の手段とし、既定にしない。`1,000,000` heartbeats 以上が必要なら上限を増やさず証明を組み直す。
- 遅くなる兆し：`step` を約 25 回以上連続させる、仕様の量化子が深い、`grind` を使っている、仮説の多い大きな `simp`、大きな関数内の `simp_all`。
  - 出どころ：オーナー（2026-12-07、Aeneas `tips-and-tricks.md`）

## 6. ローカル実行時の計算資源保護

- 手元でワークスペース全体の `lake build` を流さない（worktree ごとの Mathlib・Aeneas ビルドは重く OOM の原因になるため、全体の証明検査は `lean-verify.yml` で流す、#632）。代わりに、PR を開く前は抽出の再生成（Lean の対象の Rust を変えたときに Charon・Aeneas で `Funs.lean`・`Types.lean` を作り直す）と、下記の高速な単一ターゲット向けローカル lint / check を使う。
- Charon・Aeneas およびローカル単一ターゲット検査は `tools/lean/scripts/build.sh` から呼ぶ（`charon`・`aeneas`・`lint`・`check`・`seed-layer1`、対象の `extract.sh` は `run`）。スクリプトには `lake` もあり、`tools/lean/` に移動してから Lake を呼ぶ。
- **高速なローカル単一ターゲット lint / check（#2129）**：
  - `tools/lean/scripts/build.sh lint <Target...>`（Layer 1 なしで約 0.1 秒）：Lean 4.36 の静的 lint（`import` より前の `/-- ... -/`・`/-! ... -/`、`WP.` なしの未修飾 `spec_ok`、非推奨の `if_pos`/`if_neg`/`dif_pos`/`dif_neg`、`sorry`/`admit`/`sorryAx`/独自 `axiom`）に加え、`check_lean_targets.py`・`check_lean_axioms_isolation.py`・`check_lean_omega.py` を流す。共有 Layer 1 ストアが初期化済みであれば単一ターゲットの `lean` 検査も続けて実行し、未初期化の場合はシード手順のヒントを表示して静的検査のみで正常終了する。
  - `tools/lean/scripts/build.sh check <Target...>`（Layer 1 ありで約 5〜10 秒）：CI と同じ `lean-layer1` のキーと内容ダイジェスト規約で読み取り専用の共有 Layer 1 ストア（既定 `$HOME/.cache/lean/layer1`、`FRAKTOR_LEAN_LAYER1_STORE` で上書き可）を検証し、要求されたターゲットのローカルモジュール DAG（`Types -> Funs -> Proofs/<Target> -> Axioms`）だけを一時スクラッチディレクトリへ `LEAN_PATH` 経由でコンパイルする。非生成ファイルには `-DwarningAsError=true` を適用して Lean 4.36 のエラーと警告を報告し（`--allow-warnings` で警告のみ表示可）、`#print axioms` も検証する。共有ストアの中身や worktree 側の `.lake/` は一切変更せず、Layer 1 が未初期化・改ざんされている場合はシードコマンドを案内して非 0 で終了する。検査に通った共有ストアがまだ書き込める場合は、その書き込み権限だけを外す（#2295）。
  - `tools/lean/scripts/build.sh seed-layer1`：`$HOME/.cache/lean/lean.lock` を取得して `$HOME/.cache/lean/layer1/<key>` を 1 回だけ構築・封印するシーダー。すべての git worktree から検証済み読み取り専用 Layer 1 を重複なしで共有できる（`--dry-run` でキーと手順を確認可能）。封印のときに各パッケージの git index を最新にし、ツリー全体の書き込み権限を外す。そのため、リンクしたチェックアウトで Lake を動かしてもストアは変わらない（#2295）。Aeneas のディレクトリがリンクのときは、リンク先のディレクトリを複製する。ステージングツリーの `aeneas`・`packages`・`toolchain` のどれかがリンクなら、封印は失敗する（#2402）。ストアを消すときや、複製したものの中でビルドするときは、先に `chmod -R u+w` を実行する。
- `tools/lean/tooling/syn-check/` と `tools/lean/tooling/ledger-domain/` の `extract.sh` は、スクリプト自身が `build.sh` を経由する。再生成にはそのまま直接実行する。`tools/lean/tooling/ledger-domain/check.sh` は `lake build` と公理の監査を流す。これは CI で `lean-verify.yml` が `LedgerDomain` の対象として流すので、手元では流さない。`mutants.py` と `ledger-domain/negative_control.sh` は必要なときだけ流す負の対照で、これも `build.sh` を経由する。
- `build.sh` は何かを流す前に `xtask lean-lock` を通じて機械全体で1つのロック（`$HOME/.cache/lean/lean.lock`）を取る。Lean は機械全体で同時1本になり、2本目は1本目が終わるまで待つ。ロックの中で始めたスクリプトがもう一度 `build.sh` を呼んでも、自分を待つことはない。GitHub Actions はロックを取らない。[build.sh の試験](../../tools/xtask/tests/lean_lock.rs) と [lean-lint の試験](../../tools/xtask/tests/lean_lint.rs) がこれを確かめる。Charon・Aeneas やローカル Lean 検査を呼ぶときは必ず `build.sh` を通す。[実行時の強制手段](../../AGENTS.ja.md#ルールと強制手段の対応表)

## 7. ドメインクレート向け Trait Laws チェックリストとテンプレート

`crates/*-domain` に手書きの `PartialEq`・`Eq`・`PartialOrd`・`Ord` 実装を追加・変更するときは、同じ PR 内で代数的 Trait Laws を Lean 4 で証明する（コンパイラが生成する `#[derive(...)]` の出力は対象外）。`crates/*-domain` 以外の非ドメインのキー型については、本番クレートにテスト専用 API や外部依存を足さず、`*_test.rs` または `tests/` に決定的な法則テストと負の対照（negative control）を追加する。

### チェックリスト

- **純粋な比較仕様への精製（refinement）**: 抽出された `Ord::cmp`・`PartialOrd::partial_cmp`・`PartialEq::eq` を純粋な Lean 仕様の比較関数（`Spec.compareAddressKey` など）に対応づけ、`cmp == .eq` から等価性を導くためにキー射影の単射性を証明する。
- **`PartialEq` / `Eq` の法則**（手書き実装、または手書き `Ord` と組になる場合）:
  - 反射律: `eq a a = ok true`
  - 対称律: `eq a b = eq b a`
  - 推移律: `eq a b = ok true → eq b c = ok true → eq a c = ok true`
- **`PartialOrd` / `Ord` の法則**:
  - 反射律: `cmp a a ⦃ o => o = .eq ⦄` と `partial_cmp a a ⦃ opt => opt = some .eq ⦄`
  - 反対称律（反転対称性と `≤` の反対称性）: `cmp a b = ok o → cmp b a ⦃ o' => o' = o.swap ⦄` および `cmp a b = ok o₁ → cmp b a = ok o₂ → o₁ ≠ .gt → o₂ ≠ .gt → a = b`
  - 推移律: 狭義（`cmp a b = ok .lt → cmp b c = ok .lt → cmp a c ⦃ o => o = .lt ⦄`）と広義（`o₁ ≠ .gt → o₂ ≠ .gt → o₃ ≠ .gt`）
  - 全順序性（完全性）: `cmp a b ⦃ o => o ≠ .gt ⦄ ∨ cmp b a ⦃ o => o ≠ .gt ⦄`
  - 整合性（coherence）: `cmp a b = ok o → partial_cmp a b = ok (some o)`、`cmp a b = ok o → (o = .eq ↔ eq a b = ok true)`、`partial_cmp a b = ok opt → (opt = some .eq ↔ eq a b = ok true)`
- **衛生規約と公理監査の登録**:
  - 追加した公開定理はすべて `tools/lean/<src_dir>/<Target>/Axioms.lean` に `#print axioms <Namespace>.<theorem>` として登録する。
  - `sorry`・`admit` を残さず、`omega` タクティクを使わず（`scripts/check_lean_omega.py`）、`Spec.lean` から `Proofs.lean` や `TraitLaws.lean` を import しない。

### 再利用可能な Lean 4 テンプレート

参照実装: [tools/lean/product/Address/TraitLaws.lean](../../tools/lean/product/Address/TraitLaws.lean) と [tools/lean/product/Address/Axioms.lean](../../tools/lean/product/Address/Axioms.lean)。

```lean
import <ExtractedTarget>.Funs
import <Target>.Spec
import <Target>.Proofs

namespace <Target>.TraitLaws

open Aeneas Aeneas.Std Result

abbrev RustType := <extracted.Type>

/-- 表現可能性の前提条件（文字列長 ≤ `Usize.max` など。不要なら `True`）。 -/
def Valid (a : RustType) : Prop := True

theorem cmp_refines (a b : RustType) (ha : Valid a) (hb : Valid b) :
    <extracted.Ord.cmp> a b ⦃ o => o = Spec.compareKey (key a) (key b) ⦄ := by
  ...

theorem cmp_refl (a : RustType) (ha : Valid a) :
    <extracted.Ord.cmp> a a ⦃ o => o = .eq ⦄ := by ...

theorem cmp_swap (a b : RustType) (ha : Valid a) (hb : Valid b) (o : Ordering)
    (hab : <extracted.Ord.cmp> a b = ok o) :
    <extracted.Ord.cmp> b a ⦃ o' => o' = o.swap ⦄ := by ...

theorem cmp_antisymm (a b : RustType) (ha : Valid a) (hb : Valid b) (o₁ o₂ : Ordering)
    (h₁ : <extracted.Ord.cmp> a b = ok o₁) (h₂ : <extracted.Ord.cmp> b a = ok o₂)
    (hle₁ : o₁ ≠ .gt) (hle₂ : o₂ ≠ .gt) : a = b := by ...

theorem cmp_lt_trans (a b c : RustType) (ha : Valid a) (hb : Valid b) (hc : Valid c)
    (hab : <extracted.Ord.cmp> a b = ok .lt) (hbc : <extracted.Ord.cmp> b c = ok .lt) :
    <extracted.Ord.cmp> a c ⦃ o => o = .lt ⦄ := by ...

theorem cmp_le_trans (a b c : RustType) (ha : Valid a) (hb : Valid b) (hc : Valid c)
    (o₁ o₂ : Ordering)
    (hab : <extracted.Ord.cmp> a b = ok o₁) (hbc : <extracted.Ord.cmp> b c = ok o₂)
    (hle₁ : o₁ ≠ .gt) (hle₂ : o₂ ≠ .gt) :
    <extracted.Ord.cmp> a c ⦃ o₃ => o₃ ≠ .gt ⦄ := by ...

theorem cmp_total (a b : RustType) (ha : Valid a) (hb : Valid b) :
    <extracted.Ord.cmp> a b ⦃ o => o ≠ .gt ⦄ ∨ <extracted.Ord.cmp> b a ⦃ o => o ≠ .gt ⦄ := by ...

theorem partial_cmp_coherent_with_cmp (a b : RustType) (o : Ordering)
    (h : <extracted.Ord.cmp> a b = ok o) :
    <extracted.PartialOrd.partial_cmp> a b = ok (some o) := by ...

theorem cmp_eq_iff_eq (a b : RustType) (ha : Valid a) (hb : Valid b) (o : Ordering)
    (h : <extracted.Ord.cmp> a b = ok o) :
    o = .eq ↔ <extracted.PartialEq.eq> a b = ok true := by ...

theorem partial_cmp_eq_iff_eq (a b : RustType) (ha : Valid a) (hb : Valid b)
    (opt : Option Ordering)
    (h : <extracted.PartialOrd.partial_cmp> a b = ok opt) :
    opt = some .eq ↔ <extracted.PartialEq.eq> a b = ok true := by ...

end <Target>.TraitLaws
```

## 8. Rust から Aeneas Lean への型・表現クイックリファレンス

このリポジトリで固定している Charon / Aeneas ツールチェーンが、主な Rust 構文を Lean 4（`tools/lean/*/*/Types.lean`・`Funs.lean`）へどのように翻訳するかをまとめる。

| Rust 構文 | Aeneas Lean 4 での表現 | 補足・証明時の注意点 |
|---|---|---|
| `u8`, `u16`, `u32`, `u64`, `u128` | `Std.U8`, `Std.U16`, `Std.U32`, `Std.U64`, `Std.U128` | リテラルは `#` 接尾辞（`0#u8`・`1#u64` 等）。下位の値は `.val : Nat`。`scalar_tac`・`agrind` を使い、`omega` は使わない。 |
| `i8`, `i16`, `i32`, `i64`, `i128` | `Std.I8`, `Std.I16`, `Std.I32`, `Std.I64`, `Std.I128` | リテラルは `#` 接尾辞（`0#i32` 等）。下位の値は `.val : Int`。 |
| `usize`, `isize` | `Std.Usize`, `Std.Isize` | リテラルは `#usize` / `#isize`（`0#usize`・`3#usize`）。上限・下限は `Usize.max`・`Isize.min`..`Isize.max`、`.val` は `Nat` / `Int`。 |
| `&mut T`（戻り値 `()`） | `T → Result T` | 更新後の値をそのまま返す（例：`DispatcherLifecycle.on_register`）。 |
| `&mut T`（戻り値 `R`） | `T → Result (R × T)` | 戻り値と更新後の借用の組を返す（例：`DispatcherLifecycle.on_idle`）。 |
| `&mut T` から `&mut U` を返す | `T → Result (U × (U → T))` | 借用先の `U` と、借用終了時に更新値を書き戻す backward function `U → T` の組を返す。 |
| `Option<T>` | `Option T` | Lean 組み込みの `Option`（`some x` / `none`）が使われる。 |
| `core::result::Result<T, E>` | `core.result.Result T E` | 構成子は `core.result.Result.Ok` / `core.result.Result.Err`。Aeneas の計算モナド `Aeneas.Std.Result`（`ok` / `fail` / `div`）とは別物であり、失敗し得る Rust 関数の戻り値型は `Result (core.result.Result T E)` になる。 |
| `&[T]` / `Vec<T>` | `Slice T` / `alloc.vec.Vec T` | 要素列は `.val`（Lean の `List`）、長さは `.val.length` / `.length` で扱う。`Slice` や `Vec` を `unfold` しない。 |
| `[T; N]` | `Array T N#usize` | 固定長配列（例：`Array Std.U8 4#usize`・`Array Bool 7#usize`）。要素列は `.val`。 |
| `struct`（名前付きフィールド） | `structure S where ...` | 関数型レコード更新は `{ self with field := v }` として出力される。 |
| `struct`（タプル / newtype） | `@[reducible] def N := T`（1 要素）または `def P := A × B`（複数要素） | 単一要素 newtype は透過的な型別名として展開される（例：`CheckRunner/Types.lean`）。 |
| `enum` | `inductive E where \| Variant : ... → E` | 単位バリアントや判別子を持つ enum には `@[discriminant isize]` が付く（例：`CheckRunner/Types.lean`）。 |
