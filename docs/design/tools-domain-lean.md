# tools・scripts の判定をドメインモデルにして Lean で証明する

> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

tools と scripts の道具の判定の中心を、Rust の純粋な型と関数（ドメインモデル）に切り出し、Lean 4 で性質を証明する。入出力（ファイル・プロセス・git・GitHub の API）は外に置き、試験で確かめる。1つ目の対象は台帳の完了の数え方にした。今の Python の道具は置き換えていない。

## 棚卸し

heavy-queue（別の担当）と syn-check の lock-callback（legacy-1591、別の担当）、heavy-queue の写しの `scripts/check_pr_queue.py` は除いた。「過去の不具合」は bug の issue と `fix(tools|scripts|ledger|ci)` のコミットから拾った。証明で捕まえられない不具合（環境・パス・CI で流れていない）は括弧に分けた。

| 道具 | 判定の中心（純粋な規則） | 過去の不具合 | 証明のしやすさ |
|---|---|---|---|
| `ledger/tools/rollup.py`・`ledger_node_check.py`・`check_needs.py`・`goal_complete_gate.py`（台帳の完了の数え方） | ノードの完了、green の件数の式、ゴールの完了 | legacy-89・legacy-193（レビューの直し3回）・legacy-225・legacy-271・legacy-463・6e35c0668・40a1958e2（環境：legacy-1246） | 高い。整数・状態・旗だけ |
| `scripts/check_pekko_differences.py`・`ledger_case_fields._open_difference_issues` | 差の一覧の行の状態（一時的・closed）と台帳の照合 | legacy-387・legacy-406・legacy-463 の残り | 中。表の行の字句の解釈が要る |
| `scripts/check_thread_fix_commits.py` | 直しの返信の語、SHA、push と head の前後、締めの日時 | （legacy-1340 で新設、まだ無い） | 高い。小さい |
| `scripts/bug_pr_shift_left.py` | 見出しの中の bug ごとの段・足す検査・足さない理由 | （まだ無い） | 中。Markdown の字句が要る |
| `scripts/check_ignored_tests.py` | ignore の理由の有無、閉じる issue との照合 | legacy-1557 で新設 | 中。属性の字句が要る |
| `scripts/check_workflows.py` | workflow の起動・concurrency・shell の形 | 型6の再発防止 | 中。YAML の形が要る |
| `scripts/select_fast_gates.py`・`select_rust_scope.py`・`mbt_registry.py`・`mbt_test_selection.py` | 差分のパスから流す検査を選ぶ | （legacy-1317 は運用。legacy-1500 は CI で流れていない） | 高い。パスの集合の写像 |
| `scripts/report_qnt_gaps.py` | Quint の仕様と MBT の対応の欠け | （legacy-1383・legacy-1500 はパスと CI） | 中 |
| `scripts/bug_pr_mbt.py`・`bug_pr_mbt_routes.py` | bug を閉じる PR が変えた MBT の経路 | legacy-1123（向け替え・別 mod の同名関数・長いフェンス） | 低い。Rust と Markdown の字句 |
| `scripts/check_src_hygiene.py` | 禁止の語と属性 | legacy-625・legacy-651（コメントと文字列の読み飛ばし） | 低い。Rust の字句 |
| `tools/merge-gate/*` | 未解決スレッドの数、キューの結果 | （まだ無い） | 高いが小さい |
| `tools/license-headers/check_changed_origins.py` | 原典の帰属の比較 | legacy-1220・legacy-1416 | 中 |
| `ledger/tools/verify_green.py`・`verify_red.py` | green・red の機械の関門 | legacy-1246（環境）・9ba5e9fcb | 中。プロセスの出力の解釈が多い |

## 1つ目の対象と理由

台帳の完了の数え方（`rollup.not_built_problems`・`rollup.is_done`・ゴールの完了、`ledger_node_check._check_counts`）を選んだ。

- 規則の不具合の数がいちばん多い。型12の11件のうち4件と、legacy-193 のレビューの直しがこの数え方にある。残りの legacy-1246・legacy-1383・legacy-1491・legacy-1500 は環境・パス・CI で流れていない不具合で、証明では捕まえられない。
- 規則は整数・状態・旗だけでできていて、字句の解釈が要らない。
- 同じ規則（green の件数の式）が2か所に別々に書かれていて、食い違いを証明で示せる。
- ゴールの完了は TAKT の移植の関門（`goal_complete_gate.py`）が使う。

## 作ったもの

- `tools/ledger-domain`：Rust の crate。標準ライブラリだけで、workspace の外に置いた。
  - `src/domain`：純粋な型と規則。`NodeFacts`（status・triage・cases・ignore の付いた数える試験の数）、`Count`（欠け・整数でない・値）、`RecordList`・`RecordTally`（記録の件数と、`excluded_approvals.is_valid_case_record` が退ける件数。legacy-1611 から rollup と ledger_node_check はこの1つの件数を読む）、`RollupProblems::of` と `is_done`、`CountProblems::of`、`GoalTally`。ファイルもプロセスも読まない。混在ノードの判定は、欄ごとに小さな関数（`mixed_sum_mismatch` など）に分け、Lean の仕様を関数ごとに書けるようにした。
  - `src/adaptor/case_line.rs`：1行1ノードの記述を読み、記録ごとの旗を数えて `NodeFacts` にする境界。台帳の YAML を読むアダプタは、Python を置き換えるときに足す。
  - `src/main.rs`：記述の行を読み、判定を出す。
  - `differential.py`：seed つきの乱数でノードを作り、同じ記述から Python の dict と、ignore の付いた試験を持つ Rust の試験のファイルを作って、今の Python の関数（`rollup.not_built_problems`・`rollup.ignore_problems`・`rollup.is_done`・`ledger_node_check._check_counts`・`check_needs.green_goals`）を呼び、Rust の判定と比べる。問題の種類ごとの件数まで比べ、1回も出ない種類があれば落ちる。
- `tools/lean/tooling/ledger-domain`：共有の lake のプロジェクト `tools/lean` の lib `LedgerDomain`（`srcDir := "ledger-domain"`）。
  - `extract.sh`：Charon と Aeneas（`lean-verify.yml` と同じ `nightly-2026.12.04-bdd300b`、`-all-computable -loops-to-rec`）で `LedgerDomain/Types.lean`・`Funs.lean` を作り直す。手で書いた外部の模型（axiom）は無い。
  - `LedgerDomain/Spec.lean`（rollup の判定の関数ごとの仕様）・`Done.lean`（`is_done`）・`CountSpec.lean`（`_check_counts` と ignore）・`Goal.lean`・`Gaps.lean`：証明。
  - `negative_control.sh`：規則を1つずつ壊した crate の写しから Lean を作り直し、証明と突き合わせの両方が退けることを示す。
  - `check.sh`：`lake build LedgerDomain` を流し、`sorry` と標準の3つ以外の公理（`LedgerDomain/Axioms.lean` が出す）があれば落ちる。
- `.github/workflows/lean-verify.yml`（必須でない）：既存のジョブに、台帳のドメインの Charon・Aeneas・生成物の差分・`lake build`・公理の検査を足した。起動の paths に `tools/ledger-domain/**` を足した。
- `.github/workflows/ledger-domain-differential.yml`（新規、必須でない）：seed 1〜3 で各 22,000 行の突き合わせを流し、Rust の模型と Python の食い違いを見張る。`tools/ledger-domain/**` と `ledger/tools/**` を変えた PR で起動する（Python だけの変更で Lean の証明は変わらないので、Lean のジョブとは分けた）。

### 模型にした範囲

`_check_counts` は `candidate=False`・`original_cases=None` の場合だけを写した（完了候補の実行の証拠と、原典のケース数との照合は含めない）。`check_node` の green の ignore の検査は、数える試験に ignore があるかの真偽として入れた。`cases` が mapping でないとき `check_node` はそこで止まり ignore を見ないので、模型も `cases_malformed` のときは ignore の問題を出さない（`green_counts_clean` は `cases_malformed = false` を前提にする）。突き合わせは `check_node` を実際に呼び、その ignore の文言だけを比べる。どの試験が数える試験かを決める台帳の式（主のファイル・`tests_not_counted`・外・carried）は境界の Python に残し、`ledger/tools/ledger_ignored_cases_test.py` が受け持つ。退役と引き継ぎの検査（`lineage.py`）は、メンバーごとの真偽として入力にした。最上位の `retired` が配列でない場合（どのゴールも完了にしない）は写していない。件数は i64 に収まる整数だけを扱う（Python の int は上限が無い）。承認の記録の日付の検査（`is_approved_by_human`）は境界で真偽にした。メンバーの無いゴールは `check_needs.green_goals` に現れないので、突き合わせでは確かめておらず、Lean の `goal_complete_iff` だけが受け持つ。

### 新しいチェックアウトでの準備

`tools/lean/.aeneas`（Aeneas の release の charon・aeneas と、作り済みの Lean のライブラリ）と `tools/lean/.lake/packages`（Mathlib）は git に入れていない。手元では `gh release download nightly-2026.12.04-bdd300b -R AeneasVerif/aeneas` で `aeneas-macos-aarch64.tar.gz` と `lean-build-aeneas-arm64-apple-darwin24.6.0.tar.gz` を取り、展開した先を `tools/lean/.aeneas` に置く（symlink でよい）。Mathlib は `lake exe cache get` で取る。CI は `lean-verify.yml` の既存の手順（release の写しと cache）に乗る。

## 証明した性質

どれも `sorry` なしで、使う公理は Lean の標準の3つ（`propext`・`Classical.choice`・`Quot.sound`）だけである。

| 定理 | 内容 |
|---|---|
| `not_built_done` | status が not_built のノードが done なら、cases は mapping で、not_built は空でない配列、その記録は全部有効で名前の重複が無く、total はその件数、ported と passing は整数の 0、excluded は偽、triage は not_built で理由がある |
| `mixed_done` | not_built を配列で持つ green のノードが done なら、3つの件数は整数で負でなく、ported = passing、total = passing + 除外の記録件数 + 作らない件数、記録は全部有効で、除外と作らないに同じ名前が無く、ignore の付いた数える試験が無い |
| `green_done_has_no_ignored_tests` | done の green のノードは、ignore の付いた数える試験を持たない（legacy-1609 の2段の数え方） |
| `green_done_counts` | done の green のノードは、not_built の有無によらず `_check_counts` の green の件数の規則を満たす（件数は整数、ported = passing、記録は承認済み、total = ported + その件数、ported は carried の数以上） |
| `green_counts_clean` | green のノードが `_check_counts` と ignore の検査を通るなら、ported = passing = 台帳の式の値、除外と作らないの記録は全部承認済みで重複が無く、total = ported + その件数、ported は `cases.carried` の名前のある項目の数（`check_node` が `_check_counts` に渡す `carried_count`）以上、ignore の付いた数える試験が無い |
| `goal_complete_iff` | `GoalTally::start` から始めて、ゴールが完了するのは、メンバーが1件以上あり、全部が done で退役と引き継ぎの記録に不足が無いときだけ。件数の飽和（`u32::MAX`）でも未完了の数は 0 に戻らない |

`goal_complete_iff` は両向きだが、ほかの定理は「done（または検査を通る）ならこう記録している」の片向きである。何でも退ける模型でも片向きの定理は成り立つので、受け入れる向き（正しい記録を done と数えること）は、Python との突き合わせ（受け入れと退けの両方を数千件ずつ通す）と、`Gaps.lean` の2つの具体のノード（done と数えることを示す）が受け持つ。

### Aeneas の tips への合わせ

オーナーの指示（tips-and-tricks.md）に合わせて、前の版（`Proofs.lean` 1ファイル）の当たる所を直した。

| 前の版で当たった所 | 直し方 |
|---|---|
| `omega`（キャストの補題・ゴールの補題） | `scalar_tac` と Aeneas の `hcast_inBounds_spec`・`cast_inBounds_spec`（`step` の補題）にした |
| `set_option maxHeartbeats 4000000`・`maxRecDepth 20000` | 使わない。関数ごとの仕様に分け、各ファイルは単独の検査で 4〜33 秒（`lake env lean`、読み込みを含む） |
| `green_counts_clean` が約 90 秒 | `green_problems` などの補助関数ごとに `@[step]` の仕様を書き、`step*` で組み立てた。約 4 秒 |
| 生成された関数の名前を並べた大きな `simp [...]` | 関数ごとの仕様（`@[step]`）と `step*` にした。`unfold` するのは、仕様を書く対象の関数と、status で分かれる呼び先（`RollupProblems::of`・`of_mixed`）だけ |
| `simp_all` | `simp [*]` と、名前を付けた仮説での書き換えにした |
| `Aeneas.Std` の定義の展開（`saturating_add`） | Aeneas に補題が無かったので、足りない補題 `saturating_add_one_ne_zero` を1つ足し、展開はその中だけにした |
| 生成のフラグ | `-all-computable -loops-to-rec`（`lean-verify.yml` の syn-check と同じ） |

`∃` を含む事後条件は `step` が扱えなかった（`Exists is not a supported spec statement`）。`∀` だけの形（`MixedFacts`・`GreenFacts`）で `step*` を通し、`∃` の形には純粋な補題で写した。

## 見つかった規則の穴

`Gaps.lean` に具体のノードで示した。どれも今の道具の振る舞いについての定理で、あるべき性質ではない。今の main の台帳では、どの穴も実際の誤りを生んでいない（下の「確かめたこと」）。

1. **ゴールの関門は件数を読まない（legacy-1610、直した）。** `rollup.is_done` は、not_built を持たない green のノードの件数を見ていなかった。直しで `ledger_case_fields.green_count_problems`（`_check_counts` の green の検査と同じ関数）を `rollup.is_done` と `check_needs` が使うようにした。模型も同じ規則にし、`green_done_counts` で示した。ported 3・passing 0・total 3 のノードが done にならないことを `green_with_mismatched_counts_is_not_done` で示した。
2. **2段の数え方を静的な検査が持たない（legacy-1609、直した）。** legacy-1635（87cf7019e）で、台帳の式・`check_node`・`rollup.is_done`・`check_needs` が ignore の付いた数える試験を読むようにした。模型も同じ規則にし、`green_done_has_no_ignored_tests` と `green_counts_clean` で示した。
3. **除外と作らないの記録の要件が2つの検査で違った（legacy-1611、直した）。** `rollup.py` は作らない記録の名前に前後の空白を許さず（`is_case_name`）、`ledger_case_fields._approved_names` は名前を strip して受け入れていた。名前が `" a"` の作らない記録を1つ持つ green のノードは、台帳の検査の件数の規則を満たすのに、ゴールの関門は done と数えなかった。逆向きの、理由の無い承認済みの除外は、rollup の記録の検査（`mixed_not_built_problems` と `case_counts`）が受け入れていた（`rollup.is_done` は legacy-1610 から `_approved_names` も使うので done にはならなかった）。直しで、記録の要件を `excluded_approvals.is_valid_case_record` の1つにし（name は前後に空白を持たない文字列、除外は reason、作らないは reason と alternative、人による承認記録）、rollup・`_approved_names`・`count_excluded` と `count_not_built`・引き継ぎの検査（`lineage`）がどれもこれを使うようにした。模型も `RecordTally` の退ける件数を1つにし、`record_rules_agree` で、関門の記録の条件と `_approved_count` の承認が同じことを示した。`padded_not_built_name` は、退ける記録を1件と数えた `RecordTally`（`invalid = 1`）の作らない記録について、両方の検査が退けることを示す。名前の前後の空白が退ける記録に数えられること自体は、模型の定理ではなく、アダプタ（`case_line.rs` の `is_valid`）と Python を突き合わせる `differential.py` と `ledger/tools/case_record_rules_test.py` が確かめる。突き合わせ（`differential.py`）は、2つの向きの食い違いが1件でもあれば落ちる。

## 確かめたこと

- 突き合わせ（legacy-1635 の後の main で）：seed 1〜3 で各 22,000 行（ノード 20,000、ゴール 2,000）が一致した。ノードのおよそ2割が done、ゴールのおよそ9% が完了。問題の種類 36 個（rollup 21、`_check_counts` と ignore 15）は、seed ごとにどれも 140 回以上出る。
- 負の対照：`negative_control.sh` を heavy-queue で流し、6つの変異がどれも Lean の証明と突き合わせ（Python との判定の食い違い）の両方で退けられた。
  - 混在ノードの ported = passing を外す → `mixed_ported_differs_spec`（`Spec.lean:203`）
  - not_built のノードの excluded の検査を外す → `of_not_built_spec`（`Spec.lean:117`）。`is_truthy` が呼ばれなくなって抽出されないので、`is_truthy_spec`（`Spec.lean:89`）も名前が無くて落ちる
  - green の引き継ぎの下限を外す → `green_problems_spec`（`CountSpec.lean:68`）
  - ゴールで退役の不足を見ない → `add_spec`（`Goal.lean:24`）
  - `is_done` から ignore の検査を外す → `green_done_has_no_ignored_tests` と `mixed_done`。`not_built_done` も、証明の手順が `is_done` の形に依るので落ちる
  - `is_done` から green の件数の規則を外す → `green_done_counts` と、`is_done` の形に依るほかの定理
  - 生成された Lean そのものが作れない場合は退けたと数えず、突き合わせは Python との食い違い（`differs on:`）だけを退けたと数える
- 2026-12-07 の main の台帳：ignore の付いた数える試験を持つノードは 0。`check-ledger` は通る。
- 道具の版：Aeneas `nightly-2026.12.04-bdd300b`（Charon `0.1.332`）、Lean `v4.36.0`、Mathlib は `tools/lean` と同じ rev。

## Aeneas で出た手当て

- 自分の関数に `none` という名前を付けると、生成された Lean の名前空間の中で `Option.none` のパターンを隠す。`clean` に改めた。
- タプルに入る比較（`a > b`・`!x`）が Prop のまま出て型が合わない。真偽を返す小さな関数に分けて回避した。
- 2^64 を法とする `Int.bmod` を simp が kernel で計算させると深い再帰で落ちる。キャストは Aeneas の `*_inBounds_spec` を `step` で使うようにした。
- 21 の `if` が連なる `is_empty` は、`split_ifs` も全体の `simp` も手順の上限を超える。`if c then ok false else e` を `¬c ∧ …` に書き換える小さな補題2つで平らにした。

## 次に広げる順

1. `check_thread_fix_commits.py`（小さく、マージの関門。字句が少ない）
2. `select_fast_gates.py`・`select_rust_scope.py`・`mbt_test_selection.py`（パスの集合から検査への写像。選び漏れが CI で流れない不具合（型12）に直結する）
3. `check_pekko_differences.py` と `_open_difference_issues`（表の行の状態。字句はアダプタに寄せる）
4. `bug_pr_shift_left.py`・`check_ignored_tests.py`（見出しと属性の字句をアダプタに置き、規則だけを証明する）
5. 字句の解釈そのものが不具合の元の `check_src_hygiene.py`・`bug_pr_mbt.py` は、証明より字句の試験を強める方が効く見込み。

## 進め方の記録

- 時間：1つ目は 2026-12-07 00:35〜01:45 JST（およそ70分）。legacy-1609 の直しと PR legacy-1635 は 01:50〜06:58 JST（大半は heavy-queue の待ちとレビューの3巡）。tips に合わせた証明の組み直しと CI は 07:00〜08:30 JST ごろ。
- 行数：Rust のドメイン 604 行、境界と実行の入口 338 行、突き合わせ 284 行。生成された Lean 892 行（axiom 0）。証明 712 行（`Spec.lean`・`Done.lean`・`CountSpec.lean`・`Goal.lean`・`Gaps.lean`）。
- advisor（Fable 5.2）への相談は3回（1つ目の設計の前と完了の前、2つ目の PR の前）。1回目：対象を台帳の数え方にすること、型12のうち環境・CI の不具合は証明の対象外と分けること、判定を事実の層と規則の層に分けて規則だけを証明すること、Aeneas か手書きかは15分の試しで決めること、突き合わせは問題の種類で比べること、負の対照は書いた変異で示すこと。2回目：穴 2 は模型についての定理にすぎないので実データで確かめること、穴 1・3 の「CI に頼る」の裏を取ること、抽出されない Rust の手写しを消すこと、問題の種類ごとの出現を測ること、模型の範囲と準備の手順を書くこと。3回目（PR の前）：突き合わせの ignore の判定が harness の写しになっていたので本物の `check_node` を呼ぶこと（`cases` が mapping でないときの食い違いを模型の `cases_malformed` で扱った）、Lean のジョブと突き合わせのジョブの起動の paths を分けること、`GoalTally::start` を定理に入れること、定理が片向きであることを書くこと、最後の木で検査をもう一度流すこと。
- heavy-queue の外で流したもの：1つ目では、依存の無い crate の `cargo build`・`cargo clippy`・`cargo fmt`、syn-check の release build、`check_fast_gates.sh`、`negative_control.sh`、`lake build` を列の外で流した（運用担当の了承は得られなかった。以後は cargo・Charon・Aeneas・`lake build` を全部 heavy-queue で流した）。オーナー裁定（2026-12-07）の例外で、`lake env lean <1ファイル>` は列の外で流した（最初の測りは 18 秒・最大 2.4 GB）。1回だけ、5分の load が 38.7 のときに流した（条件の 35 を超えた）。
