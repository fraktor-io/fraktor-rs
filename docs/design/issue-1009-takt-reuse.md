# #1009 旧 TAKT ワークフロー資産の再有効化（履歴）

> **[履歴 / 廃止済み]**: 本書が扱う旧 TAKT ワークフロー資産はコミット `35d4f952acb7` で削除済みであり、再利用可能な規約は [docs/guides/coding-rules.md](../guides/coding-rules.md) と [docs/guides/porting-rules.md](../guides/porting-rules.md) へ統合した。本文中の `legacy-workflow/` は解体前の旧資産を指す履歴表記であり、削除前の配置はコミット `20d5607d3744` で確認できる。

2026-11-25 から、移植と修正を TAKT を使わずに進めてきた。そのあいだ `legacy-workflow/` は手入れされていない。この文書では、`legacy-workflow/` を takt 0.77.0 で読み込める状態に戻した中身と、その間に決まった運用の学びのうち反映したもの、反映しなかったものをまとめる。TAKT の運用を再開するかどうかは、この文書の範囲に入らない。

照合した takt は、インストール済みの 0.77.0（タグ v0.77.0 = `ea758d8c7`）。読み込みの確かめ方は、`docs/decisions/takt-workflow-design.md` の「takt 0.77.0 への追従」にある。

## 棚卸し

| ファイル | 役割 | 食い違い | 対応 |
|---|---|---|---|
| `legacy-workflow/.gitignore` | 版管理する範囲を許可リストで決める | 無し | そのまま |
| `legacy-workflow/config.yaml` | project 設定（言語、同時数、system コマンドの許可、rate limit の切替先、merge、manager） | 同時数のコメントが 2026-11-13 の事情（#34）のまま。merge の説明が、Merge Queue と until の使い分けを書いていない | コメントを直した。値は変えていない |
| `legacy-workflow/runtime.yaml` | provider の profile と assignment | 暫定の assignment のコメントが、codex の上限（2026-11-17 に回復の見込み）のまま | コメントを直した。opencode のモデル名が今も使えるかは確かめていない |
| `legacy-workflow/workflows/fraktor-porting-ng.yaml` | ゴール単位の親。fraktor-port-node をゴールの完了まで繰り返す | 無し。参照先のスクリプトはある | そのまま |
| `legacy-workflow/workflows/fraktor-port-node.yaml` | ノード1件の移植（triage から台帳の更新まで） | 無し。参照先の ledger/tools はあり、Rust のビルドの停止中の分岐（#817）も入っている | そのまま |
| `legacy-workflow/workflows/merge-review-fix-simple-thread-gate.yaml` | takt_merge_goal_pr の until: merge で走る、マージ用の写し | 元が 0.75.0 の builtin で、0.77.0 の builtin と流れが違う（review は AI が競合を解いたときだけ）。予算の式が変わり、max_steps の根拠が古い。merge_pr は直接マージを試み、Merge Queue のある main ではキューに入れるだけで戻る。そのため「TAKT merged this PR」とコメントしたうえで、結果は prepared になっていた | 0.77.0 の builtin から写し直した。キューへの投入と、MERGED と閉じる issue の CLOSED の確認を足した（下の「マージの段」） |
| `docs/guides/coding-rules.md` | コードの決まりの要約。workflow 全体の rule として全文がプロンプトに載る | #931 の crate の分割、試験専用の処理の禁止（オーナーの裁定）、`check_src_hygiene.py`、MBT の決まりが無い。cfg-std-forbid が「no_std は未決定」のまま | 書き足した（下の「反映した学び」） |
| `docs/guides/porting-rules.md` | 移植の規約の要約。本文に載るのは先頭 2,000 字まで | 「各クレートは kernel と adaptor に分ける」が #931 の目標と食い違う。一時的なずれの扱いが無い | crate の行を rule への参照に替え、一時的なずれの行を足した。1,963 字 |
| `legacy-workflow/facets/instructions/fraktor-triage.md` | triage の手順 | 無し。`pekko_baseline.py source-root`、`rollup.py --goal` はある | そのまま |
| `legacy-workflow/facets/instructions/fraktor-port-test.md` | port-test の差分（write-tests-first を継承） | 「検証対象クレートの `tests/`」が、crate の分割（#931）の後にどこを指すかが書かれていない | actor のテストはバンドルの `crates/fraktor-actor/tests/` に置く、と書き足した（issue-931 §9.1） |
| `legacy-workflow/facets/instructions/fraktor-classify-red.md` | verify_red が分類できないときの判断 | 無し | そのまま |
| `legacy-workflow/facets/instructions/fraktor-review-equivalence.md` | 等価性レビューの差分（testing-review を継承） | 無し | そのまま |
| `legacy-workflow/facets/instructions/fraktor-ledger-update.md` | 台帳の更新と完了の判定 | 無し。`pekko_baseline.py source-tag`、`check-ledger` はある | そのまま |
| `legacy-workflow/facets/instructions/fraktor-loop-judge.md` ほか loop judge 3件 | 差し戻しの loop judge | 無し | そのまま |
| `legacy-workflow/facets/output-contracts/*.md`（4件） | 報告の形 | 無し | そのまま |
| `tools/merge-gate/review_threads_gate.py` | 未解決レビュースレッドの関門 | 無し | PR を探す状態を引数にした（既定は今までどおり open） |
| `tools/merge-gate/merge_queue_gate.py`（新規） | キューへの投入と、MERGED と閉じる issue の CLOSED の確認 | － | 新しく置いた |

## マージの段

takt 0.77.0 のソースで、次のことを確かめた。

- `takt_merge_goal_pr` の `until` は引数で、手順は設定が選ぶ（`src/features/manager/mergeGoalPr.ts`）。`until: merge` は `merge.workflow`、`until: prepare` は `merge.prepare_workflow`（既定は builtin の merge-prepare で、マージの effect を持たない）。0.77.0 の `resolveConfigValue` をこのリポジトリで呼ぶと、`merge.workflow` は project の設定の `merge-review-fix-simple-thread-gate`、`prepareWorkflow` は `merge-prepare`、method は squash、concurrency は 2 になる。
- `takt_check_goal_completion`（`src/infra/goals/integration.ts` の `checkGoalCompletion`）は、保存した PR が MERGED なら、その `mergeCommit` を採用先としてゴールを完了にする。squash でマージしても同じである。PR が CLOSED なら完了にしない。
- takt はワークフローの後で PR を引き直し、MERGED でなければ、成功で終わっても結果を `prepared` にする（`src/features/merge/index.ts` の `fetchPrStatus`）。そのため、キューの待ちはワークフローの中、COMPLETE の前に置いた。
- `merge_pr` は `gh pr merge <url> --squash --match-head-commit <HEAD>` を呼ぶ（`src/infra/github/pr.ts`）。Merge Queue を求めるブランチでは、gh は直接マージせず、auto-merge を入れるかキューに入れて戻る。
- `wait` は、毎回すべての `system_inputs` を引き直す。そのため、投入と待ちを別の段にした。`command` の入力は文字列を埋め込めず、終了コードが 0 のときだけ `json` が付く。`when()` の `&&` と `||` は短絡するが、無い鍵を読むと失敗する。そのため、`status` はいつも終了コード 0 で、鍵のそろった JSON を出す。
- `pr_status` はキューの状態と閉じる issue を持たないので、GraphQL で読む。キューの中の PR は `autoMergeRequest` が null で、`mergeQueueEntry` を持つ（#1005 と #1006 で、2026-12-04 に確かめた）。

段の流れ：wait_ci → check_review_threads（未解決 0 件）→ merge（`merge_queue_gate.py enqueue`：auto-merge と squash、HEAD を固定）→ wait_merge_queue（`merge_queue_gate.py status` を 2 分ごと、最大 3 時間）→ merged（COMPLETE）。

| status の phase | 状態 | 次 |
|---|---|---|
| `done` | MERGED で、閉じる issue が1つ以上あり、すべて CLOSED | merged のコメントを残して COMPLETE |
| `waiting` | キューの中、auto-merge がチェックを待っている、MERGED だが閉じる issue の CLOSED が未反映 | 待ち続ける |
| `stopped` | OPEN のままキューにも auto-merge にも無い（キューから外れた）、マージされずに閉じた、Closes の対象が無いまま MERGED になった | コメントを残して ABORT |
| `unknown` | 読めなかった | 待ち続ける（上限に達したら ABORT） |
| （終了コードが 0 でない） | スクリプト自体が失敗した | 待たずに ABORT（`merge_queue_unfinished`） |

どの経路でも auto-merge は外さない。ABORT の後で PR がキューからマージされたときは、`takt_check_goal_completion` でゴールの完了を確かめる。

PR は、完了する issue を必ず Closes で閉じる。`enqueue` は、Closes の対象が無い PR をキューに入れず、理由をコメントして ABORT にする（項目の担当の裁定。黙って完了にすると、閉じ忘れた issue が残るため）。ゴールの PR の本文は、完成申請（`takt_complete_goal`）の summary から takt が作る（`src/infra/goals/pull-request.ts`）。manager に届く takt の instruction や policy は無いので、summary に `Closes #<issue>` を書くことは、`config.yaml` の merge の節と設計文書に書いた。issue を指定した pipeline の既定の本文は、`Closes #<N>` を自分で入れる（`src/infra/git/format.ts` の `buildPrBody`）。

`merge_queue_gate.py` は `legacy-workflow/` の外の `tools/merge-gate/` に置いた。`legacy-workflow/` から呼ぶ関門の置き場で、既に `review_threads_gate.py` がある。置き場所は、項目の担当の承認を得ている。

## 反映した学び

学びは、プロンプトに全文が載る workflow の rule `fraktor-coding-rules` と、移植の規約 `fraktor-porting-rules` に1か所ずつ置いた。

| 学び | 置き場 | 一次資料 |
|---|---|---|
| 原典は Pekko v2.0.0。意味論を速さより優先する。写せるずれは伺わずに写す | 規約（既存の行のまま） | `docs/decisions/pekko-semantics-first.md`、fraktor-migration-intake |
| 一時的なずれは issue を立て、`docs/pekko-differences.md` に足してから入れる | 規約 | `docs/pekko-differences.md` の4つの決まり |
| crate の構成（目標の5つ）、Port & Adaptor の4つの原則、kernel と port の no_std | rule | `docs/design/issue-931-crate-split.md` の「目的」 |
| 製品コードの試験専用の処理の禁止（test の真偽で変わる cfg も同じ、抑制しない） | rule（tests-location の次） | オーナーの裁定 2026-12-04（PR #995 の本文）、#958。許す宣言は、main の tests-location の例外（`tools/syn-check/notes/tests-location.md`）に合わせた。#995 が足す `mod <名前>_test;` と crate の根の `extern crate std;` は、#995 のマージの後に足す |
| module-wiring の組み込みの例外は広げない | rule | `AGENTS.md`、`tools/syn-check/notes/module-wiring.md` |
| `let _ =`、レビューの経過の語句、素の allow の禁止。kernel から adaptor を名指ししない | rule | `scripts/check_src_hygiene.py` |
| 状態と順序の修正の Quint と MBT。1対1、壊した版の反例、各 action の到達、対応表、検査の大きさ、変異ごとの最初の食い違いの照合、修正前の失敗 | rule | bugfix-common、orca-work-principles の「Quint とモデルベーステスト」、#980 |
| 試験を動かすときの2つの一覧の照合 | rule | `docs/design/ci-branch-run.md`、issue-931 §9.7 |
| 秘密に見える値を文字のまま置かない | rule | fraktor-migration-intake の「担当の仕様に必ず入れる」 |
| Apache-2.0 のヘッダー、MIT を含む式を書かない | rule | fraktor-migration-intake の「ライセンスヘッダー」 |
| mktemp の下だけで消す、重い検査は同時に4本まで | rule | の仕様 |
| PR はマージのためだけに使い、作ったら auto-merge を入れ、外さない。完了は MERGED と閉じる issue の CLOSED を確かめてから | マージの段（構造で守る） | bugfix-common の「公開とマージ」、orca-work-principles の「承認と反映」 |
| 1つのブランチは、作ってからマージまで1つの担当が受け持つ | config.yaml の merge のコメント（until: merge の1つのタスクが通しで受け持つ） | fraktor-migration-intake の「ブランチの担当と並行作業」 |

要約と一次資料の食い違い：原典の読み方の `git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>` は、Orca の担当の手元の作業ツリーに向けた手順である。TAKT のパイプラインは、`ledger/tools/pekko_baseline.py source-root` が基準の commit と照合した原典（`PEKKO_ORIGINAL_ROOT` か `pekko/`）を使うので、そちらを残した。

## 反映しなかったもの

| 学び | 理由 |
|---|---|
| PR の題と見出しを日本語にする、本文に Closes と Refs を書く | TAKT の step の agent は PR を作らない。ゴールの PR は takt が作り、本文は takt_complete_goal に渡す要約で決まる。決まりは PR を作る側（人と manager）が守る |
| issue のラベル、積み残しを issue にする | step の agent は issue を作らない。報告に残した積み残しを issue にするのは、ゴールを持つ側である |
| コミットでは issue を (#N) で書き、閉じる語を付けない | コミットは takt が作る（step では `allowGitCommit: false`）。takt のコミットのメッセージは、この資産では決められない |
| 検証の PR を作らず、`probe/<issue>-<名前>` のブランチで CI を流す | step の agent は push も PR もしない。Rust のビルドが要るゲートは、停止中は `rust_build_paused` で ABORT する（#817） |
| push を1回にまとめ、その前に main を取り込む。CI が緑になってから本文を触らない | push と同期は takt の sync_with_root と commit_and_push が行う |
| 大きな仕事を MUST とそれ以外に分ける、同じ PR の読みを3回以上重ねない、迷ったら小さく試作する | ゴールを立てる側の判断である。差し戻しの上限は、既に loop_monitors（review 系 3 回、verify 系 5 回）が持つ |
| Orca に固有の手順（項目、dispatch、orca のコマンド、運用担当への連絡） | TAKT の資産に入れない（仕様の指示） |
| builtin の default と simple への rule の注入 | `all_steps.rules` は宣言したワークフローにしか届かない。builtin を写さない限り届かないので、今回は manager.workflows のままにした。届けるには写しを作る判断が要る |

## 確かめたこと

- 3つのワークフローと merge-prepare が、`language: ja` だけの隔離した全体設定で `takt workflow doctor` を通る。doctor が書いたのは、隔離した場所の `runtime.yaml`（`version: 1`）だけである。存在しない遷移先と、存在しない rule を入れた壊した版は、doctor が拒否する。
- `merge-review-fix-simple-thread-gate.yaml` と 0.77.0 の builtin の差は、冒頭で宣言した (a)〜(h) だけである。写しは、builtin の本文に置き換えを当てる手順で作った。
- `python3 tools/merge-gate/merge_queue_gate_test.py`（22件）と `python3 tools/merge-gate/review_threads_gate_test.py`（6件）が通る。gh と git はすべて差し替え、本物の PR をキューに入れない。応答は #1003、#1005、#995 を読み取りだけで記録したものを元にした。分類、投入、HEAD の照合、Closes の対象の確認、再開したときの投入に、変異を合わせて12通り入れ、どれも試験が落ちることを確かめた。この2つの試験は、今は CI の fast gates に入っていない（#1023）。
- `merge_queue_gate.py status --repo fraktor-io/fraktor-rs --pr <N>` を読み取りだけで流し、#1003 と #1012 が `done`、#995 が `stopped` になった。
- `uv run --with pyyaml python3 tools/takt-facets/knowledge_budget_test.py` が通る。`legacy-workflow/` を読む台帳の試験のうち cargo を使わないもの（`goal_complete_gate_test.py`、`relocate_nodes_test.py`）と、`pekko_baseline.py check-refs` も通る。
- 実際のゴールを走らせての確かめ（キューへの投入から MERGED まで）は、していない。Rust のビルドを伴うワークフローも走らせていない。
