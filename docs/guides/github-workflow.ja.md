# Issue・PR・CI・マージキュー・ローカル検査の作法

[English](github-workflow.md) | 日本語

`fraktor-rs` リポジトリにおける GitHub 運用（Issue・PR・レビュー・CI・マージキュー）とローカル検査の共通規約をまとめる。
ローカルと CI の検査コマンドは [ルールと強制手段の対応表](../../AGENTS.md#rule-to-enforcement-mapping)を参照する。

## 1. Issue の作成と管理

- **テンプレート厳守**：
  - 不具合は [.github/ISSUE_TEMPLATE/bug_report.md](../../.github/ISSUE_TEMPLATE/bug_report.md) の現行見出し（`Trigger` / `Reproduction Steps` / `Expected Behavior` / `Actual Behavior` / `Impact` / `Acceptance Criteria` / `Out of Scope` / `Verification & Evidence` / `Constraints` / `Why This Was Not Caught Earlier (Shift-Left)`）を、この名前と順で使う。
  - 機能追加・改善・試験・設計・文書は [.github/ISSUE_TEMPLATE/enhancement_request.md](../../.github/ISSUE_TEMPLATE/enhancement_request.md) の現行見出し（`Trigger` / `Background & Motivation` / `Acceptance Criteria` / `Out of Scope` / `Verification & Evidence` / `Constraints`）を、この名前と順で使う。
  - 独自の見出しに置き換えない。書く内容が無い見出しは「（なし）」とする。起票後に `gh issue view` で見出しを確認する。
  - 出どころ：オーナー（2026-12-05「issueはテンプレートに沿って作れ。以後」、2026-12-06「issue作るときにテンプレートを無視しないで」）
- **ラベル必須**：
  - 不具合は `bug` と `severity:critical` / `severity:major` / `severity:minor` を付ける。`regression` は「前に正しく動いていたものを壊した」場合のみに付け、初回移植のずれには付けない。
  - その他は `test`（試験・MBT・負の対照・RED）、`ci`、`architecture`（crate 構造・依存の向き）、`enhancement`、`documentation`、`question`、`ledger-*` など既存のラベルを必ず付ける。
  - 出どころ：オーナー（2026-12-04「gh issueはちゃんとラベルつけてね」）、オーナー（2026-11-29）
- **マイルストーン必須**：
  - `2: actor（classic）の Pekko 互換`（actor の移植・bug・MBT）
  - `3: 基盤：crate 構造・CI・検証の仕組み`（crate 構造・CI・検証基盤・文書）
  - `4: actor-typed の Pekko 互換`
  - `5: stream の Pekko 互換`
  - `gh issue create --milestone <題>` または `gh issue edit <N> --milestone <題>` で付与する。
  - 出どころ：オーナー（2026-12-05「gh issueにマイルストーンがないな。作ってほしい」）
- **着手前の Issue 照合と積み残しの切り出し**：
  - CI や設定の変更であっても着手前に対応する GitHub Issue を照合し、無ければ起票して PR 本文に `Closes #<N>` を書く。
  - PR で直しきれないもの・範囲外・後回しにしたレビュー指摘・未測の確認は、その都度 GitHub Issue を作成し（再現条件・残す検査・元 PR への `Refs`）、メモだけに残して終わりにしない。
  - 出どころ：オーナー（2026-12-03、#711）、オーナー（2026-12-04「積み残しが発生するならissue作って」）
- **親子 Issue**。子 Issue の数値 ID を `gh api repos/fraktor-io/fraktor-rs/issues/<子の番号> --jq .id` で取得する。`gh api -X POST repos/fraktor-io/fraktor-rs/issues/<親の番号>/sub_issues -F sub_issue_id=<子のID>` で親の Sub-issues に登録し、同じエンドポイントの GET で確認する。[GitHub の Sub-issues API](https://docs.github.com/en/rest/issues/sub-issues)
- **リンク表記**：
  - PR や issue に言及するときは番号だけでなく開けるリンクを付ける（例：`[fraktor-io/fraktor-rs#123](https://github.com/fraktor-io/fraktor-rs/pull/123)`）。
  - 出どころ：オーナー（2026-11-25）

## 2. PR の作成・言語・コミット

- **英語原則（`AGENTS.md`）**：
  - PR のタイトル・見出し・説明・ドラフト・コメント・レビュー・返信は 100% 英語で書く（[AGENTS.md](../../AGENTS.md#repository-language-commit-and-pull-request-rules)）。コード識別子・コマンド・出力・URL・原文引用は元の表記のままにする（なお、リポジトリ全体の英語化前は日本語運用だった）。
  - Rust の doc コメント（`///`・`//!`）も英語で書く（`syn-check` `rustdoc`）。
  - 出どころ：オーナー（2026-11-28・2026-12-04、`AGENTS.md` で英語規約へ更新）
- **PR の目的と draft**：
  - PR はマージするためだけに作る。検証（probe・RED・計測・試験）のための PR は作らない。
  - マージされて困る変更や保留中の PR は draft のままにし、ready（draft 解除）にしない。
  - 出どころ：オーナー（2026-12-04「マージされて困るものは、draft解除するな」「検証のためにPRを使うな」）
- **本文は `gh pr create` 時点で書き切る**：
  - PR 作成後に本文を編集すると、CI の起動や必須チェックの rollup に影響することがある（#1210・#1221・#1251）。修正が必要なら次の push の前に行い、CI が緑になった後に本文を触らない。編集によって CI が始まらなくなった場合は、本文を触らず新しい HEAD を 1 回 push する。
  - `Bug PR MBT evidence` がシフトレフトの書式で失敗した場合は、[バグ修正 PR の書式](testing-and-verification.ja.md#4-バグのシフトレフト)に沿って本文を直す。PR がマージキューに入っていなければ、その HEAD の失敗した run を `gh run rerun <run> --failed` で実行し直す。
  - 出どころ：開発記録（2026-11-28・2026-12-05、#785・#1210・#1221）
- **コミットメッセージとコードコメント**：
  - コミットメッセージでは issue 番号を `(#N)` の形にし、`Closes` 等の閉じる語を付けない（閉じる指定は PR 本文の `Closes #<N>` に書く）。
  - レビューの経過はコードのコメントに書かず、設計文書または PR に書く。
  - 出どころ：開発規約（`AGENTS.md`・`docs/guides/coding-rules.md`）
- **push はまとめて 1 回**：
  - 細切れに push せず、修正をまとめて 1 回で push する。起票前・push 前に最新 `origin/main` との競合を `git merge-tree` で確認する。
  - 出どころ：設計レビュー（2026-11-27）、開発規約（2026-12-05）

## 3. レビュー対応とスレッド解決

レビュー返信の手元での検査は [ルールと強制手段の対応表](../../AGENTS.md#rule-to-enforcement-mapping)を参照する。

- **順序は「直す → 検査 → push → 返信して解決」**：
  - GitHub のブランチ保護で会話の解決を必須にしている。修正を push する前にスレッドを解決すると、古い HEAD のままマージキューに入り、修正が漏れた状態で squash される（#1258・#1298・#1321）。必ず push してから返信・解決する。
  - 出どころ：開発事故からの再発防止（2026-12-06、#1340）
- **解決するスレッドへの返信形式**：
  - 直した場合は英語の修正語（`Fixed`・`Resolved`・`Addressed`・`Updated`・`Implemented`・`Applied`）で始め、最初の文に push 済みの修正コミットの SHA を書く。続く文で修正内容と検証結果を英語で説明する（旧形式の日本語語句はチェッカー側で後方互換として許容されるのみで、新規返信には使わない）。
  - 説明だけで済む場合は英語の説明語（`Acknowledged`・`Confirmed`・`Verified`・`Explained`・`Kept as-is`・`No change`・`Out of scope`・`Deferred`）で始める（旧形式の `確認しました` はチェッカーの後方互換のみ）。別 issue に切り出した場合は番号を添える。
  - 出どころ：CI 導入（2026-12-07・#1484、`scripts/check_thread_fix_commits.py`）
- **ボットの要約・トップレベルコメントへの返信**：
  - CodeRabbit・Cursor Bugbot 等のレビュー本文や要約も展開して、対象の HEAD と指摘を確認する。行スレッドがなくても、修正を push した後に元の指摘へのリンクと修正の SHA を添えて返信する。
  - ボットのコメントを削除して関門を通すことは禁止。
  - 出どころ：開発記録・オーナー・レビュー担当（2026-11-26・2026-12-05・2026-12-06、#1169・#1204）

## 4. CI・ブランチ CI・probe ブランチ・API 制限

- **必須チェック失敗時の即応**：
  - 必須チェック（`Fraktor CI Gate`・`Quint Verify Gate`・`Lean Verify Gate`）が失敗したら、そのジョブのログを確認して修正する。
  - 出どころ：オーナー（2026-11-26、PR #222）
- **probe ブランチとブランチ CI**：
  - 修正前の RED 確認のためだけの `probe/*` ブランチは作らない（オーナー指示 2026-12-05）。状態遷移・順序・ロック・再入・並行処理に関わる修正では、同一 PR に Rust の MBT 再生と負の対照（修正前の振る舞いを表す壊した版を退ける）を入れることが必須であり（[docs/guides/testing-and-verification.md](testing-and-verification.md) §3）、状態を持たない修正は通常の回帰試験で示す（詳細は [docs/design/ci-branch-run.md](../design/ci-branch-run.md)）。
  - やむを得ず PR 前にブランチ CI（`gh workflow run ci.yml --ref <ブランチ>`）を使う場合は原則 `jobs=all` にせず、確認したい 1 ジョブだけに `-f jobs=<ジョブ名>` で絞り、同じブランチで同じ `jobs` を再実行した古い run は最新を残して取り消す（異なる `jobs` の run は取り消さない）。ただし、crate 分割等で `scripts/compare_test_runs.py` による試験一覧比較を行う場合は [docs/design/ci-branch-run.md](../design/ci-branch-run.md) に従い `jobs=all` を使う。
  - 用済みの作業ブランチは、関連 PR のマージ後に削除する。
  - 出どころ：オーナー（2026-12-05「probeなしでもCIがあるでしょ」「probe/*ブランチ 用済みは破棄してね」）、開発記録（2026-12-05）、`docs/design/ci-branch-run.md`
- **GitHub API レート制限対策**：
  - `gh pr checks --watch` や `gh run watch` の監視間隔は 120 秒以上にする（既定の 10 秒で使わない）。
  - 短い間隔のループで `gh` を呼ばない。まとめて取得できる情報は GraphQL で読む。
  - 403（rate limit）が出たら `gh api rate_limit` で reset 時刻を確認し、その時刻まで再試行しない。
  - 出どころ：開発記録（2026-12-05、REST 上限 5000/時 枯渇の再発防止）

### CI の検査を変更する場合

- 変更する経路を実際に通る条件で検査する。マージキューの検査を変えるときは、同じ種類のランナーでキャッシュなしの実行を確かめる。実行したジョブ、所要時間、時間の上限を PR 本文に書く。実行時間が上限の 80% を超える場合は、検査の内容か時間の配分を見直す。
- 新しく PR を落とす検査は、マージキューにある差分と開いている PR にも当てる。影響を受ける PR があれば、先に直すか扱いを決める。検査を外す場合は、どの経路で引き続き実行するかを PR 本文に書く。
- 同じ CI 経路の変更は 1 本ずつ入れる。前後の merge group を 10 本ずつ比較し、キューから外れた理由を数える。集計に使う道具は、理由が確認済みの過去の失敗を検出できることを先に確かめる。[文書差分の CI を変更したときの検証計画](../design/ci-md-only-skip-design.md#7-規則-a-の伺い経路ごとに-1-本)

## 5. マージキューと auto-merge

- **auto-merge を外さない**：
  - 本番 PR は作成後すぐ `gh pr merge <N> --auto --squash` を入れる（緑になるのを待たない）。
  - 保留・待機・停止の指示があっても `gh pr merge --disable-auto` で auto-merge を外さない。
  - 出どころ：オーナー（2026-12-04「auto-merge OFFするな」）
- **`main` 取り込みの基準**：
  - マージキューがキュー投入時点の `main` と合わせて `merge_group` CI を流すため、`main` が進んだだけでは PR に `main` を取り込まない。取り込むのは競合（`DIRTY`・`UNMERGEABLE`）が出たときのみ。
  - 出どころ：オーナー（2026-12-06）
- **キュー内で競合（`UNMERGEABLE`）したときの直し方**：
  1. 先行 PR の失敗による一時的な `UNMERGEABLE` もあるため、まず `git merge-tree` で `origin/main` と本当に競合しているか確認する。
  2. キューにいる間は push が拒否されるため、GraphQL の `dequeuePullRequest` で外す（直すための dequeue は auto-merge を外す禁止の対象外）。
  3. 最新の `origin/main` を取り込んで競合を解消し（`docs/design/issue-206-file-origin.tsv` は `main` 側を採る）、検査を通して 1 回 push する。
  4. `gh pr view <N> --json headRefOid` で修正後の HEAD が届いたことを確認してから、`gh pr merge <N> --auto --squash` を入れ直す。
  - 出どころ：開発記録（2026-12-06、#1297・#1320）
- **PR の担当範囲**。CI の失敗・レビューの追加指摘・競合に対応し、未解決スレッドがなくなり、PR がマージキューに入るまで担当する。GitHub 上でキューのエントリか `MERGED` を確認する。

## 6. ローカル検査と作業環境の衛生

- **PR 前のローカル検査**。新しい PR を作る前に `bash scripts/check_pr.sh` を実行する。文書のみの変更には `bash scripts/check_fast_gates.sh` を使う。`check_pr.sh` が軽量ゲートと Rust の検査を遠隔またはローカルで実行し、その後に Quint と Lean の対象を検証する。[PR 前の検査](enforcement.ja.md#pr-前の検査)
- **開いている PR の修正**。push 前に、変更箇所に絞った `cargo test`、変更した仕様の `quint test`、変更した証明の Lean ターゲットなど、該当する試験を実行する。差分の `check_fast_gates.sh` も通す。PR 全体の検査は更新後の CI で確認する。
- **重い処理は `heavy-queue run` で包む**：
  - `cargo` のビルドと試験、Quint（`typecheck`/`test`/`run`）、aislop、Docker ビルドは `heavy-queue run -- <コマンド>` で実行する（性能計測・ベンチは `--exclusive`）。Lean（`lake build`・`lake env lean`・Charon・Aeneas）は `tools/lean/scripts/build.sh`（内部で `heavy-queue run --kind lean --`）、`check_pr.sh` の Lean の段の `lake build` と公理の監査は `heavy-queue-lean-verify`（遠隔の機械で流し、使えないときは自分で `heavy-queue run --kind lean` に戻る。Charon・Aeneas の再抽出は Mac の `build.sh`）、`quint verify`（Apalache）は `heavy-queue-quint-verify --`（フォールバック時は `heavy-queue run --kind apalache -- timeout 300 ...`）を使う。順番待ちの外で重い処理を裏で流しっぱなしにしない。
  - 待機が長時間になる場合は `nohup ... > <ログ> 2>&1 &` で切り離して流し、停止するときは自分が起動した PID のみを指定する（`pkill -f` は他の作業ツリーのプロセスを巻き込むため禁止）。
  - 出どころ：オーナー・レビュー担当（2026-12-06、2026-12-07）、事故再発防止（2026-12-03）
- **`target/` と `CARGO_TARGET_DIR`**：
  - 共有の `CARGO_TARGET_DIR` は使わず（`unset CARGO_TARGET_DIR`）、作業ツリー内の `target/` を使う（共有すると `verify_green_test.py` 等の一時 crate に引き継がれて失敗するため）。
  - Mac では `check_pr.sh` が実行後に、その作業ツリーのビルド出力を削除する。同じ作業ツリーで別の `check_pr.sh` が実行中の場合は出力を保持する。`cargo test` などを別途並行して実行する場合は、`check_pr.sh` に `FRAKTOR_CHECK_PR_KEEP_TARGET=1` を指定する。
  - 保持した場合は、同じ作業ツリーでビルド出力を使う処理がすべて終わってから、`target/`、`tools/*/target`、`tools/*/*/target` を削除する。
  - 出どころ：オーナー（2026-12-05「終わったら消せばいいのでは」）、オーナー（2026-12-06）
- **削除コマンドの安全策**：
  - 試し・再現・計測で一時ファイルを削除するスクリプトは、`set -euo pipefail` の下で `T=$(mktemp -d) || exit 1` を作り、`rm -rf "${T:?}/..."` のように一時ディレクトリ配下の絶対パスのみを対象にする。
  - 出どころ：設計レビュー（2026-11-29、`docs/guides/coding-rules.md`）

## 7. 性能改善の検証

Actor の性能改善では、同じ機械・条件で変更前後を交互に 5 回計測する。`bash scripts/bench_actor_compare.sh` は `heavy-queue run --exclusive` でベンチマークを実行する。`ping_pong`、`tell_throughput`、`mpsc_contention`、`spawn_lifecycle` の結果と条件を PR 本文に書く。マージ後は `main` で他の Actor 実装との比較を再計測する。[比較ベンチマークのスクリプト](../../scripts/bench_actor_compare.sh)
