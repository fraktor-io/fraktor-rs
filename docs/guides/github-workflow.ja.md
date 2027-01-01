# Issue・PR・CI・ローカル検査の作法

[English](github-workflow.md) | 日本語

`fraktor-rs` の Issue・PR・レビュー・CI・`main` へのマージとローカル検査の共通規約をまとめる。
ローカルと CI の検査コマンドは [ルールと強制手段の対応表](../../AGENTS.ja.md#ルールと強制手段の対応表)を参照する。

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
  - `2: Classic Actor: Pekko Parity`（actor の移植・bug・MBT）
  - `3: Foundation: Crate Architecture, CI, Verification & Docs`（crate 構造・CI・検証基盤・文書）
  - `4: Typed Actor: Pekko Parity`
  - `5: Stream: Pekko Parity`
  - `6: Remote: Pekko Parity`
  - `7: Examples & Samples`
  - `8: WebAssembly (Wasm) support`
  - `9: CI Tooling: Rust xtask, Quint, MBT & Lean 4`
  - `gh issue create --milestone <題>` または `gh issue edit <N> --milestone <題>` で付与する。
  - 出どころ：オーナー（2026-12-05「gh issueにマイルストーンがないな。作ってほしい」）
- **着手前に Issue を探す。**
  - 継続的インテグレーションや設定を変えるときも、着手前に対応する GitHub Issue を探す。該当する Issue がなければ起票する。
  - 積み残した作業、変更範囲外の作業、後回しにしたレビュー指摘、未実施の検査は、別の Issue で追跡する。該当する Issue があれば使う。再現条件と残りの検査を書き、元のプルリクエストへのリンクを `Refs` で示す。
  - 出どころ：オーナー（2026-12-03、#711）、オーナー（2026-12-04「積み残しが発生するならissue作って」）
- **親子 Issue**。子 Issue の数値 ID を `gh api repos/fraktor-io/fraktor-rs/issues/<子の番号> --jq .id` で取得する。`gh api -X POST repos/fraktor-io/fraktor-rs/issues/<親の番号>/sub_issues -F sub_issue_id=<子のID>` で親の Sub-issues に登録し、同じエンドポイントの GET で確認する。[GitHub の Sub-issues API](https://docs.github.com/en/rest/issues/sub-issues)
- **リンク表記**：
  - PR や issue に言及するときは番号だけでなく開けるリンクを付ける（例：`[fraktor-io/fraktor-rs#123](https://github.com/fraktor-io/fraktor-rs/pull/123)`）。
  - 出どころ：オーナー（2026-11-25）

### 変更範囲の警告を直す

作業者とボットは、変更する範囲の警告をその作業で直す。以前から出ていた警告も対象に含み、警告の種類は問わない。たとえば、公開項目の Rustdoc の欠落、循環的複雑度や認知的複雑度、`xtask` の外にある継続的インテグレーションや開発ツールの処理について検査が出す警告も対象になる。

1. 編集前に、その警告を扱う既存の Issue を探す。見つかれば使い、なければ単独で反映できる修正ごとに起票する。独立した大きな修正は、担当を決めて別の Issue で追跡する。
2. メンテナーと担当を調整する。Issue 本文に作業者かボットの名前、対象のパスと関数名やワークフローの手順、作業ブランチを書く。
   `inprogress` を付けたら本文を読み返し、ほかの担当や再開予約も確認する。同じ箇所は、警告の種類が違っても一人で担当する。重複が見つかったら、既存の担当を書き換えず、メンテナーへ担当の一本化を依頼する。単独で担当することを確かめてから編集する。
3. 修正後に、警告を出した通常のリント検査を実行し、警告が消えたことを確かめる。原因を直し、既存のリント検査には引き続き従う。警告の抑制や免除、警告件数を許容する基準値は追加しない。この規約では変更範囲の警告を扱い、リポジトリ全体の警告ゼロは求めない。導入前から開いているプルリクエストに、全警告の修正前後の比較を新たに求めない。
4. 作業が完了したときや担当を取り下げたときは、`inprogress` を外す。引き継ぐときは、前の担当者が作業を止め、再開予約も取り消されたことを確かめる。
   Issue 本文を新しい担当と作業ブランチに更新する。新しい担当者は着手前に担当を確認する。

## 2. PR の作成・言語・コミット

- **英語原則（`AGENTS.md`）**：
  - PR のタイトル・見出し・説明・ドラフト・コメント・レビュー・返信は 100% 英語で書く（[AGENTS.ja.md](../../AGENTS.ja.md#リポジトリの言語コミットpr-規約)）。コード識別子・コマンド・出力・URL・原文引用は元の表記のままにする（なお、リポジトリ全体の英語化前は日本語運用だった）。
  - Rust の doc コメント（`///`・`//!`）も英語で書く（`syn-check` `rustdoc`）。
  - 出どころ：オーナー（2026-11-28・2026-12-04、`AGENTS.md` で英語規約へ更新）
- **PR の目的と draft**：
  - PR はマージするためだけに作る。検証（probe・RED・計測・試験）のための PR は作らない。
  - マージされて困る変更や保留中の PR は draft のままにし、ready（draft 解除）にしない。
  - 出どころ：オーナー（2026-12-04「マージされて困るものは、draft解除するな」「検証のためにPRを使うな」）
- **プルリクエスト本文の Issue リンク。** 1 本のプルリクエストで複数の Issue に対応してよい。機能追加や修正と一緒に、[変更範囲の警告](#変更範囲の警告を直す)を直してよい。対応するすべての Issue へのリンクを本文に書く。
  - すべての対応が完了する Issue ごとに `Closes #<N>` を書く。
  - 一部だけ対応する Issue ごとに `Part of #<N>` を書く。残りの作業がある Issue は開いたままにする。
- **本文は `gh pr create` 時点で書き切る**：
  - PR 作成後に本文を編集すると、CI の起動や必須チェックの rollup に影響することがある（#1210・#1221・#1251）。修正が必要なら次の push の前に行い、CI が緑になった後に本文を触らない。編集によって CI が始まらなくなった場合は、本文を触らず新しい HEAD を 1 回 push する。
  - `Bug PR MBT evidence` がシフトレフトの書式で失敗した場合は、[バグ修正 PR の書式](testing-and-verification.ja.md#4-バグのシフトレフト)に沿って本文を直す。現在の `HEAD` で失敗したジョブを `gh run rerun <run> --failed` で実行し直す。
  - 出どころ：開発記録（2026-11-28・2026-12-05、#785・#1210・#1221）
- **`check` が落ちたら、全部のジョブを再実行する**：
  - `check` をやり直す必要がある run は、失敗したジョブだけでなく、`gh run rerun <run>` で全部のジョブを再実行する。`check` は、`check-lints`・`check-lints-build`・`check-tools` の各シャードの合格記録を、同じ実行回のものしか受け付けない。`--failed` では合格したジョブの古い記録が残るため、`check` は `incorrect producer or failed <lane> receipt` で再び落ちる。
- **コミットメッセージとコードコメント**：
  - コミットメッセージでは Issue 番号を `(#N)` の形で参照する。Issue を閉じる指定は、全対応が完了する場合に限り、プルリクエスト本文に書く。
  - レビューの経過はコードのコメントに書かず、設計文書または PR に書く。
  - 出どころ：開発規約（`AGENTS.md`・`docs/guides/coding-rules.md`）
- **push はまとめて 1 回**：
  - 細切れに push せず、修正をまとめて 1 回で push する。起票前・push 前に最新 `origin/main` との競合を `git merge-tree` で確認する。
  - 出どころ：設計レビュー（2026-11-27）、開発規約（2026-12-05）

## 3. レビュー対応とスレッド解決

レビュー返信の手元での検査は [ルールと強制手段の対応表](../../AGENTS.ja.md#ルールと強制手段の対応表)を参照する。

- **順序は「直す → 検査 → push → 返信して解決」**：
  - 修正を push してから返信し、スレッドを解決する。先に最後のスレッドを解決すると、修正が入っていない `HEAD` のままマージされるおそれがある。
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
  - 必須チェックが失敗したら、そのジョブのログを確認して修正する。チェックの一覧は「[main へのマージ](#5-main-へのマージ)」を参照する。
- **probe ブランチとブランチ CI**：
  - 修正前の RED 確認のためだけの `probe/*` ブランチは作らない（オーナー指示 2026-12-05）。状態遷移・順序・ロック・再入・並行処理に関わる修正では、同一 PR に Rust の MBT 再生と負の対照（修正前の振る舞いを表す壊した版を退ける）を入れることが必須であり（[docs/guides/testing-and-verification.ja.md](testing-and-verification.ja.md) §3）、状態を持たない修正は通常の回帰試験で示す（詳細は [docs/design/ci-branch-run.md](../design/ci-branch-run.md)）。
  - やむを得ず PR 前にブランチ CI（`gh workflow run ci.yml --ref <ブランチ>`）を使う場合は原則 `jobs=all` にせず、確認したい 1 ジョブだけに `-f jobs=<ジョブ名>` で絞り、同じブランチで同じ `jobs` を再実行した古い run は最新を残して取り消す（異なる `jobs` の run は取り消さない）。ただし、crate 分割等で `scripts/compare_test_runs.py` による試験一覧比較を行う場合は [docs/design/ci-branch-run.md](../design/ci-branch-run.md) に従い `jobs=all` を使う。
  - 用済みの作業ブランチは、関連 PR のマージ後に削除する。
  - 出どころ：オーナー（2026-12-05「probeなしでもCIがあるでしょ」「probe/*ブランチ 用済みは破棄してね」）、開発記録（2026-12-05）、`docs/design/ci-branch-run.md`
- **GitHub API レート制限対策**：
  - `gh pr checks --watch` や `gh run watch` の監視間隔は 120 秒以上にする（既定の 10 秒で使わない）。
  - 短い間隔のループで `gh` を呼ばない。まとめて取得できる情報は GraphQL で読む。
  - 403（rate limit）が出たら `gh api rate_limit` で reset 時刻を確認し、その時刻まで再試行しない。
  - 出どころ：開発記録（2026-12-05、REST 上限 5000/時 枯渇の再発防止）

### CI の検査を変更する場合

- 変更する経路を実際に通る条件で検査する。実行したジョブ、所要時間、時間の上限を PR 本文に書く。実行時間が上限の 80% を超える場合は、検査の内容か時間の配分を見直す。
- マージの条件に新しい検査を加えるときは、開いている PR にも当てる。影響を受ける PR があれば、先に直すか扱いを決める。検査を外す場合は、どの経路で引き続き実行するかを PR 本文に書く。
- 同じ CI 経路の変更は 1 本ずつ入れる。変更の前後で検査の失敗を比較する。比較に使う方法で過去の既知の失敗を検出できることを先に確かめる。

## 5. main へのマージ

Draft を解除した PR は、必須チェックがすべて通り、すべてのレビュースレッドが解決し、競合がなければ `main` にマージできる。PR で auto-merge が有効なら、条件がそろった時点で GitHub が自動的にマージする。

`main` のブランチ保護は管理者にも適用される。PR には次のチェックが必須で、マージキューが有効なときはマージグループにも同じチェックが必須となる。

- `Fraktor CI Gate`
- `Lean Verify Gate`
- `Run CI / check-tests`
- `Run CI / check-lints`
- `Run CI / fast-gates`
- `PR readiness`

`main merge queue` ruleset（`29422058`）は workflow を変えずに有効・無効を切り替えられる。

- **無効（現在の既定）:** 必須チェックは `ready_for_review` を含む `pull_request` で実行され、`PR readiness` は 5 分ごとの reconcile が PR の head に発行する。チェックが通ると auto-merge またはマージボタンで直接入る。
- **有効:** 各 `merge_group` エントリで同じ必須チェックをキューのツリー（`main` とキューの PR 群）に対して実行する。`Main PR CI` が `Fraktor CI Gate` と 3 つの `Run CI` チェックを、`Lean Verify` が `Lean Verify Gate` を、`pr-readiness.yml` の `merge-group` ジョブが `PR readiness` を `merge_group.head_sha` に発行する。その後の `reconcile` 実行（同じ `main` の検証済みバイナリで動く `workflow_run`・`push`・`schedule`）も、PR がキューで待つ間にレビュースレッドが開いたり競合が生じたりした場合にマージグループの head の `PR readiness` を更新する（#1811）。`Main PR CI` は `merge_group` で `quint-parts` と `quint` をスキップする（#959）。PR では MBT の部を実行し、`main` の毎時の実行が Quint の全 suite を実行する。Docs CI、Bug PR MBT、Requirements trace、PR readiness tests、Merge Group Sweep も `merge_group` で動く。

ブランチ保護は PR ブランチを最新の `main` に合わせることを求めていない。競合を解消するときか、`main` の変更が原因で検査が失敗したときだけ、`main` を取り込む。

1. `git fetch origin main` の後に `git merge-tree --write-tree origin/main HEAD` で競合の有無を確認する。
2. 取り込みが必要なら `origin/main` をマージし、競合があれば解消する。`docs/design/issue-206-file-origin.tsv` が競合した場合は `main` 側を採る。
3. 影響範囲の検査を実行し、まとめて 1 回 push する。
4. `gh pr view <N> --json headRefOid` で push したコミットが反映されたことを確認する。

`gh pr view <N> --json state` で `MERGED` を確認するまで、CI の失敗、レビューの追加指摘、競合に対応する。

## 6. ローカル検査と作業環境の衛生

- **PR 前のローカル検査**。新しい PR を作る前に手元で流すのは軽い検査（fmt・clippy・変えたところの試験・変えた `.qnt` の `quint test` と Apalache・Lean の対象の Rust を変えたときの抽出の再生成）だけにする。文書のみの変更には `bash scripts/check_fast_gates.sh` を使う。`bash scripts/check_pr.sh` がこの軽い検査を流す。重い検査（`scripts/check_pr.sh --full`・Lean の証明の検査）は、PR が Ready になってから PR の CI で流す。`main` 向けの Draft で動くのは、Bug PR MBT、変更した spec の Quint の検査、レビューの検査だけである。PR は Draft で開き、レビューに進む前にこれらの結果を確認する。[PR 前の検査](enforcement.ja.md#pr-前の検査)
- **開いている PR の修正**。push 前に、変更箇所に絞った `cargo test`、変更した仕様の `quint test`、Lean の対象の Rust を変えたときの抽出の再生成など、該当する試験を実行する。差分の `check_fast_gates.sh` も通す。PR 全体の検査は更新後の CI で確認する。
- **重い検査は PR の CI で流す**：
  - Lean の抽出の再生成（Charon・Aeneas）は `tools/lean/scripts/build.sh` か対象の `extract.sh` から流す。機械全体で1つのロックを取るので、2本目の Lean は1本目が終わるまで待つ。Lean の証明の検査（`lake build`・公理の監査）は手元では流さず、PR が Ready になってから PR の CI で流す（#632）。変えた `.qnt` の `quint verify`（Apalache）は時間の上限を付けて流す（`timeout 300 ...`）。重い処理を裏で流しっぱなしにしない。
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

Actor の性能改善では、同じ機械・条件で変更前後を交互に 5 回計測する。`bash scripts/bench_actor_compare.sh` でベンチマークを実行する。ほかの重い処理が動いていない機械で流す。`ping_pong`、`tell_throughput`、`mpsc_contention`、`spawn_lifecycle` の結果と条件を PR 本文に書く。マージ後は `main` で他の Actor 実装との比較を再計測する。[比較ベンチマークのスクリプト](../../scripts/bench_actor_compare.sh)
