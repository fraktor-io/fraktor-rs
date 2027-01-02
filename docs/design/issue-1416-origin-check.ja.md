# 生成物の一覧を PR で書き換えない（#1220・#1416）

[English](./issue-1416-origin-check.md) | 日本語

## 背景

#1220 は、ライセンスの線引きの一覧 `docs/design/issue-206-file-origin.tsv` を分類スクリプト（`tools/license-headers/classify_file_origin.py`）で作り直せるようにし、一覧の一致を CI で必須にする issue だった。目的は、原典（Pekko）の帰属の取り違えを防ぐことである。

最初の形（PR #1316 の初版）は、fast gates で一覧を作り直し、コミットされた一覧とバイト単位で比べた。この形は、マージキューで 2 回落ちた（12/5 22:20Z、12/6 00:40Z）。キューでこの PR の前に並んだ PR（#1370、#1409）が新しい `.rs` を足すと、merge group（main＋前の PR＋この PR）で作り直した一覧に、この PR の一覧に無い行が出る。前の PR はこの検査を知らないので、行を足していない。この検査が main に入ったあとも、`.rs` を足す PR どうしは同じ一覧の同じあたりを書き換えるので、並行の PR が毎回競合する。これは #1416 の問題そのものである。

## 一覧のうち、ファイルから導けないもの

12/6 の main で作り直した一覧を、ファイルと突き合わせた。

| 区分 | 行 | ファイルとの関係 |
|---|---|---|
| crates、`付けるSPDX` が `Apache-2.0` | 976 | どれも Apache-2.0 のヘッダーを持ち、`表示のハッシュ` はヘッダーの表示のハッシュと一致する（案 B でヘッダーから取るため） |
| crates、`保留` | 75 | どれもヘッダーが無い。逆に、ヘッダーの無い crates の `.rs` は、この 75 件だけ |
| other（文書・ツール） | 219 | 検査が読むのは、人の決定の対象と、SPDX の式の確かめだけ |

人の決定（`issue-206-origin-decisions.tsv`）は、要確認の一括の 1 行だけである。つまり、ファイルから導けない状態は「保留の集合」と「人の決定」だけで、どちらもファイルを足すたびには変わらない。

## 比べた案

| 案 | 内容 | 並行の PR の競合 | キューの前の PR が `.rs` を足したとき | 帰属の取り違えの検出 |
|---|---|---|---|---|
| (a) 一覧を置かず、CI で作り直して比べる | 一覧はリポジトリに置かず、CI で生成する | 起きない | 比べる相手が無いので、落ちない | 生成したものと比べる相手が無く、何を正とするかが残る。案 B の引き継ぎは前の一覧を読むので、置かないと引き継げない |
| (b) 1 件 1 ファイルに分ける | `docs/design/file-origin/<path>.tsv` のように分ける | 同じファイルを触らない限り起きない | 前の PR の新しいファイルに記録が無く、全件の記録を求めると落ちる | 記録とヘッダーを比べる |
| (c) 一覧は保留と決定の記録にし、帰属は変えたファイルごとに base と比べる（採用） | 一覧は PR ごとに作り直さない。PR（merge group）が変えた `.rs` だけを、base の版と比べる | 一覧を書き換えないので起きない | 前の PR の新しいファイルも、それ自体の中身で判定するので落ちない | base のヘッダーの表示を消す・替えるのを落とす。新しいファイルは分類スクリプトが求める第三者の表示を持つことを確かめる |

(b) は、全件の記録を求める限り、キューで落ちた形をそのまま残す。(a) は、案 B（前の一覧とヘッダーの表示を引き継ぐ）の入力を失う。(c) は、導けない状態（保留と決定）だけを置き、導ける部分はファイルとその base の版から判定する。

## 採用した形（c）

- `tools/license-headers/check_changed_origins.py`：base（`--base`、無ければ CI の `MBT_BASE_SHA`、無ければ origin/main との merge-base）から作業ツリーまでに、足した・変えた・移した crates の `.rs` を見る。Lightbend の表示があるファイルは、変えていなくても、`ledger/nodes.yaml` か一覧の行、またはモジュールの根が変わったときに見る（#4168）。
  - 既存のファイル（変えた・移した）：base のヘッダーにあった原典の表示の行が、そのままの順で今のヘッダーに残っていること。表示を足すのはよい。消す・替えると `notice-lost` で落ちる。
  - 新しいファイル：分類スクリプトが Pekko 由来と判定し、第三者の表示を求めるなら、ヘッダーにその表示があること。無ければ `notice-missing` で落ちる。判定の規則は分類スクリプトと同じものを使う（案 B は変えない）。
  - #4168 からは、base に無かった Lightbend の表示には Pekko のはっきりした根拠が要る（`unproven-notice`）。また、誤った Lightbend の表示は 2 つの場合に直せる。条件は[ライセンスの方針](./issue-206-license-policy.ja.md)にある。
  - 例外の仕組み（許す一覧や抑制）は無い。表示を替える正当な理由（原典の付け替えなど）があるときは、運用担当経由でオーナーに上げて、その都度決める（運用決定、2026-12-06）。
- `license_headers.py --check --manifest`：これまでどおり、全部の crates の `.rs` のヘッダーの形、保留の 75 件にヘッダーが無いこと、MIT は人の決定のあるファイルだけであることを確かめる。一覧に行の無いファイルは新しいファイルとして `Apache-2.0` だけを許す（これまでどおり）。一覧に行があるが消えた・移ったファイルは、それだけでは落とさない（`manifest-missing-file` を外した）。移した先は新しいファイルの規則と上の検査で見るので、移して MIT にするのは、行が残っていても `new-file-not-apache` と `mit-without-decision` で落ちる。
- fast gates の license の段は、この 2 つを流す。一覧の作り直しとの比較（`classify_file_origin.py --check`）は、人が一覧を直すときの道具として残し、必須にはしない。

## 実測（12/6、作業ブランチ）

- 並行の 2 本：このブランチから 2 本の枝を作り、同じディレクトリ（`crates/actor/kernel/src/kernel/`）に新しい `.rs` を 1 つずつ足した（Apache-2.0 のヘッダーつき、一覧は触らない）。`git merge-tree` は、どちらの順でも競合なし。合わせた版で、`check_changed_origins.py --base <main>` は「変えた .rs 12 件（新しいファイル 2 件）で食い違いは無い」、`license_headers.py --check --manifest` は errors 0。
- キューで落ちた形：main の上に、この検査を知らないコミット（新しい `.rs` を 1 つ足し、一覧は触らない）を置き、その上にこのブランチを合わせた（merge group と同じ形）。`check_changed_origins.py --base <main>` は食い違い 0、`license_headers.py --check --manifest` は errors 0。同じ版で、最初の形（`classify_file_origin.py --check`）は食い違いを出して落ちる。
- 負の対照（`check_changed_origins.py`）：
  - 既存のファイル（`kernel/extension.rs`）のヘッダーの Lightbend の年を替える → `notice-lost` で 1。
  - 同じファイルのヘッダーから Lightbend の表示を消す → `notice-lost` で 1。
  - `frequency_sketch/` の下に新しいファイルを足し、Ben Manes の表示を付けない → `notice-missing` で 1。
  - 同じファイルのヘッダーに表示を 1 つ足す → 0（足すのは許す）。

## 残りの生成物（#1416 の続き）

#1316 は帰属の検査を変えたが、一覧を書き換える PR は止まらなかった。#1316 のマージ（12/6 09:37Z）から 12/7 までに main に入った PR のうち、`issue-206-file-origin.tsv` に行を足したものが 8 本、`v2.0.0-undocumented-nodes.tsv` を変えたものが 5 本、`v2.0.0-spec-port-gaps.md` を変えたものが 1 本あった。12/7 には #1412 と #1465 が `v2.0.0-spec-port-gaps.md` の競合でマージキューで UNMERGEABLE になった。3 つとも、PR が変えなくてよいのに変えていて、変えさせる検査が無いか（spec-port-gaps.md、file-origin.tsv）、変えさせる検査がある（undocumented-nodes.tsv）。

| 一覧 | 何から作るか | 変えていた理由 | 形 |
|---|---|---|---|
| `v2.0.0-undocumented-nodes.tsv` | 台帳と 3 つの報告書から全部導ける（98 行すべて `no-report`。読むのは `report_ledger_1to1.py` だけ） | `report_ledger_1to1.py check` の規則 5（一覧と計算した集合の一致）が、v2.0.0 に照合したノードを足す PR に行を足させる | (a) 置かない。規則 5 を外し、`list-undocumented` は標準出力に出す。ファイルは #1747 で消した（下） |
| `v2.0.0-spec-port-gaps.md` | 台帳と原典から作る。集計の表と合計の行が、ノードが動くたびに変わる | 検査は無い。PR が手で作り直していた | 置いたまま、作り直しを 1 か所にする（下） |
| `issue-206-file-origin.tsv` | 保留と人の決定のほかは、ファイルから導ける（#1316） | 検査は無い。PR が新しい `.rs` の行を足していた | 行を足す差分を落とす |

### 未記載の一覧（undocumented-nodes.tsv）

規則 5 が守っていたのは「一覧が台帳と食い違わないこと」だけである。一覧は台帳と報告書から全部導けるので、置かなければ食い違いようがなく、検査の範囲は狭まらない（運用確認、12/7）。規則 1〜4（報告書と台帳の 1 対 1）はそのまま残す。`list-undocumented` の出力は、12/7 の main の一覧と 1 字も違わない（`diff` が空）。

ファイルはこの変更では消さない。マージキューに、このファイルを変える PR（#1692・#1675・#1726。今の main では規則 5 のため行を足す）がいて、消すと modify/delete で競合し、それらが入るたびにこの変更が外れる（運用決定、12/7）。規則 5 を外したあと、ファイルはどの検査も見ず、古いまま止まる。それらが入った後、#1747 で消した。

1 件 1 ファイル（(b)）も考えたが、id が原典の試験のパスで、置き場所のディレクトリを作るだけで中身は 1 列しかない。導けるものを置く理由が無いので、置かない形にした。

### 原典の Spec の移植の不足の一覧（spec-port-gaps.md）

 の完了の条件と #1263 がリポジトリの中のこの一覧を見るので、ファイルは消さない（運用決定、12/7）。集計の表と合計の行は、どのノードが動いても変わるので、1 件 1 ファイルには分けられない。そこで、一覧を変える者を 1 つにした。

- 作り直し：`.github/workflows/spec-port-gaps.yml` が週 1 回（月曜 00:00 UTC、09:00 JST）と手動で main から作り直す。差があれば、題が `REFRESH_TITLE`（`chore(ledger): 原典の Spec の移植の不足の一覧を作り直す`）の 1 コミットにして、run と試行ごとに新しいブランチ `chore/spec-port-gaps-refresh-<run id>-<試行>` に push する。既にあるブランチは更新しない。`GITHUB_TOKEN` の push は workflow を起こさないので、PR を開いたブランチを更新すると、新しい head に必須の検査が付かず、auto-merge が止まるためである。差があってもなくても、前の run のブランチは消す（開いていた作り直しの PR は閉じる）。残すと、差の無い週に前の週の古い一覧を入れてしまう。
- 書き込める token の分け方：作り直しは読むだけの job（`render`）で行い、一覧を artifact に出す。書き込む job（`publish`）は、`render` が作り直した main のコミットをもう一度 checkout し（原典の準備も `npm ci` もしない）、artifact の一覧だけを置いて push する。同じコミットの上に置くので、その後に main が一覧を変えていれば、作り直しの PR は main の一覧を古い版に戻さず、競合する。`npm ci` の install script が作業ツリーや `.git` を書き換えても、token を持つ job には届かない。
- PR：workflow は作らない。`GITHUB_TOKEN` は PR を作れない（リポジトリの設定で `can_approve_pull_request_reviews=false`）。作れても、`GITHUB_TOKEN` で作った PR には `pull_request` の CI が起きず、必須の 3 つが付かない。運用担当の定時の作業が、人の token で、`chore/spec-port-gaps-refresh-*` があれば（workflow が前の run のものを消すので、あるのは最新の run のものだけ）、そのブランチを `gh pr create --head <ブランチ> --base main --title "<REFRESH_TITLE>"` で PR にし、できた PR の番号を `gh pr merge <番号> --auto --squash` に渡して入れる（運用決定、12/7。設定も秘密も足さない）。無ければ PR は作らない。マージした後のブランチは次の run が消す（リポジトリは `delete_branch_on_merge=false`）。
- 検査：`ledger/tools/spec_port_gaps_guard.py`（fast gates の ledger の段）が、base から一覧が変わっていれば落とす（作業ツリーと index の両方を見る）。ただし、`pull_request` の CI では PR の head がこのリポジトリのブランチで名前が `chore/spec-port-gaps-refresh-` で始まるとき（公開のリポジトリなので、fork の同じ名前のブランチは通さない。event の `head.repo` と `base.repo` を比べる）、merge group と手元では一覧を変えたコミットの題がどれも `REFRESH_TITLE` で始まるとき（squash したコミットの題は PR の題になる）は通す。`pull_request` の CI の checkout は浅く（深さ 1）、PR のコミットを読めないので、ブランチで見分ける。`pull_request` の CI の base は、テストのマージコミットの第1親にする（event の `base.sha` は第1親より古いことがあり、その間に main へ入った作り直しを、この PR の変更と取り違えるため）。必須の検査の名前は変えない。
- 中身の確かめはしない：一覧が作り直しの出力と一致するかを merge group で比べると、同じ group の前の PR が台帳を動かしたとき、作り直しの PR が落ちる（#1316 の初版がキューで落ちた形と同じ）。検査が守るのは「普通の PR が一覧を書き換えない」ことで、作り直しの PR を見分けるのは、このリポジトリに push できる者が作るブランチと題である。

作り直しの PR と普通の PR が同じ merge group に入っても、普通の PR が一覧に触らない限り通る。普通の PR が一覧を変えていれば、その PR の CI で先に落ちる。

### 帰属の一覧（file-origin.tsv）

`check_changed_origins.py` に、base の一覧に無い path の行を足した差分を落とす検査（`manifest-row-added`）を足した。新しい `.rs` は #1316 のヘッダーの確かめで足りるので、一覧に行は要らない。行を消すのは止めない。`pull_request` の CI の base は、`spec_port_gaps_guard.py` と同じく、テストのマージコミットの第1親にする（event の `base.sha` が古いと、その間に main が足した行を PR の行と取り違える。この PR の CI で実際に落ちた）。

## 実測（12/7、作業ブランチ）

- 並行の 2 本（台帳と生成物）：同じ base から 2 本の枝を作り、それぞれ台帳の別のノード（`scaladsl/adapter/AdapterSpec.scala` と `GuardianStartupSpec.scala`。未記載の一覧で同じ位置に入る 2 つ）を `green`・`verified_against: v2.0.0` にし、試験のファイルを 1 つずつ足した。
  - main（d5fe88250）の上で、今までどおり `list-undocumented` と `spec_port_gaps.py render` で一覧を作り直した 2 本：`git merge-tree` は `v2.0.0-spec-port-gaps.md` と `v2.0.0-undocumented-nodes.tsv` で競合する。
  - このブランチの上で、一覧に触らない 2 本：`git merge-tree` は競合なし。合わせた版で `report_ledger_1to1.py check` は規則 1〜4 が OK、`spec_port_gaps_guard.py` は 0。
- 負の対照（`spec_port_gaps_guard.py`）：このブランチの上で一覧を作り直し、題が `feat: x を移す` のコミットにすると 1。同じ差を、題が `REFRESH_TITLE` のコミットにすると 0。`pull_request` の CI の形（event の head が `fraktor-io/fraktor-rs` の `chore/spec-port-gaps-refresh-1`）でも 0、head が fork（`someone/fraktor-rs`）の同じ名前のブランチなら 1。試験は、作り直しと普通の書き換えが同じ merge group にある形、まだコミットしていない書き換え（index だけに残したものも）も落とすことを見る。検査の題の比べを外した版では、試験が 3 件落ちる。
- 負の対照（`manifest-row-added`）：一覧に行を足すと 1、消すと 0。並行の 2 本が行を足すと `git merge-tree` が一覧で競合し、行を足さない 2 本は競合しない。行の比べを外した版では、試験が 1 件落ちる。
