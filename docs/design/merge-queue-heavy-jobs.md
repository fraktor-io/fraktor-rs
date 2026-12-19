# マージキューの run を先に通す：重いジョブを merge_group に寄せる案

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

状態：オーナーが案1 を条件2つ付きで承認し、legacy-1457 で入れる。入れた形は次の節に書く。それより後の節は、承認の前に比べた案と実測である。

## 入れた形

案1 と案2 を組み合わせた。

- `ci.yml` の `quint-parts` ジョブが `scripts/ci_quint_parts.py` で `quint` の matrix を決める。Ready の pull request では、変えたファイルによらず mbt の部だけになる。specs・fixtures・mutants の部は、main の毎時の run（schedule と、毎時の workflow_dispatch）と、workflow_dispatch で走る。merge_group では `quint-parts` も `quint` も走らない（#959）。legacy-1457 で入れたときは merge_group で3部を走らせていたが、その後に変わった。
- Quint の入力は、`.qnt`、`crates/*/specs/`、fixture（`crates/*/tests/**.json`、`tools/no-std-reentry-verify/tests/**.json`）、MBT と Quint Verify の登録（`mbt-replays*`、`quint-verify*`、`ledger/mbt-targets*`）、Quint の手順のスクリプト（`scripts/quint*`、`scripts/mbt_*`、`scripts/fsm_timing_*`、`scripts/*_traces.py`、`scripts/*_fixtures.py`、`scripts/*_sections.py`）、quint の版とそのパッチ（`package.json`、`package-lock.json`、`patches/@informalsystems+quint+*`）である（オーナー承認条件1）。
- ci.yml と `scripts/ci_quint_parts.py` は入力に含めない。この2つを変えた PR で specs と fixtures が壊れても、pull request と merge group では見つからず、main の毎時の run で見つかる。前もって確かめたいときは `gh workflow run ci.yml --ref <ブランチ> -f jobs=quint` で3部を流せる。
- Fraktor CI Gate は、Ready の pull request では `quint-specs == false`（mbt の部だけを選んだ）と `quint-ran == true`（quint の最後のステップまで走った）を求め、どちらかが欠ければ落ちる。merge group では quint の出力を読まない（#959）。走った部の成功は、ci.yml の全ジョブの成功（`needs.ci.result`）で求める。`quint` は `needs: quint-parts` を持ち、`quint-parts` が成功したときだけ走る。
- Gate が実行時に見るのは、部が選ばれたことと、ジョブが成功したことまでである。部の中で specs や fixtures の検査のステップが本当に走るかは、ステップの `if` の誤りで外れうる。これは実行時には見ず、`xtask check-workflows` が `QUINT_PART_IFS` で、specs・mutants・fixtures の各部の検査のステップを名前で引き、その `if` を定数と比べる。`tools/xtask/xtask/tests/workflows.rs` の変異の表は、4つのステップのどれの `if` を変えても、そのステップを名指しして落ちることを確かめる（負の対照）。Quint Verify Gate と Check unresolved comments は変えていない。specs と fixtures は Main PR CI（Fraktor CI Gate）の側のジョブで、Quint Verify Gate はこれらを見ない。
- mbt の部のジョブ ID は `quint` のまま。`mbt-replays/*.json` がジョブ名 `quint` を名指ししている。
- 試験は `tools/xtask/tests/merge_group_gate_mbt.rs` の `real_gate_matches_the_domain_on_every_case` と `rejects_merge_group_gate_mutants`。Gate の試験は main-pr-ci.yml の Gate のステップをそのまま bash で走らせ、`check-domain` の `fraktor_ci_gate` と突き合わせる。今の Gate は、merge group では quint の出力を読まない（#959）。`REPLACED_GATES` は、過去の Gate（legacy-1457 の前、#1778、PR で spec の部を取る Gate、#2704 の前）を同じケースの表に当て、今の Gate なら落ちるのに通してしまうケースをすべて名指しする（負の対照）。legacy-1457 の前の Gate が merge group で今の Gate と分かれるのは、full check と fast gates のケースである。

## merge_group でも入力を見る

2026-12-07、マージが1時間に1本まで落ちた。merge_group の1グループは、自前のランナーを約43台分×分使っていた（02:00〜05:15 UTC の35グループの中央値。check 16.6分、quint (specs) 8.0、(fixtures) 6.5、(mbt) 5.0）。直近にマージされた40本のうち29本は、Quint の入力に触れていなかった。オーナーは、次の条件4つで、merge_group でも入力を見ることを認めた。

1. 入力の範囲は、上の legacy-1457 の範囲に、次の3つを足したもの。
   - quint の Rust の評価器の版と digest の固定（`.github/actions/quint-evaluator/`）
   - この判定とそのジョブの定義（`scripts/ci_quint_parts.py`、`.github/workflows/ci.yml`）
   - Node の版を決めるファイル（`mise.toml`、`.node-version`、`.nvmrc`、`.tool-versions`）

   specs と fixtures は cargo を呼ばず、Rust のコードを読まない。Rust の実装に対する再生は mbt の部の仕事で、mbt は毎回走る。そのため、上の段の「ci.yml と ci_quint_parts.py は入力に含めない」は、この変更で改める。
2. merge_group では、グループの head と `github.event.merge_group.base_sha` の差分（グループ全体）で判定する。base を取れないときは、3部とも走らせる。
3. `quint-specs` の出力は true・false・unchanged の3つになる。merge_group で入力が無いときは unchanged になる。Fraktor CI Gate は、unchanged なら、理由を notice と run の要約に出して success にする。それ以外の、specs を選ばない merge_group の run は、今までどおり落とす。必須の名前は変えない。
4. 網は、main への push の CI（3部とも走る）である。push の run で quint (specs)・(fixtures) が落ちると、`.github/workflows/quint-net.yml` が issue を起こす（`scripts/quint_net_report.py`）。issue には、コミット、元の PR、落ちたジョブ、戻し方を書く。戻し方は、`scripts/ci_quint_parts.py` の `MERGE_GROUP_SELECTIVE = True` を False にする1行で、行番号も書く。この1行で、merge_group は legacy-1786 の前と同じく、毎回3部を流す。

## 何を解きたいか

fraktor-io の Actions は同時に走るジョブの数に上限がある（Free の org。実測では合計約20本。オーナーは「現状維持で」）。PR の push のたびに起きる run が runner を埋め、マージキューの merge_group の run がその後ろに並んでマージが止まる。GitHub Actions には run の優先度の設定が無い。そこで、PR の push で走るジョブを減らし、merge_group の run の待ちを短くする。守り（main に入る前に必ず全部が1回走る）は弱めない。

Pekko 互換への影響：どの案も `.github/workflows` だけを変え、crates の実行時のコードと試験の中身は変えない。既定の振る舞いは Pekko v2.0.0 と同じままで、利用者から見て何も変わらない。

## 数字の出どころ

- 直近 run：`GET /actions/runs` を 2026-12-05 21:53Z〜2026-12-06 02:03Z（約4.2時間、800本で打ち切り）で取った。
- Main PR CI の長い窓：2026-12-03 18:50Z〜2026-12-06 01:55Z（約55時間、1000本で打ち切り）。失敗した run（PR 71本、merge_group 47本）は全部、落ちたか取り消されたジョブの名前まで読んだ。失敗したステップまで読んだのは約30本で、ログまで読んだのは1本。
- ジョブの所要時間は、成功したジョブの `started_at`〜`completed_at` の中央値（Main PR CI は PR 10〜13本、merge_group 20〜27本）。Quint Verify・Security・RTR・Bug PR MBT は各3本しか読んでいないので目安。
- 「スロット×分」は、ジョブが runner を握っていた分の和。runner の起動と後始末の時間は入っていない。
- 変更した PR の中身は、直近にマージされた PR 60本のファイル一覧から数えた。

## 今の起動の表

### PR の push（`pull_request` の `opened`・`synchronize`・`reopened`、base が main）

| workflow | ジョブ | 1回あたりの本数 | 所要（中央値・分） | runner |
|:---|:---|---:|---:|:---|
| Main PR CI → ci.yml（`workflow_call`） | check | 1 | 13.7 | ubuntu |
| 〃 | quint (specs) | 1 | 7.9 | ubuntu |
| 〃 | quint (fixtures) | 1 | 5.9 | ubuntu |
| 〃 | quint (mbt) | 1 | 4.5 | ubuntu |
| 〃 | no-std-reentry・kernel-no-std・id-allocator・embedded-link-check・fsm-timer-scan-coverage・condition-one-coverage・execution-host-link-check (ubuntu-latest) | 7 | 0.4〜1.4（計 6.6） | ubuntu |
| 〃 | execution-host-link-check (macos-15) | 1 | 1.4 | macos |
| 〃 | windows | 1 | 1.1 | windows |
| 〃 | cargo-mutants・bug-pr-mbt | 0（毎回 skipped） | ― | ― |
| Main PR CI | Fraktor CI Gate（必須） | 1 | 0.1 | ubuntu |
| Quint Verify | Detect Quint Changes・Quint Verify Gate（必須） | 2 | 0.1 | ubuntu |
| 〃 | Quint Verify (PR)（`.qnt` などを変えたときだけ） | 0〜1 | 0.3〜6.5 | ubuntu |
| Security（の担当分） | Trivy (vulnerabilities)・Trivy (secrets) | 2 | 0.2 | ubuntu |
| Bug PR MBT（の担当分） | Bug PR MBT evidence | 1 | 0.1 | ubuntu |
| Review Thread Resolution | refresh（Check unresolved comments を PR の head に書く） | 1 | 0.1 | ubuntu |

push 1回で約20〜21ジョブ、約43スロット×分。Main PR CI が 14 ジョブ・約41スロット×分で、その中で check が約1/3、quint の3部が約44%、windows と macos は合わせて約6%を占める。

このほか、レビューの投稿（`pull_request_review`）で RTR が1ジョブずつ走る。直近4.2時間で 162 run、うち 41 本はジョブを作らずに終わった。

### merge_group（`checks_requested`）

| workflow | ジョブ | 本数 |
|:---|:---|---:|
| Main PR CI | 上の ci.yml の13ジョブ＋Fraktor CI Gate（PR と同じ。quint (specs) は中央値 9.7 分） | 14 |
| Quint Verify | Detect・Gate、`.qnt` を変えたときは Quint Verify (PR)（中央値 6.5 分） | 2〜3 |
| Review Thread Resolution | Resolve queued PR・評価・Publish merge group status | 3 |
| Bug PR MBT | evidence | 1 |
| Security | 走らない | 0 |

merge_group 1回で約20〜21ジョブ、約42〜49スロット×分。今もう全部のジョブが merge_group で走っている。

### main への push（キューのマージの後）

ci.yml の `push: main` が13ジョブ、Security が2ジョブ走る。merge_group の head の SHA がそのまま main の SHA になる（例：pr-1427 の merge group の head `a7cf9ae` が main の `a7cf9ae`）。だから、この run は merge_group で検査済みのコミットをもう一度検査している。ただし、main の ref に cache を保存するのはこの run だけである。`GET /actions/caches` の100件では、`refs/heads/main` に26件、`gh-readonly-queue/main/pr-*` と `refs/pull/N/merge` にもそれぞれ数件ある。GitHub の文書では、PR の ref とキューの ref に保存した cache はほかの ref から読めず、どちらも base の main の cache は読める。だから、この run は PR と merge_group のための cache を温める役を持つ（読み出しの可否は文書によるもので、手元では試していない）。

### 1時間あたりの起動

| 窓 | PR の push（Main PR CI の pull_request の run） | merge_group | main の push |
|:---|---:|---:|---:|
| 直近4.2時間 | 約16.8本／時（うち取り消し12本） | 約7.4本／時 | 約3.4本／時 |
| 12-04 00:00Z からの約50時間 | 約11本／時 | 約6本／時 | ― |

ジョブの本数では、直近4.2時間で PR 側が約340本／時、merge_group 側が約150本／時、main の push が約50本／時になる。PR 側が merge_group 側の約2倍の runner を使っている。

### 待ち時間（ジョブの `created_at` から `started_at` まで、直近の標本）

| runner | 本数 | 中央値（分） | p90（分） |
|:---|---:|---:|---:|
| ubuntu | 554 | 6.5 | 19.0 |
| windows-latest | 43 | 1.0 | 5.9 |
| macos-15 | 43 | 0.7 | 4.1 |

同じ run の中で同時に作られたジョブでも、windows と macos はほとんど待たず、ubuntu だけが待っている。

### 同時に走っていたジョブの数（実測）

2026-12-05 23:15Z〜2026-12-06 00:45Z の90分を30秒ごとに切り、走っていたジョブを数えた（22:30Z 以降に作られた run のジョブ 1019本から。それより前の run のジョブは入っていないので、実際の数はこれ以上）。

- 全 runner の合計：最大20、18〜20本の時間が37%。
- ubuntu：最大20、中央値12、p90 19。windows：最大4、macos：最大3（どちらも中央値0）。

上限は約20本（Free の org の同時ジョブ数）で、混む時間はそこに張り付いている。タスクの前提の「6〜7本」とは合わない。6〜7は run の数か別の時間帯の観測かもしれない。どちらの場合でも、案の比べ方（PR 側のスロット×分をどれだけ減らすか）は変わらない。windows と macos も合計20の枠を使うが、push 1回あたり約2.5スロット×分で、全体の約6%にとどまる。

### 求めている量と枠（概算）

直近4.2時間の率で、1時間に求めるスロット×分を出す。枠は 20本 × 60分 = 1200。

| | PR の push | merge_group | main の push | 合計 | 枠に対して |
|:---|---:|---:|---:|---:|---:|
| 今 | 16.8 × 43 ≒ 722 | 7.4 × 45 ≒ 333 | 3.4 × 40 ≒ 136 | 約1191 | 約99% |
| 案1 | 16.8 × 29 ≒ 491 | 333 | 136 | 約960 | 約80% |
| 案2 | 16.8 × 35 ≒ 588 | 333 | 136 | 約1057 | 約88% |
| 案3 | 16.8 × 22 ≒ 373 | 333 | 136 | 約842 | 約70% |

取り消された run も満額で数えているので、今の値は多めに出ている。runner の起動と後始末の時間は入っていないので、その分は少なめに出ている。それでも、今は枠をほぼ使い切っていて、上の待ち時間（ubuntu の p90 19分）と合う。PR 側を減らすと枠に空きができ、merge_group のジョブが待たずに始まる時間が増える（推測。GitHub は待ちの順を公開していない）。

### 失敗の内訳（約55時間）

- PR の run の失敗 71本のうち、61本は check が落ちていた。windows の `cargo clippy` の失敗 9本は、どれも check の失敗と同じ run だった。check が通って quint だけが落ちたのは 6本で、どれも 12-03 の分割前の `quint-connect MBT`（今の mbt の部）だった。link-check だけが落ちたのは2本（macos 1本、ubuntu の checkout 1本）。macos の link-check が取り消されて Gate が落ちたのが2本。
- merge_group の run の失敗 47本のうち、check を含むのが21本（うち5本は 12-05 19:32Z ごろに全ジョブが落ちた束）、quint だけが9本、macos の link-check の取り消し（5分の時間切れ、当時は `macos-latest`）だけが16本（12-04 15:03Z〜20:30Z）だった。
- quint の9本（12-03 18:55Z〜19:24Z）は、`crates/fraktor-actor/specs/function_ref.qnt` の型検査の失敗（`QNT000`、`QNT200`、run 47179290179 のログ）だった。9本続けて落ちているので、キューに並んだ PR の組み合わせで壊れたとみている（推測）。組み合わせの失敗は PR の段ではもともと見つけられない。
- 直近4.2時間の merge_group の失敗7本は、base と head をたどると3つの根（pr-1368 からの2本、pr-1329 からの4本、pr-1316 の1本）に分かれる。根1つあたり、外れた PR のほかに後ろの組が平均約1.3本作り直された。上の quint の9本のように、1つの根で8本ほど作り直されることもある。

## 必須の3件が何に依っているか

ブランチ保護の必須チェックは `Check unresolved comments`・`Fraktor CI Gate`・`Quint Verify Gate`（`strict: false`）。ruleset「main merge queue」は `ALLGREEN`、`max_entries_to_build: 5`、`max_entries_to_merge: 5`、SQUASH。

| 必須チェック | 出すジョブ | PR の push で成功を求める | merge_group で成功を求める | 何に依るか |
|:---|:---|:---|:---|:---|
| Fraktor CI Gate | main-pr-ci.yml の `gate` | はい（キューに入る条件） | はい | `needs.ci.result == success` と `needs.ci.outputs.check-result == success`。後者は check ジョブの `syn checker` ステップの結果。`ci.result` は呼んだ ci.yml の全ジョブの結果で、`if` で skipped になったジョブは失敗に数えない |
| Quint Verify Gate | quint-verify.yml の `gate` | はい | はい | `changes` の成功と、`quint-verify-pr` が success か skipped |
| Check unresolved comments | review-thread-resolution.yml。PR では `refresh`（`j5ik2o/ci` の再利用 workflow）が status を書く。merge_group では `merge-group-status` が head に status を書く | はい | はい | PR のレビューのスレッドと要約の状態 |

skipped のジョブが Gate を落とさないことは、今の run で確かめられる。ci.yml の `cargo-mutants` と `bug-pr-mbt` は、PR と merge_group のどの run でも skipped で、それでも Fraktor CI Gate は success になっている（例：run 47592171298、47591232262）。

## 案

3つの案は、どれも次を守る。

- 必須の3件の名前と、成功を求めるイベント（PR の push と merge_group）を変えない。`main-pr-ci.yml` の `gate`、`quint-verify.yml`、`review-thread-resolution.yml` には触れない。
- check ジョブは PR と merge_group の両方に残す。Fraktor CI Gate の `check-result` が check ジョブから出るためである。
- 寄せたジョブは、merge_group と main の push では今と同じく必ず走る。`strict: false` なので、PR の段の緑は古い base の上の結果である。main に入る前の最後の検査は今も merge_group であり、寄せても変わらない。
- 飛ばす条件は「base が main の PR」に限る。ci.yml は main 以外へ向けた PR（`pull_request: branches-ignore: [main]`）でも走る。そこはマージキューを通らないので、今のまま全部を走らせる。式は `!(github.event_name == 'pull_request' && github.base_ref == 'main')`。`workflow_call` で呼ばれた ci.yml の中でも `github.event_name` と `github.base_ref` は呼び元の PR のものになる。
- `workflow_dispatch` の `jobs=<ジョブ名>` は今のまま使える。PR の段で寄せたジョブを確かめたいときは、ブランチ CI でそのジョブだけを流せる。
- security.yml と bug-pr-mbt.yml は変えない（の担当分）。

### 案1：quint (specs) と quint (fixtures) を PR の push から外す

ci.yml の `quint` の matrix のうち `specs` と `fixtures` を、base が main の PR では走らせない。matrix の `include` の中で `if` は書けないので、`quint` ジョブを2つに分ける（Rust を作らない specs・fixtures と、Rust を作る mbt）か、各ステップの `if` に条件を足してジョブを空で成功させる。前者のほうが runner を取らない。分けるときは、mbt の側のジョブ ID を `quint` のまま残す。`ledger/mbt-replays` の登録と `scripts/mbt_test_selection.py --job quint` がジョブ名 `quint` を名指ししているためである。`workflow_dispatch` の `jobs` の選択肢にも新しいジョブ名を足す。

- Pekko 互換：`.github/workflows` だけの変更で、crates のコードと試験は変えない。既定の振る舞いは原典と同じままで、利用者から見て何も変わらない。

- 必須の3件：変わらない。Fraktor CI Gate は skipped を失敗に数えず、check ジョブは残る。
- 守り：specs と fixtures は merge_group と main の push で毎回走る。この2部が読むのは `.qnt`、fixture の JSON、`scripts/` のスクリプトだけで、Rust のソースは読まない（`scripts/quint-check-specs.sh` は `crates/*/specs/*.qnt`、`scripts/*_traces.py` などは `SPEC` と `FIXTURE` の2つのパスだけを開く）。だから、Rust だけを変えた PR がこの2部で落ちるのは、seed による反例か、ほかの PR との組み合わせのときだけである。PR の段で見つけていた「仕様の型の誤り・`run` の失敗・不変条件の反例」と「fixture が仕様と食い違う」が、キューに入ってから見つかるようになる。
- 実績：12-04 00:00Z 以降の PR の run 442本で、check が通ったのに quint の specs か fixtures だけが落ちた run は 0本だった（統計の目安として、上限はおよそ 3/442 ≒ 0.7%）。12-03 の分割前の `quint` ジョブの PR での失敗 6本は、どれも `quint-connect MBT`（今の mbt の部）だった。merge_group で specs が落ちた 9本（12-03 18:55〜19:24Z、`function_ref.qnt` の型検査の失敗）は、PR の組み合わせによるものとみている（推測。もとの PR の run は窓の外で読んでいない）。
- seed：quint は seed を固定せず、回数を重ねて広く探す設計である（docs/design/quint-in-ci.md の「seed：乱数のままにする」）。specs を走らせる回数は、PR＋merge_group＋main の push の約27本／時から、merge_group＋main の push の約11本／時へ減る（直近4.2時間の率）。まれな反例が初めて出る場所は、PR の run から、無関係な PR の merge_group の run に移る。どちらでも無関係な PR が落ちる点は同じで、違いは、merge_group ではキューから外れて後ろの組が作り直されることである。
- 見積もり（push 1回）：Main PR CI は 14 → 12 ジョブ、ubuntu のスロット×分は約38.7 → 約24.9（−36%）。全体では約20〜21 → 約18〜19 ジョブ。
- 見積もり（merge_group 1回）：変わらない（14ジョブ）。PR 側が軽くなる分、merge_group のジョブの待ちが短くなる（推測）。
- 手戻り：実績どおり 0本なら、キューから外れる回数は増えない。上限の 0.7% で見ても、キューに入る PR 約6本／時に対して約0.04回／時（1日に約1回）。1回外れると、その PR の作り直しと、後ろの組の作り直し（直近4.2時間の実績で平均約1.3組、12-03 の束では8組ほど）が起きる。

### 案2：quint (specs)・quint (fixtures) を、関係のファイルを変えた PR だけで走らせる

quint-verify.yml の `changes` と同じ形の検出ジョブを ci.yml に足す。base が main の PR では、`crates/*/specs/**`・`crates/*/tests/*.json`（fixture）・`scripts/quint*`・`scripts/*_traces.py`・`scripts/*_fixtures.py`・`scripts/*_sections.py`・`scripts/*_mutants.py`・`package.json`・`package-lock.json`・ci.yml を変えたときだけ specs と fixtures を走らせる。merge_group・main の push・main 以外へ向けた PR では、検出の結果を見ずに常に走らせる。

- Pekko 互換：案1 と同じ（workflow だけの変更で、既定の振る舞いは原典と同じ）。
- 必須の3件：変わらない（案1 と同じ理由）。検出ジョブが落ちたときに Gate が落ちるよう、検出ジョブも ci.yml の中に置く。
- 守り：仕様や fixture を変えた PR では、今と同じく PR の段で見つかる。パスの一覧が古くなって見落としても、merge_group で必ず走るので main には入らない。
- 見積もり（push 1回）：直近60本の PR のうち、上のパスを変えたのは 25本（42%）。Main PR CI は 14 → 平均約13.8 ジョブ（検出の +1、specs と fixtures の −2 × 58%）。ジョブの本数はほとんど減らず、減るのは ubuntu のスロット×分で、約38.7 → 約30.8（−21%）。
- 見積もり（merge_group 1回）：検出ジョブの +1（約0.1分）。
- 手戻り：案1 より小さい。仕様を変えない PR で specs が落ちるのは、seed による反例か、ほかの PR との組み合わせによるもので、どちらも今すでに merge_group で見つかっている。
- 保守：パスの一覧を手で持つ。新しい fixture のスクリプトを足すたびに一覧の見直しが要る。

### 案3：quint の3部・windows・macos を PR の push から外す（参考。勧めない）

タスクの例のとおり、quint の3部と windows と execution-host-link-check (macos-15) を base が main の PR では走らせない。

- Pekko 互換：案1 と同じ（workflow だけの変更で、既定の振る舞いは原典と同じ）。
- 必須の3件：変わらない（案1 と同じ理由）。
- 見積もり（push 1回）：Main PR CI は 14 → 9 ジョブ。ubuntu のスロット×分は約38.7 → 約20.4（−47%）。windows と macos の約2.5スロット×分も減るが、push 1回の約43スロット×分の約6%にとどまる。
- 守り：quint (mbt) は Rust のコードと仕様の再生を見る。バグ修正の PR は MBT を足す決まりなので、mbt の部が落ちる PR は出やすい。12-03 の分割前の PR では `quint-connect MBT` が 6本落ちた（55時間の PR の run の約1.2%）。12-04 以降は 0本だった。windows の PR での失敗 9本（どれも `cargo clippy`）は、どれも check の失敗と同じ run で起きていて、windows だけが落ちた run は 0本だった。macos の link-check だけが落ちた run は 1本（12-05 04:01Z）あった。なお、macos の link-check は merge_group の失敗の最大の出どころ（16本、時間切れ）で、PR から外してもキューでの露出は変わらない。
- 手戻り：mbt が 12-03 の率に戻ると、キューから外れる回数は約0.07回／時（1日に約1.7回）増え、そのたびに後ろの組が作り直される。windows と macos を外す得は小さく、外す理由は薄い。

## 勧める案

案1 を勧める。ubuntu の詰まりに効くのは quint の specs と fixtures で、PR の段でそこだけが落ちた実績は 12-04 以降 0本だからである。PR の段で仕様の誤りを早く知りたいなら、案2 にする（減り方は案1 の約6割）。windows と macos は push 1回の約6%しか使っておらず、macos だけが落ちた実績も1本あるので、寄せない。

採るなら、次を同じ PR で確かめる。

- 変更の PR の CI で、寄せたジョブが skipped になり、Fraktor CI Gate が success になること。同じ PR の merge_group の run で、寄せたジョブが走ること。
- Gate のステップは変えないので、寄せたジョブが落ちたときに Gate が落ちることは、今の Gate の判定（`needs.ci.result` が failure なら exit 1）がそのまま担う。新しい負の対照は要らない。
- 変更後1日の、PR の push と merge_group のジョブの待ちの中央値と p90、キューから外れた回数。

## 別に検討してよいこと

- main の push の CI（約3.4本／時 × 13ジョブ）は、merge_group で検査済みの同じコミットを再び検査している。cache を温める役があるので丸ごとは外せない。cache を保存しない quint の specs と fixtures だけを main の push で飛ばせば、1マージあたり2ジョブ減る。ただし quint の評価器の `actions/cache` は main で温まるので、外すなら評価器の cache の扱いも見直す。cache の当たり外れは測っていない。
- Security と Bug PR MBT の削減は の担当分で、ここでは数えていない が入れば、push 1回あたりのジョブはさらに最大3本減る。
- 55時間の merge_group の失敗 47本のうち16本は、macos の link-check の時間切れ（12-04 15:03Z〜20:30Z、当時の `macos-latest`）だった。`macos-15` に変えた後は、この窓では起きていない。再び起きるなら、この案とは別に、キューから外れる回数を減らす手として扱う。
