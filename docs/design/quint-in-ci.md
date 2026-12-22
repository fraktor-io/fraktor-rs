# 設計：CI で Quint 仕様を検査する（Issue legacy-214）

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

Issue legacy-214 の設計メモである。
「小さな修正」の扱い（設計は数行、状態遷移の変更ではないので Quint の新規モデルは無し）。

## 何を足すか

| ファイル | 変更 |
|:---|:---|
| `package.json` / `package-lock.json` | `@informalsystems/quint` を `0.35.0` に固定して devDependencies へ足す（`npm ci` で再現） |
| `.github/workflows/ci.yml` | `quint` ジョブを足す。`check` とは別ジョブで並行に走らせる |
| `scripts/quint-check-specs.sh` | 仕様を検査する本体。ジョブはこれを呼ぶだけ。手元でもリポジトリ直下で `bash scripts/quint-check-specs.sh` で同じものが流れる |
| `docs/design/quint-in-ci.md` | この文書 |

スクリプトは、次を `crates/*/specs/*.qnt` のそれぞれに流す。

1. `quint typecheck`（型・未定義名の検査）
2. `quint parse` の IR から main モジュールの `run` の名前を取り、決まりを確かめる（下の「`run` の決まり」）
3. `quint test`（名前が `Test` で終わる `run` の `expect` / `fail`）。通った件数が `run` の数と同じであることも確かめる
4. `quint run --invariant=invariant --max-steps=20 --max-samples=10000`（短い模擬。どの仕様にも流す）。
   どのトレースも 1 手も進まなかったとき（`Trace length statistics: max=1`）は落とす

1 本が落ちても残りの仕様は流し、最後に落ちた仕様を `::error file=…::` で並べて非ゼロで終える。

### `run` の決まり

`quint test` は `--match` が無いと、名前が `Test` で終わる定義だけを流す（0.32.0 の
`cliHelpers.js` の `isMatchingTest`）。名前が `Test` で終わらない `run` は、期待が壊れていても
黙って外れ、必須チェックが通っていた（設計の独立レビューの F1。`rejectedStaysAtHead` に改名して
期待を壊した写しで、前の版は exit 0）。`--match='.*'` は `run` 以外の定義まで流して落ちるので使えない。

そこで、`crates/*/specs/*.qnt` の仕様は次を守る決まりにし、スクリプトが確かめる。

- main モジュールに `run` が 1 本以上ある（無ければ落とす。`run` が無いと `quint test` は 0 件で exit 0 になる）
- どの `run` も名前が `Test` で終わる（終わらないものがあれば、その名前を出して落とす）
- 名前が `Test` で終わる定義は、`run` にだけ使う（`val` や `def` の名前を `Test` で終えると、`quint test` がそれも流してしまい、件数の突き合わせか評価器のエラーで落ちる）

`run` の名前は、正規表現で探さず `quint parse` の IR（`qualifier == "run"`）から取る。
main モジュールは quint と同じく「ファイルの唯一のモジュール、無ければファイル名と同じ名前のモジュール」とする。
IR には import 先のモジュールも入るので、ファイル名と違う名前の 1 モジュールが別ファイルを import して
いる仕様は見分けられない。その場合は推測せず落とす（`cannot tell the main module`）。
さらに `quint test` の `N passing` が `run` の数と違えば落とすので、quint の選び方が想定と
ずれても黙っては通らない。

`crates/*/specs/*.qnt` の仕様は、どれも `invariant` という名前の不変条件を定義する決まりにする。
`run` を飛ばす判定は置かない。名前が無い仕様は `quint run` が `Name 'invariant' not found` で
落ちる。前の版は `val invariant =` を正規表現で探し、無ければ飛ばしていたが、`val invariant: bool =`
のように型を書くと見落とし、反例があっても必須チェックが通っていた（PR legacy-216 の Devin の指摘）。
Quint の名前解決（import、main モジュールの決め方）を手で真似ると同じ種類の見落としが残るので、
判定をやめて、無ければ落ちる側に倒した。不変条件の無い仕様を置く必要が出たら、そのときにジョブを直す。
`init` や `step` を持たない補助のモジュールを `specs/` に置いた場合も、そのファイルは落ちる。
`run` が 0 本なら `defines no run; every spec needs at least one` で落ちる。名前が `Test` で終わる
`run` を 1 本持ち、名前と件数の検査を通った補助のモジュールなら、`init` が無いので `quint run` の
段で `Name 'init' not found` で落ちる。
置く必要が出たら、そのときにジョブを直す。

### 1 手も進まない仕様

どの初期状態からも `step` が一度も起きない仕様では、`quint run` は不変条件を初期状態でしか見ずに
通る（レビューの F2。`step` の前提を満たせなくした写しで `max=1`、exit 0）。`run` の段の出力の
`Trace length statistics: max=N` を読み、N が 1 以下なら落とす。この行が出なければ（quint の版を
上げて出力が変わったとき）も落とす。今の 3 本の max は 9、21、11。

### seed：乱数のままにする

`quint test` も `quint run` も seed を渡さず、毎回ちがう乱数で流す。同じコミットでも、まれにしか
出ない違反は、ある回だけ出ることがある。固定しないのは、回を重ねるほど広く探せるからで、出た違反は
必ず本物の反例である（乱数で偽の違反は出ない）。違反が出たら、ログの
`Use --seed=0x… --backend=rust to reproduce.` の seed で同じ反例が出る（レビューで実測）。
関係の無い PR で初めて出たときは、その seed と反例を付けて issue を立て、仕様か実装を直す。
`docs/design/specs/` の重い仕様（1 回 50 秒ほど）は seed を固定する方針で、
legacy-213 で扱う。

対象は glob で毎回見つけるので、新しい crate に `specs/*.qnt` が増えてもジョブは書き換えない。
1 本も見つからなければ `::error::` で落とす（glob が壊れて黙って通るのを防ぐ）。

対象は `crates/*/specs/` の直下にある `*.qnt` だけである。副ディレクトリ（`crates/x/specs/sub/`）、
`crates/x/y/specs/`、大文字の拡張子 `.QNT` は対象外で、黙って外れる。

スクリプト `scripts/quint-check-specs.sh` は、`jq` を使う。`ubuntu-latest` と macOS には、
はじめから入っている。

### `tools/` の仕様の `run`

上のスクリプトは `crates/` の仕様だけを見る。`tools/` の仕様は Quint Verify が `init`・`step`・不変条件を
検査するが、`run` は流さない。このため、#2279 を数えた時点（`05a0a9861`）で、79 仕様の `run` 205 本のうち
161 本がどこでも実行されていなかった。いまは `tools/xtask/src/bin/quint-tool-runs.rs` が、もとから流れていた
44 本も含めて `tools/` の `run` を実行する。いまの本数は、この段のログの最後の行に出る。

- `tools/` の `*.qnt` をすべて見つける。PR では、中身・import・登録が変わった仕様だけを `select_specs`（#2228）で選ぶ。
  ほかに型を検査する段が無いので、移動やコメントだけの変更でも選ぶ。
  quint の版・パッチ・評価器か、この道具自身が変わった PR と、PR 以外のイベントでは全仕様を見る
- `quint parse` の IR から、ファイルのどのモジュールの `run` も名前で集める。`quint test --main=<モジュール>` の JSON の
  `passed`・`failed` と名前で突き合わせ、実行されなかった `run`（名前が `Test` で終わらないものを含む）があれば落とす
- `run` が 1 本も無い仕様は落とす。例外の一覧は置かない
- 不変条件の模擬はしない（Quint Verify が見る）

`quint (mbt 2/3)` の 1 段として、PR と `main` の定期の run の両方で流れる。判定は `quint-tool-runs-domain` にある。

### 仕様の行数の上限

`tools/xtask/src/bin/quint-spec-bounds.rs` が、追跡中の `*.qnt` を 1 本ずつ見て、600 行を超えたら落とす（#2222）。
import した仕様の行は足さない。

- 導入した時点で超えていた 63 本は `quint-verify/oversized-specs.lock` に載せた。上限は、行数を 50 の倍数へ切り上げた値。
  上限の中でも、変更前より 1 行でも増えたら落とす。`main` の実行では比べる相手が無いので、上限だけを見る。
  50 行以上の余りができたら、上限を下げるか行を消すまで落ちる。行の追加と引き上げはできない。改名した仕様は新しい仕様として扱う
- 変更前から超えていて一覧に無い仕様は、PR とマージキューでは、増えていなければ警告にとどめる。1 行でも増えたら落とす。
  `main` の実行では比べる相手が無いので落とし、超える前と超えた後の commit を表示する
- 比べる相手は、PR では `HEAD^1`（既定の checkout が作るマージコミットの 1 つ目の親）、マージキューでは `MBT_BASE_SHA`（前に並んだ変更を取り込んだ状態）
- 一覧の仕様を短くする変更で、仕様を追加すると落ちる。分けた後の深さ・`run`・負の試験が減っていないかを、まだ比べられないため。
  一覧の仕様の行を既存の仕様へ移す変更は、この規則では見つからない（#2222 の次の変更で比べる）
- 同じ名前の `.qnt` は 2 つ置けない。一覧と変更前の仕様を、名前で突き合わせるため。復帰文字（CR）を含む仕様も落とす
- `scripts/quint_spec_bounds_at_base.sh` が、変更前の commit の検査でも同じ仕様を見る。上限と仕様を同じ変更で緩められない。
  仕様も一覧も変わっていなければ飛ばす。この検査が読むのは仕様と一覧だけで、変更前どうしを比べることになるため

`fast-gates` の中で毎回流れる。行を長くして行数を減らす変更は、この検査では分からない。

#### 一覧の仕様を `quint-connect` へ移すとき

移行では、最後に動いた action を記録する変数などで仕様の行が増える。一覧の仕様は 1 行も増やせないので、増えた分を同じ PR で減らす。

- 減らし方の例：変わらない変数を書き直す行（`x' = x`）を、変数の組ごとに 1 つの action にまとめて、各 action から呼ぶ。
  `crates/stream/kernel/specs/stream_ref_source_stage.qnt` の `keepDefects` がこの形である
- 減らしてはいけないもの：状態の変数、不変条件、`run` の数、`max_steps`、壊した仕様の数
- 複数の行を 1 行につなげるだけの変更で、行数を合わせない
- これで補えない仕様があっても、行の追加、上限の引き上げ、例外はしない。PR を出す前に、リポジトリの所有者に相談する

## 必須のチェックに入れるか：入れる

`ci.yml` に足したジョブは、`main-pr-ci.yml` の `Fraktor CI Gate` が `needs.ci.result` で
見るため、追加の配線なしで必須チェックの対象になる（必須チェックは `Fraktor CI Gate` の 1 本）。

入れる理由は、仕様そのものが壊れても（型の誤り、`run` の期待の誤り、不変条件の反例）気づけない
状態を解消するためである。必須にしないと、落ちていてもマージできる。

このジョブが見るのは仕様だけで、Rust の実装と仕様の突き合わせはしない。実装が仕様の性質を守るかは、
仕様の名前を書いた Rust の性質テスト（例：`test_kit_value_test.rs` の `receive_while.qnt` の性質）が
見る。Rust 側だけが変わったときに気づけるかは、それらのテスト次第である。実測で 3 本あわせて
スクリプト全体が約 10 秒（ローカル）、CI のジョブ全体が約 20 秒で、`check` ジョブ（約 5 分）と並行に
終わるので、必須にしても待ち時間は増えない。npm レジストリに届かないときは
落ちるが、`check` ジョブの `npm ci` と同じ依存であり、新しい種類の risk ではない。

## Rust 評価器の取得

quint 0.32.0 の既定の評価器（Rust、`v0.6.0`）は npm の包みに入っておらず、初めて使うときに
`~/.quint/rust-evaluator-v0.6.0/` へ取得される。取得は認証なしの
`https://api.github.com/repos/informalsystems/quint/releases` の 1 ページ目（30 件）から探す。
新しいランナーでは毎回この API を呼ぶため、レート制限（認証なしは IP ごとに 1 時間 60 回）で落ちうる。
さらに、2026-11-26 の時点で `evaluator/v0.6.0` は 1 ページ目の 8 件目で、リリースがあと 23 件
増えると 1 ページ目から外れ、`Release v0.6.0 not found` で毎回落ちるようになる。

そこで、ジョブは次のようにする。

- 評価器の版は、入った quint の `QUINT_EVALUATOR_VERSION` から読む（lockfile と自動で揃う）
- `actions/cache` で `~/.quint/rust-evaluator-<版>/` を残す（鍵は OS、CPU、版、実行ファイルの digest）
- キャッシュが無いときは、ジョブのトークンで `gh release download` して置く（API の一時的な失敗に備えて3回まで試す。
  merge_group の run はほかの merge_group のキャッシュを読めず、main の run は X64 なので、ARM64 では毎回ここを通る）。quint は実行ファイルが
  あれば取得しないので、API を呼ばない（空の HOME で流して、`Fetching Rust evaluator` が出ないことを確認）
- リリースの資産は差し替えられる（`evaluator/v0.6.0` は `isImmutable: false`）。そこで、版ごとに
  tar.gz と実行ファイルの sha256 を `ci.yml` に固定し、取得した tar.gz は展開の前に、実行ファイルは
  キャッシュから戻したときも含めて毎回、`sha256sum -c` で確かめる。quint を上げて評価器の版が
  変わると、digest が無いので落ちる。そのときは新しい版の digest を足す
- 資産は Linux の X64 なら `x86_64-unknown-linux-gnu`、ARM64 なら `aarch64-unknown-linux-gnu` を取り、
  digest も CPU ごとに固定する。それ以外のランナーでは最初の段で落とす。ARM64 は、マージキューの
  `quint` の各 part（`quint (mbt)` は legacy-1571 から）と `Run CI / check` を Mac mini のセルフホストのランナー（legacy-1469、仕組みは fraktor-io/actions-runner）で
  動かすため。両方の digest を置くので、ランナーが落ちたときは `runs-on` の式を `ubuntu-latest` に
  戻すだけで動く

`check` ジョブに足さず別ジョブにしたのは、Rust のビルドキャッシュを待たずに並行で終わり、
落ちたときにどちらが原因か名前で分かるため。

## tar を 8 に寄せるための Quint への当て布

`tar@7` には HIGH の指摘が18件あり、修正は `tar@8.0.0` と `8.0.2` にしかない。ところが、
`@informalsystems/quint@0.35.0` と `aislop@0.22.2` は、どちらも `tar@^7` を要求する（どちらも
2026-12-04 の時点の最新でも同じ。上流の issue は quint-co/quint#2110）。そこで、次の2つを入れる。

- `package.json` の `overrides` で、`tar` を `^8.0.2` に寄せる。
- `patches/@informalsystems+quint+0.35.0.patch` を、`postinstall` の `patch-package` で当てる。
  Quint の `dist/src/download.js` の `downloadAndUnpack` は、取得した archive を
  `pipeline(fs.createReadStream(archive), tar.extract({ cwd, strict: true }))` で展開する。`tar@8` の
  `extract` は stream ではなく Promise を返すので、ここが
  `The "streams" argument must be specified` で落ちる。当て布はこの1行だけを
  `await tar.extract({ file: archive, cwd, strict: true })` に変える。取得、sha256 の照合、一時ディレクトリの
  扱いは変えない。この形は `tar@7` でも動く。

当て布が要るのは、repo の `node_modules` の quint が、初めて使うときに archive を取りに行く次の2つである。

- `quint verify`（Apalache の取得）
- `quint verify --backend=veil`（elan の取得）

Rust 評価器の取得はシステムの `tar` コマンドで展開するので、当て布とは関係しない。aislop は `tar` を
import していない。CI の Quint Verify は共有のアクション（`j5ik2o/ci/actions/quint-verify`）が
`npm install -g` で別に Quint を入れて動くので、この lockfile とも当て布とも関係しない。

確かめたこと（2026-12-04、macOS、Node 24、空の HOME と空の `~/.quint`、PATH に elan・lean・グローバルの
quint が無い状態で、repo の版の quint を使う）。

| | 当て布なし（`tar@8.1.1`） | 当て布あり（`tar@8.1.1`） |
|---|---|---|
| `quint verify`（Apalache 0.62.4 を初回取得） | `Error unpacking …/apalache.tgz: TypeError [ERR_MISSING_ARGS]: The "streams" argument must be specified` | `[ok] No violation found` |
| `quint verify --backend=veil`（elan v4.2.4 を初回取得し、Lean と Veil をビルド） | `Error unpacking …/elan-aarch64-apple-darwin.tar.gz: TypeError [ERR_MISSING_ARGS]: …` | `[Veil] Explored 56 states.`、`[ok] No violation found` |

当て布なしの同じ Quint 0.35.0 を `tar@7.5.24` で動かすと、`downloadAndUnpack` は成功する。壊れるのは
`overrides` だけを入れたときである。

Quint の版を上げると、当て布のファイル名の版と合わなくなり、`patch-package` が `npm ci` の時点で警告を出す。
当てられないときは、CI では `npm ci` が落ちる。そのときは、
新しい版の `download.js` を見て当て布を作り直すか、上流が `tar@8` に移っていれば外す。`overrides` と当て布は、
Quint と aislop の両方が `tar@>=8.0.2` を要求する版に上げたら外す。

## 守る不変条件

- 版は `package-lock.json` の `quint 0.35.0` だけを使う（`./node_modules/.bin/quint` を直接呼び、
  `npx` のように別版を取りに行く経路を使わない）
- 検査を弱めない：`typecheck` の失敗、`test` の失敗、`run` の不変条件違反は、どれもジョブを
  非ゼロで終わらせる
- 黙って外れる検査を作らない：`quint test` が拾わない `run`、`run` が 0 本、1 手も進まない模擬、
  main モジュールが決められない仕様は、どれも落とす
- 既存の 3 本（`receive_while.qnt`、`test_latch.qnt`、`watch_handle.qnt`）がすべて通る

## 影響と範囲外

- 影響：CI にジョブが 1 つ増える。`npm ci` が quint を入れる分だけ `check` ジョブも数秒伸びる
- 範囲外：`docs/design/specs/` の仕様（`crates/*/specs/` の外）は対象にしない。これらは 1 ファイルに
  複数のモジュール（`fixed`／`buggy`）を持ち、`--main` と `--match` と不変条件の名前（`inv`）を仕様ごとに
  指定しないと検査にならない（`--match` が無い `quint test` は 0 件で exit 0）。負の対照（`buggy` で
  違反が出ること）も要る。glob で一律に流す形に合わないので、
  legacy-213 で扱う。仕様の中身は変えない。
  `quint verify`（Apalache）は入れない（時間と導入の重さが別物）
- 上流・保存済みデータ・公開 API への影響は無し

## 戻し方

`ci.yml` の `quint` ジョブと `package.json` の 1 行を消し、`npm install` で lockfile を作り直す。
`scripts/quint-check-specs.sh` と `docs/design/quint-in-ci.md` を消す。他に依存するものは無い。

## 状態遷移

ワークフローは「仕様を検査する」だけで、モデル化する状態遷移を増やさない。Quint の新規モデルは不要。

## 壊しうる入力（検査そのものに対して）

- 仕様が 0 本（glob の取りこぼし、crate 名の変更）→ 明示的に落とす
- 仕様が別ファイルを import する → 相対 import は取り込む側のファイルを起点に解決されるので、
  どこから `quint` を呼んでも解決する（レビューで実測）
- 仕様が `invariant` を持たない → `quint run` が `Name 'invariant' not found` で落ちる（実測）
- 不変条件に型を書く（`val invariant: bool = …`）→ 判定を置かないので、そのまま `run` が流れる。
  反例を入れた写しで落ちることを実測した
- ファイル名と module 名がずれた仕様 → 0.32.0 は 1 ファイル 1 module ならそのまま
  typecheck・test・run する（`zz_name.qnt` に `module zz_run_break` を置いて実測）。ずれ自体は
  落とさないので、名付けはレビューで見る。今の 3 本は一致している。ずれていて別ファイルを import
  する仕様は、main モジュールを決められないので落とす
- 1 ファイルに複数のモジュールを持ち、どれもファイル名と違う（`docs/design/specs/` の形）→
  `cannot tell the main module` で落とす（`double_linked_list_test.qnt` を写して実測）
- 名前が `Test` で終わらない `run` → その名前を出して落とす（実測）
- `run` が 0 本 → 落とす（実測。`quint test` だけなら 0 件で exit 0）
- `step` が一度も起きない → `max=1` で落とす（実測）
- 手数の上限（20 手）より深くでしか破れない不変条件 → 通る。意図した限界で、深い仕様が増えたら
  その仕様の手数を上げる
