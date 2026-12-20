# SRS・EARS・Gherkin のリバースとトレーサビリティの検証機（legacy-1826、試行：death_watch）

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

`docs/design/verification-chain.md`の鎖「SRS と EARS → Gherkin → Quint → MBT」のうち、上流の SRS・EARS・Gherkin はリポジトリに無かった。この設計では、それを既存の Quint の仕様と原典 Apache Pekko v2.0.0 からさかのぼって起こす。起こしたものを ID で双方向にたどれるように結び、結びが切れたら検証機（`tools/requirements-trace/`）が落とす。

試行の領域は `death_watch`。1 領域で形と手間を測ってから広げる。

## 1. 置き場と ID

`.qnt` ごとに `specs/requirements/<domain>/` を 1 つ持つ。領域の名前は `.qnt` の名前と同じにする。

| ファイル | 中身 | 書くのは |
|---|---|---|
| `srs.yaml` | SRS の要求（`SRS-<CODE>-NNN`）。`000` が最上位の「Pekko v2.0.0 と観察できる振る舞いが同じ」 | 人（リバースの下書き） |
| `ears.yaml` | EARS の要求（`EARS-<CODE>-NNN`）。親の SRS と定型を持つ | 人 |
| `scenarios.feature` | Gherkin のシナリオ（`@SCN-<CODE>-NNN`）。タグで EARS と状態を持つ | 人 |
| `links.yaml` | シナリオと負の対照から Quint・MBT・Rust の試験・原典への結び、原典のケースの結び、GAP | 人 |
| `pekko-snapshot.json` | 参照している原典のファイルの行数と Spec のケースの一覧 | `requirements_trace.py snapshot`（生成物） |

全体で共有するのは 2 つだけ。`specs/requirements/ears-patterns.yaml`（EARS の定型の表）と `specs/requirements/trace-exclusions.yaml`（一度きりの除外。無ければ空）である。

複数の PR が 1 つの大きな表に行を足す形にしない（legacy-1710・legacy-1416 の学び）。領域が違えば PR は衝突しない。1 項目 1 ファイルの案は、1 領域で 30〜50 ファイルになり俯瞰できないので採らなかった。

ID には領域の略称（`domain_code`）を入れ、全体の採番表は置かない。`domain_code` の重複は全体の検査（毎日の定時）が見る。

シナリオから EARS への結びは `scenarios.feature` のタグだけに書き、`links.yaml` には重ねて書かない。2 か所に書くと食い違いの検査が要るからである。

## 2. 書く言語と EARS の定型

`#775` の英語統一移行では、`specs/requirements/ears-patterns.yaml` の `default_dialect` と `dialects` で許可する方言をデータ駆動で管理する。移行期間（W01〜W26）は `ja`（`# language: ja`：`機能`・`シナリオ`・`前提`・`もし`・`ならば`・`かつ`）と `en`（`# language: en`：`Feature`・`Scenario`・`Given`・`When`・`Then`・`And`）の両方を受け入れ、最終波（W27）で `ja` を表から外して `en` のみに収束させる。ID・タグ・`.qnt` の名前・パスは ASCII にする。

各領域の `scenarios.feature` は先頭に明示の `# language: <dialect>` を置かなければならない。検証機は明示ヘッダが無いファイル、表に無い方言、重複 ID や方言定義の欠落がある表を Fail-Closed で落とす。EARS の照合は領域が宣言した方言の regex 集合だけを使い、失敗しても別言語へフォールバックしない。履歴コミット（`default_dialect` / `dialects` の無い旧形式の表）は `ja` のみとして読む。

EARS の定型は `ears-patterns.yaml` の表（データ）で持ち、5 つの固有 ID を維持する。検証機は、各 EARS の文が宣言した定型の regex だけに合い、ほかの定型には合わないことを確かめる。

| id | 日本語定型（`ja`） | 英語定型（`en`） |
|---|---|---|
| `ubiquitous` | `<主語>は、常に<応答>なければならない。` | `The <subject> shall <response>.` |
| `event_driven` | `<契機>とき、<主語>は<応答>なければならない。` | `When <event>, the <subject> shall <response>.` |
| `state_driven` | `<状態>の間、<主語>は<応答>なければならない。` | `While <state>, the <subject> shall <response>.` |
| `unwanted` | `もし<条件>場合、<主語>は<応答>なければならない。` | `If <condition>, then the <subject> shall <response>.` |
| `optional`（仮） | `<機能>が有効な場合、<主語>は<応答>なければならない。` | `Where <feature> is enabled, the <subject> shall <response>.` |

日本語では語尾を「なければならない。」にそろえ、1 文に句点は 1 つだけ、`もし` で始まる文は `unwanted` だけに合う。英語では 5 つの語頭（`The `・`When `・`While `・`If `・`Where `）を互いに素にし、`shall <response>.` を必須としつつ、ドット区切り識別子（`debug.lifecycle`・`Source.future` など）や否定・時間・個数の表現を許容する。`optional` は `provisional: true` を維持する。

| 観点 | 日本語（移行前・`ja`） | 英語（移行先・`en`、`#775`） |
|---|---|---|
| 読む人 | 日本語の設計文書と照合しやすい | 国際的なコントリビュータがそのまま読める（英語優先方針に一致） |
| 機械の検査 | 語頭と語尾を固定して regex で検査する | 互いに素な 5 語頭と `shall` で厳密に 1 定型へ照合する |
| Gherkin | 公式の `# language: ja` | 明示の `# language: en`（ヘッダ省略は不許可） |
| 原典との照合 | 原典の試験名・型名はコードの表記のまま残す | 原典の文言・用語と直接対応させやすい |

## 3. 結び（`links.yaml`）

- `quint`：対象の `.qnt`、不変条件の根（`invariant` の `and { ... }`）、遷移の根（`step` の `any { ... }`）、要求に結ばない模型の補助（`model_internal`）。
- `pekko`：原典のタグと commit。
- `ledger.nodes`：この領域が全部のケースを受け持つ台帳（`ledger/nodes.yaml`）のノードの id。台帳を 2 つに割らない（オーナー 2026-12-07）。原典のケースは (台帳のノードの id, ケースの名前) で名指しし、requirements の側で別の名前に書き直さない。台帳のノードは原典のファイルのパスを id に持ち、ケースの数（`cases.total`）と、オーナーが承認して外したケース（`cases.excluded`）を持つ。ケースの一覧そのものは原典から読む（スナップショットの `cases`）。
- `scenarios`：シナリオごとの `quint_runs`（または `quint_excluded_reason`）、`quint_invariants`、`quint_actions`、`mbt_replays`（または `mbt_excluded_reason`）、`rust_tests`（`<path>.rs::<関数名>`）、`pekko_sources`（`<path>:<行>-<行>`）。
- `negative_control_runs`：壊した版（`FaultMode`）で不変条件が破れる run。Gherkin のシナリオにはせず、ここで EARS に直接結び、破れる不変条件（`breaks`）を持つ（運用決定 1）。Gherkin に残すのは受け入れの具体例、つまり正の例と、EARS の「望ましくない振る舞い」の例だけにして、人が読む量を減らす。Quint の run は、シナリオか `negative_control_runs` のどちらかから必ずたどれる。
- `source_cases`：原典のケースごとの結び（`node` と `case`）。`scenarios`（EARS へ）、`gaps`（issue で追う結べない理由。`scenarios` を持たないケースでは穴に数える。数え方は 4 節）、`other_domain`、`excluded`（理由と承認の場所。`approval` に `ledger/nodes.yaml` と書けば同じケースの `cases.excluded` の `approved_by` つきの行が、`docs/pekko-differences.md` と書けばそのケースの名前を書いた行が要る。場所の名前だけでは通さない）のどれかを持つ。台帳の `cases.excluded` にあるケースは、ここに書かなくても外した行として数える。外してよいのは、オーナーが承認した除外（Java・Scala 固有で、目的を Rust で達成しているもの）と承認済みの環境の違いだけである。
- `other_domain`：別の `.qnt` に分かれた振る舞い。`domain`・`spec`・`reason` を持つ（運用決定 2）。その領域の `specs/requirements/<domain>/` がまだ無ければ「置き場待ち」として通し、検査の出力に一覧で出す。
- `public_contracts`：公開 API から観測する性質。契約 ID と同じ ID を[公開 API 台帳](../verification/public-api-coverage.tsv)と[証拠プロファイル](../verification/public-api-evidence.json)で使う。プロファイルの `scope` が観測値と順序を、`quint` と `mbt` が検証を示す。契約の行には `pekko_sources` を置く。原典との差異があれば `difference` で差異記録を指し、`approval` に承認状況を書く。原典ケースの `other_domain.contract` からも契約を引ける。
- `implementation_properties`：内部で守る性質。`rule` に性質、`quint` に宣言の参照、`contract` に対応する契約 ID を置く。公開契約と実装仕様の追加で原典ケースの移植件数は増えない。
- `gaps`：今の仕様で結べない理由。追跡の issue（`#N`）を必ず持つ。原典のケースから指すか、`ears_ids` でその EARS を破る負の対照が無いことを示す（4 節の `ears-negative-control`）。

`MBT` の再生の名前は `mbt-replays/*.json` の `test` が正なので、`links.yaml` には再生の登録のパスだけを書く。検証機は、その登録の `spec` が対象の `.qnt` であることと、結んだ run が `excluded_runs` に無いことを見る。1 つのシナリオに再生される run と再生されない run が並ぶとき（`SCN-DW-003`）は、再生されない run の名前を `mbt_excluded_reason` に書けば通る。

### StashBuffer の公開観測と対照

[公開 API の証拠プロファイル](../verification/public-api-evidence.json)の `mbt` が下表の登録を指す。各再生は、実際の typed ActorSystem に起動したアクターへメッセージを送り、受信時の `ActorContext` で Quint のトレースを走らせる。

| 契約・再生登録 | 再生試験 | Rust の内部手順を変えた正例と実測 |
|---|---|---|
| [stash-buffer-fifo](../../mbt-replays/stash-buffer-fifo.json) | `stash_buffer_replays_fifo` | `take_head` の `pop_front()` を `remove(0)` に替えた。1 件の取り出しで 1 を配送して [2, 3] が残り、続く取り出しで 2、3 の順に配送して空になった。試験は exit 0。 |
| [stash-buffer-overflow](../../mbt-replays/stash-buffer-overflow.json) | `stash_buffer_replays_overflow_and_preservation` | `try_stash` の `len == capacity` を `capacity.saturating_sub(len) == 0` に替えた。4 の格納は拒否され、[1, 2, 3] が残り、続く取り出しで 1、2、3 の順に配送して空になった。試験は exit 0。 |

対照を再現するには、別の作業ツリーの `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` に表の置換を一つずつ適用する。各置換で `heavy-queue run -- cargo test -p fraktor-testkit-typed --test stash_buffer_mbt_test <再生試験> -- --exact` を実行する。

## 4. 検証機の規則

`tools/requirements-trace/requirements_trace.py`。規則は領域を読んで指摘（規則、領域、鍵）を返す。

| 規則 | 落とすもの | legacy-1826 の受け入れ条件 |
|---|---|---|
| `ears-pattern` | EARS の文が宣言した定型だけに合うのでない | (a) |
| `gherkin-syntax` | Gherkin を公式の parser（`gherkin-official`）で読めない、明示の `# language:` が無い、または `ears-patterns.yaml` が許可する方言でない | (b) |
| `scenario-tags` | シナリオに `@SCN-*` が 1 つでない、`@EARS-*` が無いか存在しない、`@status:*` が 1 つでない | (b) |
| `srs-parent`・`ears-parent`・`id` | 親の無い EARS・SRS、最上位が 1 つでない、ID が領域の形でない | (c) |
| `ears-scenario` | シナリオの無い EARS | (c) |
| `scenario-links`・`scenario-quint` | feature と links のシナリオが 1:1 でない、Quint にも「Quint 対象外（理由）」にも結ばれないシナリオ | (c) |
| `quint-untraced` | `.qnt` の run・不変条件の項・`step` の action のうち、どのシナリオにも負の対照にも結ばれないもの（意図の無い振る舞い） | (d) |
| `quint-symbol`・`negative-control` | 名指しした run・不変条件・action が `.qnt` に無い、`quint.spec` が `scripts/quint-check-specs.sh` の流す `crates/*/specs/*.qnt` の外にある、負の対照に `breaks` や EARS が無い | (e) |
| `rust-test`・`mbt` | Rust の試験の関数が無い、再生の登録が無いか別の仕様、結んだ run を再生が外している | (e) |
| `pekko-ref` | 原典の `file:line` がスナップショットに無いか行の範囲の外 | (e) |
| `source-case` | 台帳のノードのケースが EARS にも外した行にも GAP にもほかの領域にも結ばれていない、名前が原典に無い、外した行に承認の記録が無い | 原典からの向き |
| `ledger` | 受け持つノードが台帳に無い、台帳のケースの数が原典と違う | 台帳 |
| `ears-negative-control` | EARS に、それを破る負の対照の run も、`ears_ids` で指す GAP も無い | 不変条件の強さ（案 A） |
| `gap` | GAP に issue が無い、どのケースからも `ears_ids` からも指されない | GAP |
| `other-domain` | ほかの領域への結びに理由か `.qnt` が無い | 運用決定 2 |
| `public-contract` | 原典の根拠、同じ ID の公開 API・証拠プロファイル、対応する実装仕様、差異記録・承認状況の欠落。StashBuffer は公開 API 台帳から逆引きし、台帳が指す契約の欠落も検出する | legacy-2581 |
| `implementation-property` | 対応する契約 ID、内部で守る性質、Quint 宣言の欠落 | legacy-2581 |
| `review` | 状態が 2 つのどれでもない、`reviewed` なのに `reviewed_by`・`reviewed_at` が空、`reviewed` の後に中身が変わった | 状態 |
| `internal` | 規則が想定外の形の入力で例外を出した（検査全体と日次の issue の更新を止めず、指摘にする） | 検証機 |

(f)「シナリオに結んだ run が `quint test` で通らない」は、検証機では走らせない。必須の Fraktor CI Gate の `quint (specs)`（`scripts/quint-check-specs.sh`）が、すべての `.qnt` の run を `quint test` で流し、merge group では必ず走る。検証機は結んだ run が `.qnt` に実在することだけを見る（`quint-symbol`）。同じ run を 2 度流す費用を払わずに、(f) を既存の必須の検査に任せる。

### 原典からの向き

リバースは Quint から起こすので、「Quint から要求にさかのぼれない」は作った時点で 0 件になる。漏れは原典からの向きで見つかる。`ledger.nodes` に挙げた台帳のノード（death_watch では `DeathWatchSpec.scala` と `UidClashTest.scala`）のケースを、スナップショットから全部挙げる。そのどれもが、シナリオ（EARS）か、承認つきの外した行か、GAP（issue つき）か、ほかの領域に結ばれていることを検査する。

この結びは、全領域の「Quint の網羅の台帳」の土台になる。対象は、原典 v2.0.0 の試験と文書が約束する振る舞いの全部で、状態や順序に関わらないものも含む。検証機は領域ごとに、原典のケースの数、結べた数、外した数、ほかの領域に任せた数、穴の数を出す（`check --all` と `render`）。数え方は、ケースごとに次の順で最初に当たったものである。`scenarios` を持てば結べた（同じケースに `gaps` があっても結べたに数え、穴には数えない）。台帳の `cases.excluded` にあるか `excluded` を持てば外した。`other_domain` を持てばほかの領域。どれでもなければ穴（`gaps` だけを持つケースと、どこにも結ばれていないケース。後者は `source-case` の指摘にもなる）。結べたかどうかは結びの有無だけで決め、シナリオの先の Quint の run の中身は見ない（run の実在は `quint-symbol`、要求の強さは `ears-negative-control` が見る）。移植済みの数え方に「Quint に書かれている」を加えるかは、数が見えてからオーナーが決める。今は数えるだけにする。台帳にまだ文書のノードは無いので、文書が約束する振る舞いは、台帳に行ができたときに同じ形で結ぶ。

結びがあるだけでは、不変条件が弱い漏れは見つからない（8 節の Fail First）。そこで、EARS ごとに、その要求を破る負の対照の run を求める（案 A、`ears-negative-control`）。結べなければ、`ears_ids` でその EARS を指す GAP（issue つき）にする。オーナーの決まり「bug を .qnt に持ち込み不変条件が破れるか確かめる」を、要求ごとの構造で持つ形である。

単位を原典のケースでなく EARS にしたのは、1 つのケースが複数の要求を確かめるからである（運用担当 2026-12-07）。`DeathWatchSpec.scala:134` は「停止したら各監視者へ必ず届く」と「1 回まで」の 2 つを確かめる。ケースを単位にすると、「1 回まで」を破る `doubleDwnTest` があるだけで通り、「必ず届く」の漏れが隠れた。そのため EARS も 1 文 1 要求に分ける。death_watch では、`EARS-DW-006` を「すべての監視者へ送る」「1 回まで」（`EARS-DW-015`）「受け取るまで届ける」（`EARS-DW-017`）に、`EARS-DW-003` を「解除の後に届く知らせから通知を作らない」と「既に積まれた通知を捨てる」（`EARS-DW-016`）に分けた。1 つの EARS が 2 つの bug を抱えると、1 本の負の対照で 2 件とも隠れるからである。どの負の対照がその EARS を破るのかは人の判断で、reviewed に切り替えるときに見る。

## 5. 状態と reviewed への切り替え

リバースで起こしたものは推測を含む。全部 `reverse-draft` で始め、承認済みの要求として扱わない。

- `reverse-draft`：Quint と原典から起こした初期の状態。
- `reviewed`：人が原典 Pekko v2.0.0 と照合し、粒度・観察できること・根拠を認めた状態。

`reviewed` に切り替えるのは、オーナーか、オーナーが指名した人だけである。エージェントは切り替えない。切り替える人は次を見る。原典の `file:line` が v2.0.0 の実物で意図と合うか（v1.7.1 の行の混入が無いか）。EARS が内部の都合でなく外から観察できる振る舞いを述べているか。EARS に結んだ負の対照が本当にその要求を破るか。漏れが GAP か別の領域として残っているか。

記録は項目に `status: reviewed`、`reviewed_by`（GitHub の ID）、`reviewed_at`（日付か PR）、`reviewed_hash` を書く。シナリオは `@status:reviewed` のタグにし、記録の 3 つは `links.yaml` の結びに書く。`reviewed_hash` は、状態と記録の欄を除いた中身の SHA-256 の先頭 16 桁で、検証機の `review` の指摘が今の値を出す。`reviewed` の後に中身を変えるとハッシュが合わなくなって落ちるので、`reverse-draft` に戻して見直しを受ける。

## 6. CI の形（キューで落ちる形にしない）

検証機のどの検査も必須にしない。必須にするかは、1 日分の報告を照合してからオーナーに確認する。必須の検査の名前・workflow の名前・ruleset は変えない。

| 検査 | いつ | 見るもの | 落ちたら |
|---|---|---|---|
| `Requirements trace (changed)`（`.github/workflows/requirements-trace.yml`） | `pull_request`（`specs/requirements/**`・`crates/**`・`mbt-replays/**`・`ledger/nodes.yaml`・検証機を変えたとき）と `merge_group` | base と head の指摘の差。この変更が足した切れ目だけ | その PR の検査が赤 |
| `Requirements trace daily`（`.github/workflows/requirements-trace-daily.yml`） | 毎日 10:00 JST と手動 | 全領域、スナップショットと原典の実物、除外の消し忘れ、閉じた GAP の issue | 題の決まった issue を 1 件だけ起こすか更新する。0 件になれば閉じる |

- **PR ごとの base**。`pull_request` ではテストのマージコミットの第 1 親、`merge_group` ではこの PR の squash のコミットの第 1 親（前に並んだ PR まで入った木）を使う（`ledger/tools/spec_port_gaps_guard.py` の `first_parent`）。base と head の両方に同じ規則を当て、(規則、領域、鍵、文) が head にだけあるものを、この変更が足した切れ目とする。文まで含めるのは、base で指摘のある同じ鍵に、この変更が別の切れ目を足したときに隠さないためである。main にほかの PR が残した切れ目は base にもあるので、関係の無い PR を落とさない。
- **必須でなくても赤は止める**。必須でない検査の赤や取り消しも statusCheckRollup を FAILURE にし、auto-merge がキューに入れないことがある（legacy-1139 の記録）。そのため、関係の無い PR では走らせないか（paths）、緑にする（差だけを見る）。待ちの run は workflow の段の concurrency で畳み、取り消しの check run を残さない。
- **一度きりの除外**。検証機は `specs/requirements/trace-exclusions.yaml` に書いた PR の番号を、`pull_request`（`PR_NUMBER`）と `merge_group`（`head_ref` の `pr-<N>-`）の両方で落とさない。毎日の定時の検査は、その PR が閉じていたら消し忘れとして issue に出す。除外を書くのは決まりの例外なので、書く前に運用担当を通してオーナーに確認する（運用担当 2026-12-07）。この PR では書いていない。legacy-1824（death_watch.qnt に action 1・不変条件 1・run 8 を足した）は、この PR より先に main に入ったので、`links.yaml` はマージの後の main の `.qnt` で作り直した。legacy-1824 の前の版の `links.yaml` を当てると、足された 10 個（action 1・不変条件 1・run 8）がさかのぼれないものとして出た。
- **トレーサビリティの表**は生成物で、リポジトリに置かない。単一領域は `requirements_trace.py render --domain <domain>` で出し、毎日の定時の run では `requirements_trace.py render-all` で各領域の詳細 Markdown 表を `requirements-trace-tables` アーティファクトへ保存し、run の要約にはサイズ上限つきの概況表だけを出す（#2080）。

### 原典の file:line（運用決定 4）

PR ごとの検査はネットワークも原典の checkout も使わない。参照している原典のファイルの行数と Spec のケースを、領域ごとの `pekko-snapshot.json` に持つ。PR ごとの検査はそれと突き合わせる。スナップショットは領域を変える PR が手元の原典から作り（`requirements_trace.py snapshot --pekko <dir>`）、毎日の定時の検査が `tools/pekko-source/prepare_pekko_source.sh` で取った原典と比べる（`verify-snapshot`）。death_watch では 9 ファイル、197 行の JSON である。手元の測定（2026-12-07）では、全体の検査は 0.12 秒、スナップショットの確かめは 0.22 秒だった。原典の取得は毎日の 1 回だけで、PR ごとには払わない。

全ファイルの行数を 1 つの表に持つ案は採らなかった。1 つの表に複数の PR が行を足すことになり、衝突するからである。

## 7. リバースの手順

1. 対象の `.qnt` の `step` の action、`invariant` の項、run（正の証人と負の対照）を全部挙げる。
2. 正の証人の run と不変条件ごとに、受け入れの具体例として Gherkin のシナリオを起こす。負の対照の run は `negative_control_runs` にする。
3. シナリオが確かめている規則を、外から観察できる振る舞いとして EARS の定型に当てはめる。
4. EARS を機能のまとまりごとに SRS に束ね、最上位の `SRS-<CODE>-000` にぶら下げる。
5. 台帳のノード（`ledger.nodes`）のケースを全部挙げ、シナリオと負の対照か、GAP（issue を起こす）か、ほかの領域に結ぶ。
6. `git -C <pekko> show v2.0.0:<path>` で原典の行を確かめ、リポジトリのルートで `uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/requirements_trace.py snapshot --pekko <pekko>` を流してスナップショットを作る。
7. `uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/requirements_trace.py check --all` が 0 件になるまで直す。

手元で Quint を流すときは `heavy-queue` で包む。`quint typecheck`・`test`・`run` は `heavy-queue run -- …`、`quint verify`（Apalache）は `heavy-queue run --exclusive -- quint verify …` で 1 本ずつ流す（オーナー 2026-12-07）。全体の検証は CI に任せる。

## 8. 試行の結果（death_watch）

| 項目 | 件数 |
|---|---:|
| SRS | 7（最上位 1、機能のまとまり 6） |
| EARS | 17（常時 1、事象 12、状態 1、望ましくない振る舞い 3） |
| Gherkin のシナリオ | 15 |
| 負の対照の run | 17 |
| `.qnt` の run／不変条件の項／`step` の action | 28／12／12（さかのぼれないもの 0。legacy-1824 のマージの後の main） |
| 台帳のケース（`DeathWatchSpec` 11、`UidClashTest` 1） | 12（結べた 8、外した 0、ほかの領域 2、穴 2） |
| 受け持たないノードのケースへの結び | 1（`LoggingReceiveSpec` の「log DeathWatch events if requested」を `death_watch_debug` へ） |
| GAP | 6（issue は既存 1：legacy-1916、新規 5：legacy-1835・legacy-1836・legacy-1837・legacy-1840・legacy-1922） |
| 置き場待ちの領域 | 3（`death_pact_supervision`・`death_watch_debug`・`watch_with_registration`） |

EARS ごとの負の対照（案 A）の費用：EARS 17 件のうち 15 件は負の対照の run で埋まった。run は 17 本で、どれも `.qnt` に既にある `FaultMode` の run である（この PR で新しく書いた run は 0）。そのうち 5 本（`EARS-DW-003`・`005`・`006`・`016` に結んだもの）は legacy-1824 が legacy-1789〜legacy-1792 を閉じるときに足した。残りの 2 件は GAP で埋めた（`EARS-DW-017` は legacy-1922、`EARS-DW-012` は legacy-1840）。`EARS-DW-005` は負の対照を持つが、既に通知が積まれた相手への外からの DWN の積み増しを見逃す残りを GAP-DW-013 でも指す。

Neon の下書き（2026-12-07）からは、次を直した。負の対照 12 本を Gherkin から `negative_control_runs` に移した。追跡枠の `SRS-DW-007` を `source_cases` の `other_domain` と GAP に置き換えた。原典の行の範囲のうち、文の途中で切れていた 4 か所（`DeathWatch.scala:100-119`、`ActorRef.scala:643-697`・`665-672`・`705-725`）を、v2.0.0 の実物の関数の範囲に直した。閉じたアクターへの Watch の経路（`Mailboxes.scala:62-63` から `DeadLetterActorRef`）を足した。MBT の試験名は、legacy-931 の分割で古くなったパスを書く代わりに、再生の登録（`mbt-replays/*.json`）を指す形にした。`issue: null` だった GAP 2 件と、ほかの仕様が実は持っていなかった 1 件（`bounded_stash.qnt` は watchWith を持たない）に issue を起こした。

### Fail First

2026-12-07 に手で見つけた death_watch の漏れ 5 件を、検証機が見つけられるかを確かめた。legacy-1824 より前の main の `death_watch.qnt` を使い、GAP の `ears_ids` を外した `links.yaml`（Quint からのリバースだけで分かる結び）に検証機を当てた実測である。

| bug | 原典のケース | 結びがあるかだけ（`source-case`） | ケースごとの負の対照（最初の案） | EARS ごとの負の対照（`ears-negative-control`） |
|---|---|---|---|---|
| legacy-1789 全監視者への通知 | `DeathWatchSpec.scala:153` | 見つけない（SCN-DW-007 に結ばれている） | 見つける | 見つける（`EARS-DW-006`） |
| legacy-1790 unwatch の後の誤通知 | `:168` | 見つけない | 見つける | 見つける（`EARS-DW-003`） |
| legacy-1791 取り消した Terminated の配送 | `:267` | 見つけない | 見つける | 見つける（`EARS-DW-016`） |
| legacy-1792 未監視への外からの DWN | `:256` | 見つけない | 見つける | 見つける（`EARS-DW-005`） |
| legacy-1797 停止したら必ず届く（到達性） | `:134` | 見つけない | 見つけない（`doubleDwnTest` が「1 回まで」を破るので通る） | 見つける（`EARS-DW-017`） |

結びがあるかだけでは 0/5、ケースを単位にした負の対照では 4/5、EARS を単位にすると 5/5 で、指摘 5 件と bug 5 件が 1 対 1 になる。EARS を分ける前は、`EARS-DW-003` が legacy-1790・legacy-1791 を、`EARS-DW-006` が legacy-1789・legacy-1797 を抱えており、指摘は 3 件だった。同じ実行で、どこにも結べない原典のケース 2 件（`:194`・`:304`、legacy-1835・legacy-1837）と、負の対照の無い `EARS-DW-012`も見つかった。

この規則は、負の対照を正しい EARS に結ぶ人の判断に頼る。たとえば `ignoreDwnIfNotWatchingTest`（親の子の解放だけを見る）を `EARS-DW-005` に結べば legacy-1792 は隠れる。そのため、reviewed への切り替えで負の対照の選び方を見る。到達性のように temporal でしか書けない要求は、静止した状態の安全性に言い換えて不変条件にする。それまでは GAP で穴として数える。「Rust の試験に委ねる」という結びの種類は、除外に当たるので足さない（運用担当 2026-12-07）。

## 9. 広げる順

bug の多い領域から広げる。2026-12-07 の Quint の仕様の漏れの一巡で漏れが出た順は、`death_watch`（試行）、`dead_letter_listener`、`receive_timeout`、`stash_buffer`（`bounded_stash`）、`watch_with_registration` である。置き場待ちの 3 領域のうち `watch_with_registration` は legacy-1798 の穴と legacy-1837 を抱えるので、2 番目に置く。1 領域の手間は、下書き（Neon、約 9 分）と、原典との照合・結びの直し（この PR）を合わせて測り、PR の本文に書く。広げるかどうかは、毎日の定時の検査が 1 週間に出す切れ目の数と、PR ごとの検査が実際に止めた PR の数で判断する。
