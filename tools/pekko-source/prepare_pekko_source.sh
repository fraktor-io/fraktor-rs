#!/usr/bin/env bash
# 作業ツリー直下に、基準タグの Pekko 原典 pekko/ を用意する。基準タグと commit の正は
# 同じディレクトリの pekko-baseline.env（PEKKO_BASELINE_TAG と PEKKO_BASELINE_COMMIT）。
# TAKT の workflow_config.runtime.prepare から、作業ツリーを cwd にして実行される
# （init と各ステップの前）。stdout は TAKT が KEY=VALUE として読むため、何も出さない。
set -euo pipefail

# TAKT は親の環境をそのまま渡すため、git hook から起動されると GIT_DIR などで
# repo の場所が差し替えられ、pekko/ ではなく呼び出し元の repo を照合してしまう。
# repo の場所を指す変数だけを消す。GIT_CONFIG* と GIT_ALLOW_PROTOCOL は設定の
# 受け渡しに使うため残す。
unset GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_OBJECT_DIRECTORY GIT_DIR GIT_WORK_TREE \
  GIT_IMPLICIT_WORK_TREE GIT_GRAFT_FILE GIT_INDEX_FILE GIT_NO_REPLACE_OBJECTS \
  GIT_REPLACE_REF_BASE GIT_PREFIX GIT_SHALLOW_FILE GIT_COMMON_DIR GIT_NAMESPACE
# replace ref で別の commit に見せかけられないようにする。
export GIT_NO_REPLACE_OBJECTS=1
# CDPATH があると cd が移動先を stdout に出し、$(cd ... && pwd) の値が壊れる。
unset CDPATH

# TAKT の runtime.prepare サンドボックスは XDG_CONFIG_HOME を作業ツリー内の空ディレクトリへ
# 向ける。run 用 opencode サーバは provider 定義を利用者設定から解決するため、graft しないと
# モデル解決が「Model unavailable」で失敗する。利用者設定（opencode.json / opencode.jsonc）が
# 存在し、サンドボックス側の同名ファイルが無いか既に symlink のときだけ graft する
# （冪等、stdout へは出さない）。両方存在するときも両方 graft し、優先規則は OpenCode 本体の
# 解決に委ねて利用者環境と同じ扱いにする。graft は file 単位のため、利用者設定内の相対
# {file:...} 参照は graft 後はサンドボックス側のディレクトリ基準で解決される（この環境の
# 利用者設定に {file:...} 参照が無いことは 2026-11-13 に確認済み）。
oc_sb_dir="${XDG_CONFIG_HOME:-$PWD/.fraktor-state/runtime/config}/opencode"
for oc_name in opencode.json opencode.jsonc; do
  oc_user_cfg="${HOME:-}/.config/opencode/$oc_name"
  oc_sb_cfg="$oc_sb_dir/$oc_name"
  # 同一ファイルを指すときは graft しない（非サンドボックス実行で自己参照 symlink を作らない）。
  if [ "$oc_user_cfg" = "$oc_sb_cfg" ]; then
    continue
  fi
  if [ -f "$oc_user_cfg" ] && { [ ! -e "$oc_sb_cfg" ] || [ -L "$oc_sb_cfg" ]; }; then
    # 既に同じ利用者設定への symlink なら作り直さない。
    if [ -L "$oc_sb_cfg" ] && [ "$(readlink "$oc_sb_cfg")" = "$oc_user_cfg" ]; then
      continue
    fi
    mkdir -p "$oc_sb_dir"
    ln -sfn "$oc_user_cfg" "$oc_sb_cfg"
  fi
done

# 基準の読み込み。cwd ではなくスクリプトの置き場所から引く（TAKT は作業ツリーを cwd にする）。
baseline_file="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/pekko-baseline.env"
# shellcheck source=pekko-baseline.env
. "$baseline_file"
if [ -z "${PEKKO_BASELINE_TAG:-}" ] || [ -z "${PEKKO_BASELINE_COMMIT:-}" ]; then
  echo "$baseline_file: PEKKO_BASELINE_TAG and PEKKO_BASELINE_COMMIT are required" >&2
  exit 1
fi

target="$PWD/pekko"
local_repo="${PEKKO_SOURCE_LOCAL_REPO:-}"
upstream_url="${PEKKO_SOURCE_UPSTREAM_URL:-https://github.com/apache/pekko}"
expected="${PEKKO_SOURCE_EXPECTED_COMMIT:-$PEKKO_BASELINE_COMMIT}"
tag="$PEKKO_BASELINE_TAG"

# verify_green の aislop ゲートは node_modules の aislop を使う。run の各ステップの前に
# node_modules を用意するため、aislop の実行物が無いか、package-lock.json / package.json
# より古いときだけ npm ci を実行する（冪等）。stdout は TAKT が KEY=VALUE として
# 読むので、npm の出力は stderr に回す。node_modules を使わない呼び出し側は
# PEKKO_SOURCE_SKIP_NPM=1 で省く（原典の用意は変わらない）。
prepare_node_modules() {
  if [ "${PEKKO_SOURCE_SKIP_NPM:-}" = 1 ]; then
    return 0
  fi
  if [ ! -f "$PWD/package-lock.json" ]; then
    return 0
  fi
  if [ -x "$PWD/node_modules/.bin/aislop" ] \
     && [ -z "$(find "$PWD/package-lock.json" "$PWD/package.json" -newer "$PWD/node_modules/.bin/aislop" 2>/dev/null)" ]; then
    return 0
  fi
  npm ci --no-audit --no-fund 1>&2
}

prepare_node_modules

# 原典に手が加わっていないかを調べる（追跡ファイルの変更、無視されない未追跡ファイル、
# assume-unchanged / skip-worktree の印）。利用者の変更は消さずに報告する。
# 終了コード: 0 変更なし、1 変更あり（stdout に先頭 5 件）、2 git の検査自体が失敗した。
# 呼び出し側は if や || の中で使うので set -e が効かない。git の失敗は自分で拾う
# （拾わないと、壊れた index で status が失敗しても「変更なし」と判定してしまう）。
inspect_source() {
  local changes listing hidden
  changes=$(git -C "$target" status --porcelain=v1 --untracked-files=all --ignore-submodules=none) || return 2
  listing=$(git -C "$target" ls-files -v) || return 2
  hidden=$(printf '%s\n' "$listing" | grep -E '^[a-zS] ' || true)
  if [ -n "$changes" ] || [ -n "$hidden" ]; then
    printf '%s\n%s\n' "$changes" "$hidden" | grep -v '^$' | head -5
    return 1
  fi
  return 0
}

prepare() {
  rm -rf "$target"
  if [ -n "$local_repo" ] && [ -d "$local_repo" ] && git -C "$local_repo" rev-parse --git-dir >/dev/null 2>&1; then
    if git clone --branch "$tag" "$local_repo" "$target" >&2; then
      return 0
    fi
    rm -rf "$target"
  fi
  local attempts="${PEKKO_SOURCE_CLONE_ATTEMPTS:-3}"
  local sleep_base="${PEKKO_SOURCE_CLONE_RETRY_SLEEP:-5}"
  local attempt
  for (( attempt = 1; attempt <= attempts; attempt++ )); do
    rm -rf "$target"
    if git clone --depth 1 --branch "$tag" "$upstream_url" "$target" >&2; then
      return 0
    fi
    rm -rf "$target"
    echo "pekko/: upstream clone attempt $attempt/$attempts failed" >&2
    if [ "$attempt" -eq "$attempts" ]; then
      return 1
    fi
    sleep $((attempt * sleep_base))
  done
}

if [ -e "$target" ] || [ -L "$target" ]; then
  # 作業ツリー自体が git repo なので、空の pekko/ で rev-parse HEAD を実行すると
  # 外側の HEAD が返る。pekko/ 自身が git の toplevel であることを先に確かめる。
  if [ -d "$target" ] && toplevel=$(git -C "$target" rev-parse --show-toplevel 2>/dev/null) \
     && [ "$(cd "$toplevel" && pwd -P)" = "$(cd "$target" && pwd -P)" ] \
     && head=$(git -C "$target" rev-parse --verify HEAD^{commit} 2>/dev/null); then
    if [ "$head" = "$expected" ]; then
      inspected=0
      changes=$(inspect_source) || inspected=$?
      case "$inspected" in
        0) exit 0 ;;
        1)
          echo "pekko/: local changes on top of $tag; not removing them. Restore an unmodified checkout:" >&2
          echo "$changes" >&2
          ;;
        *)
          echo "pekko/: git could not inspect the checkout (broken index or repository?); not removing it" >&2
          ;;
      esac
      exit 1
    fi
    echo "pekko/: HEAD is $head, expected $expected; not removing it" >&2
    exit 1
  fi
  echo "pekko/ is incomplete; rebuilding" >&2
  prepare
else
  prepare
fi

head=$(git -C "$target" rev-parse --verify HEAD^{commit})
if [ "$head" != "$expected" ]; then
  echo "pekko/: HEAD is $head, expected $expected" >&2
  # ここへ来る clone はこの実行で prepare が作ったものだけ。残すと、原典を直して
  # 再実行しても既存 repo として拒否され、自動準備に戻れなくなる。
  rm -rf "$target"
  exit 1
fi
