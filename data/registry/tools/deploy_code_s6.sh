#!/bin/bash
# Copy the COMMITTED code outside data/ to server6, where job pods mount it read-only as the repo root. Master copy: git. plan:P20
#   deploy_code_s6.sh          deploy HEAD      deploy_code_s6.sh --check   exit 1 if what is deployed differs from HEAD
# Everything is staged and verified on server6 before the first live file is replaced (temp + rename), so a failure before that
# point leaves the old copy as it was. Jobs mount data/, .cache and .env over the empty stubs made here.
set -euo pipefail
REPO=/mnt/nas/data/code/forks/mcp_polygon; MNT=${DC_MNT:-/mnt/server6_nvme_c}; DEST=${DC_DEST:-$MNT/massive-code}
SPEC=(. ':(exclude)data' ':(exclude).claude' ':(exclude).github')
die() { echo "deploy_code_s6: FAILED: $*" >&2; exit 1; }
trap 'echo "deploy_code_s6: FAILED at line $LINENO" >&2' ERR
cd "$REPO"
[ "${DC_TEST:-}" = 1 ] || timeout 10 findmnt -nt nfs,nfs4 "$MNT" >/dev/null || die "$MNT is not mounted; old copy untouched"
timeout 10 test -d "$DEST" || die "$DEST not reachable on server6; old copy untouched"
sha=$(git rev-parse --short HEAD)
want() { git ls-tree -r HEAD -- | awk -F'\t' '{split($1,a," "); print a[3] "\t" $2}' | grep -vP '\t(data|\.claude|\.github)/' | LC_ALL=C sort -t$'\t' -k2; }
have() { (cd "$1" && cut -f2 | tr '\n' '\0' | xargs -0 git --git-dir="$REPO/.git" hash-object --no-filters -- ); }
if [ "${1:-}" = --check ]; then
  want > /tmp/dc_want.$$; trap 'rm -f /tmp/dc_want.$$' EXIT
  h=$(have "$DEST" < /tmp/dc_want.$$ 2>/dev/null || true)
  [ "$h" = "$(cut -f1 /tmp/dc_want.$$)" ] && { echo "deployed code matches $sha"; exit 0; }
  die "server6 copy ($(cat "$DEST/.deployed_sha" 2>/dev/null || echo none)) differs from HEAD $sha; run deploy_code_s6.sh"
fi
git diff --quiet HEAD -- "${SPEC[@]}" || die "uncommitted changes outside data/: $(git diff --name-only HEAD -- "${SPEC[@]}" | tr '\n' ' '); commit first, old copy untouched"
exec 9>"$DEST/.lock"; flock -n 9 || die "another deploy is running"
ST=$DEST/.stage; rm -rf "$ST"; mkdir "$ST"
want > "$DEST/.files.new"
git archive HEAD -- "${SPEC[@]}" | timeout 120 tar -x -C "$ST"
[ "$(have "$ST" < "$DEST/.files.new")" = "$(cut -f1 "$DEST/.files.new")" ] || die "staged files do not match git; old copy untouched"
n=0
while IFS=$'\t' read -r _ f; do
  if ! cmp -s "$ST/$f" "$DEST/$f"; then mkdir -p "$DEST/$(dirname "$f")"; mv -f "$ST/$f" "$DEST/$f"; n=$((n+1)); fi
done < "$DEST/.files.new"
d=0
if [ -e "$DEST/.files" ]; then while IFS= read -r f; do rm -f -- "${DEST:?}/$f"; d=$((d+1)); done < <(LC_ALL=C comm -23 <(cut -f2 "$DEST/.files" | LC_ALL=C sort) <(cut -f2 "$DEST/.files.new" | LC_ALL=C sort)); fi
mkdir -p "$DEST/data" "$DEST/.cache"; [ -e "$DEST/.env" ] || : > "$DEST/.env"
mv -f "$DEST/.files.new" "$DEST/.files"; rm -rf "$ST"; echo "$sha" > "$DEST/.deployed_sha"
echo "deploy_code_s6: $sha live, $(wc -l < "$DEST/.files") files, $n changed, $d removed"
