#!/bin/bash
# Copy the COMMITTED code outside data/ to server6, where job pods mount it read-only as the repo root. Master copy: git. plan:P20
#   deploy_code_s6.sh          deploy HEAD      deploy_code_s6.sh --check   exit 1 if what is deployed differs from HEAD
# Also the files git tracks under data/registry (12-19, system 55ec0853): each commit goes to its own folder
# massive-state/jobdata/.rel2/<sha>/registry and jobdata/registry is a symlink swapped by rename, so a job sees one commit, never a mix.
# .rel2/<sha>/refdata -> ../../refdata, so a builder's  builders/../../refdata  still reaches the refdata mount.
# Jobs moved off the NAS mount jobdata as data/ (cron_gen.py DATA_S6). ⚠️ A job runs the code of the last deploy, not of HEAD:
# after committing a builder, run this script (the post-commit hook says so when they differ).
# Everything is staged and verified on server6 before the first live file is replaced (temp + rename), so a failure before that
# point leaves the old copy as it was. Jobs mount data/, .cache and .env over the empty stubs made here.
set -euo pipefail
REPO=/mnt/nas/data/code/forks/mcp_polygon; MNT=${DC_MNT:-/mnt/server6_nvme_c}; DEST=${DC_DEST:-$MNT/massive-code}
JD=${DC_JD:-$MNT/massive-state/jobdata}; KEEP=5
SPEC=(. ':(exclude)data' ':(exclude).claude' ':(exclude).github')
die() { echo "deploy_code_s6: FAILED: $*" >&2; exit 1; }
trap 'echo "deploy_code_s6: FAILED at line $LINENO" >&2' ERR
cd "$REPO"
# git sets GIT_DIR for a hook, so from a linked worktree every git call below would read that worktree's HEAD (12-28): read this checkout only
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_PREFIX
[ "${DC_TEST:-}" = 1 ] || [ "$(git rev-parse --abbrev-ref HEAD)" = master ] || die "$REPO is not on master; old copy untouched"
[ "${DC_TEST:-}" = 1 ] || timeout 10 findmnt -nt nfs,nfs4 "$MNT" >/dev/null || die "$MNT is not mounted; old copy untouched"
timeout 10 test -d "$DEST" || die "$DEST not reachable on server6; old copy untouched"
sha=$(git rev-parse --short HEAD)
want() { git ls-tree -r HEAD -- | awk -F'\t' '{split($1,a," "); print a[3] "\t" $2}' | grep -vP '\t(data|\.claude|\.github)/' | LC_ALL=C sort -t$'\t' -k2; }
have() { (cd "$1" && cut -f2 | tr '\n' '\0' | xargs -0 git --git-dir="$REPO/.git" hash-object --no-filters -- ); }
if [ "${1:-}" = --check ]; then
  want > /tmp/dc_want.$$; trap 'rm -f /tmp/dc_want.$$' EXIT
  h=$(have "$DEST" < /tmp/dc_want.$$ 2>/dev/null || true)
  rs=$(readlink "$JD/registry" 2>/dev/null || echo none)
  [ "$h" = "$(cut -f1 /tmp/dc_want.$$)" ] && [ "$rs" = ".rel2/$(git rev-parse HEAD)/registry" ] && { echo "deployed code and data/registry match $sha"; exit 0; }
  [ "$h" = "$(cut -f1 /tmp/dc_want.$$)" ] && die "data/registry on server6 is $rs, HEAD is $sha; run deploy_code_s6.sh"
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
# data/registry: new folder per commit, verified, then the symlink swapped by rename; old folders kept for running jobs (last $KEEP).
full=$(git rev-parse HEAD); mkdir -p "$JD/.rel2" "$JD/refdata"
if [ ! -d "$JD/.rel2/$full" ]; then
  RT="$JD/.rel2/.stage-$full"; rm -rf "$RT"; mkdir -p "$RT/registry"; ln -s ../../refdata "$RT/refdata"; RS="$RT/registry"
  git archive HEAD -- data/registry | timeout 300 tar -x -C "$RS" --strip-components=2
  git ls-tree -r HEAD -- data/registry | awk -F'\t' '$1 ~ /^100/ {split($1,a," "); print a[3] "\t" substr($2,15)}' | LC_ALL=C sort -t$'\t' -k2 > "$RS/.files"
  [ "$(cd "$RS" && cut -f2 .files | tr '\n' '\0' | xargs -0 git --git-dir="$REPO/.git" hash-object --no-filters --)" = "$(cut -f1 "$RS/.files")" ] \
    || die "data/registry stage does not match git; jobs still on $(readlink "$JD/registry" 2>/dev/null)"
  mv -T "$RT" "$JD/.rel2/$full"
fi
ln -sfn ".rel2/$full/registry" "$JD/.registry.new"; mv -T "$JD/.registry.new" "$JD/registry"
ls -1t "$JD/.rel2" | grep -v '^\.stage-' | tail -n +$((KEEP+1)) | while read -r old; do [ "$old" = "$full" ] || rm -rf -- "${JD:?}/.rel2/$old"; done
echo "deploy_code_s6: data/registry $sha live for jobs ($(wc -l < "$JD/.rel2/$full/registry/.files") files). Jobs keep running $sha until the next deploy."
