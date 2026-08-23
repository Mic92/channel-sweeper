#!/usr/bin/env bash
# Evaluate the release jobsets of the active nixpkgs branches and write
# one outpath list per branch, ready for channel-sweeper eval-jobsets
# --import. Run this on a machine with 64+ GB RAM.
set -euo pipefail

out_dir=outpaths
workers=4
repo=https://github.com/NixOS/nixpkgs.git
branches=()

usage() {
  echo "usage: $0 [--out-dir DIR] [--workers N] [--branch BRANCH]..." >&2
  echo "Without --branch, active branches are discovered from git." >&2
  exit 1
}

while [[ $# -gt 0 ]]; do
  case $1 in
    --out-dir) out_dir=$2; shift 2 ;;
    --workers) workers=$2; shift 2 ;;
    --branch) branches+=("$2"); shift 2 ;;
    *) usage ;;
  esac
done

discover_branches() {
  # channel branches hold the last Hydra-green revision of each jobset
  branches=(nixos-unstable nixos-unstable-small nixpkgs-unstable)
  # the two newest stable releases are supported
  while read -r version; do
    branches+=("nixos-$version" "nixos-$version-small")
  done < <(git ls-remote --heads "$repo" 'nixos-2[0-9].[0-9][0-9]' |
    sed 's|.*refs/heads/nixos-||' | sort -V | tail -2)
}

entry_point() {
  case $1 in
    nixpkgs-unstable) echo pkgs/top-level/release.nix ;;
    *-small) echo nixos/release-small.nix ;;
    *) echo nixos/release-combined.nix ;;
  esac
}

[[ ${#branches[@]} -gt 0 ]] || discover_branches
echo "branches: ${branches[*]}" >&2
mkdir -p "$out_dir"
workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT
git clone --depth 1 --no-single-branch --filter=blob:none "$repo" "$workdir/nixpkgs"

for branch in "${branches[@]}"; do
  git -C "$workdir/nixpkgs" fetch --depth 1 origin "$branch"
  git -C "$workdir/nixpkgs" checkout -q FETCH_HEAD
  entry=$(entry_point "$branch")
  echo "evaluating $branch ($entry)" >&2
  # supportedSystems defaults in each branch mirror the Hydra jobset config
  nix-eval-jobs \
    --workers "$workers" \
    --no-instantiate \
    --force-recurse \
    --gc-roots-dir "$workdir/gcroots" \
    "$workdir/nixpkgs/$entry" |
    jq -r 'select(.error == null) | .outputs[]?' |
    sort -u | zstd -q -19 >"$out_dir/$branch.txt.zst"
  echo "$branch: $(zstdcat "$out_dir/$branch.txt.zst" | wc -l) outpaths" >&2
done

echo "import with:" >&2
for branch in "${branches[@]}"; do
  echo "  channel-sweeper eval-jobsets --import $out_dir/$branch.txt.zst --name $branch" >&2
done
