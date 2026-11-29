#!/usr/bin/env bash

set -euo pipefail

if ! git rev-parse --show-toplevel >/dev/null 2>&1; then
    echo "ERROR: Not inside a Git repository."
    exit 1
fi

ROOT="$(git rev-parse --show-toplevel)"
HEAD_SHA="$(git rev-parse HEAD 2>/dev/null || echo "EMPTY_TREE")"
BRANCH="$(git branch --show-current 2>/dev/null || echo "DETACHED")"

MODE="${1:-auto}"
ARG2="${2:-}"
ARG3="${3:-}"

echo "===== Repository ====="
echo "$ROOT"
echo "===== Current Branch ====="
echo "$BRANCH"
echo "===== Current HEAD ====="
echo "$HEAD_SHA"

# Auto-detect mode if not explicitly specified
if [ "$MODE" = "auto" ]; then
    HAS_STAGED="$(git diff --cached --name-only 2>/dev/null | head -n 1 || true)"
    HAS_UNSTAGED="$(git diff --name-only 2>/dev/null | head -n 1 || true)"
    HAS_UNTRACKED="$(git ls-files --others --exclude-standard 2>/dev/null | head -n 1 || true)"

    if [ -n "$HAS_STAGED" ] || [ -n "$HAS_UNSTAGED" ] || [ -n "$HAS_UNTRACKED" ]; then
        MODE="working-tree"
    else
        echo "===== Review Mode ====="
        echo "AUTO (No uncommitted changes detected. Please specify mode: working-tree, commit, branch, mr, or full-project)"
        echo ""
        echo "Usage:"
        echo "  $0 working-tree               # Review uncommitted changes (staged + unstaged + untracked)"
        echo "  $0 commit <commit-sha>        # Review a specific commit"
        echo "  $0 range <base-sha> <head-sha># Review a range of commits"
        echo "  $0 branch <target-branch>     # Review current branch against target branch merge-base"
        echo "  $0 mr <target-ref> <mr-ref>   # Review MR/PR source ref against target ref"
        echo "  $0 full-project [sub-dir]     # Full codebase review of the repository or sub-directory"
        exit 0
    fi
fi

echo "===== Review Mode ====="
echo "$MODE"

case "$MODE" in
    working-tree)
        echo "===== Staged Changes (Index) ====="
        git diff --cached --stat
        echo "===== Unstaged Changes (Working Tree) ====="
        git diff --stat
        echo "===== Untracked Files ====="
        git ls-files --others --exclude-standard
        echo "===== Scope Changed Files ====="
        {
            git diff --cached --name-only
            git diff --name-only
            git ls-files --others --exclude-standard
        } | sort -u
        ;;

    commit)
        COMMIT="${ARG2:-$HEAD_SHA}"
        if ! git rev-parse --verify "$COMMIT^{commit}" >/dev/null 2>&1; then
            echo "ERROR: Invalid commit: $COMMIT"
            exit 1
        fi
        
        PARENT="$(git rev-parse "$COMMIT^" 2>/dev/null || echo "4b825dc642cb6eb9a060e54bf8d69288fbee4904")" # empty tree if root
        echo "===== Target Commit ====="
        echo "$COMMIT"
        echo "===== Parent Commit ====="
        echo "$PARENT"
        echo "===== Commit Message ====="
        git log -1 --pretty=format:"%s%n%n%b" "$COMMIT"
        echo ""
        echo "===== Changed Files ====="
        git diff --name-status "$PARENT" "$COMMIT"
        echo "===== Diff Summary ====="
        git diff --stat "$PARENT" "$COMMIT"
        ;;

    range)
        BASE="${ARG2:-}"
        HEAD="${ARG3:-$HEAD_SHA}"
        if [ -z "$BASE" ]; then
            echo "ERROR: Base commit must be specified for range mode: $0 range <base> <head>"
            exit 1
        fi
        echo "===== Review Range ====="
        echo "$BASE..$HEAD"
        echo "===== Commit History ====="
        git log --oneline "$BASE..$HEAD"
        echo "===== Changed Files ====="
        git diff --name-status "$BASE" "$HEAD"
        echo "===== Diff Summary ====="
        git diff --stat "$BASE" "$HEAD"
        ;;

    branch)
        TARGET="${ARG2:-}"
        if [ -z "$TARGET" ]; then
            echo "ERROR: Target branch must be specified: $0 branch <target-branch>"
            exit 1
        fi
        if ! git rev-parse --verify "$TARGET^{commit}" >/dev/null 2>&1; then
            echo "ERROR: Target branch not found: $TARGET"
            exit 1
        fi
        BASE_SHA="$(git merge-base "$TARGET" "$HEAD_SHA")"
        echo "===== Target Branch ====="
        echo "$TARGET"
        echo "===== Base SHA (Merge Base) ====="
        echo "$BASE_SHA"
        echo "===== Head SHA ====="
        echo "$HEAD_SHA"
        echo "===== Changed Files ====="
        git diff --name-status "$BASE_SHA" "$HEAD_SHA"
        echo "===== Diff Summary ====="
        git diff --stat "$BASE_SHA" "$HEAD_SHA"
        echo "===== Commit History ====="
        git log --oneline "$BASE_SHA..$HEAD_SHA"
        ;;

    mr)
        TARGET_REF="${ARG2:-origin/main}"
        MR_REF="${ARG3:-$HEAD_SHA}"
        if ! git rev-parse --verify "$TARGET_REF^{commit}" >/dev/null 2>&1; then
            echo "WARNING: Target ref $TARGET_REF not found locally. Ensure remote is fetched."
        fi
        BASE_SHA="$(git merge-base "$TARGET_REF" "$MR_REF" 2>/dev/null || echo "$TARGET_REF")"
        echo "===== MR Target Ref ====="
        echo "$TARGET_REF"
        echo "===== MR Head Ref ====="
        echo "$MR_REF"
        echo "===== Resolved Merge Base ====="
        echo "$BASE_SHA"
        echo "===== Scope Changed Files ====="
        git diff --name-status "$BASE_SHA" "$MR_REF"
        echo "===== Diff Summary ====="
        git diff --stat "$BASE_SHA" "$MR_REF"
        echo "===== MR Commit History ====="
        git log --oneline "$BASE_SHA..$MR_REF"
        ;;

    full-project)
        SUB_DIR="${ARG2:-.}"
        echo "===== Audited Codebase Path ====="
        echo "$SUB_DIR"
        echo "===== Project Files Overview ====="
        git ls-files "$SUB_DIR" | wc -l | sed 's/^/Tracked files count: /'
        echo "===== Tracked Files List (Top 100) ====="
        git ls-files "$SUB_DIR" | head -n 100
        echo "===== Working Tree Status ====="
        git status --short
        ;;

    *)
        echo "ERROR: Unknown mode '$MODE'"
        echo "Supported modes: working-tree, commit, range, branch, mr, full-project"
        exit 1
        ;;
esac
