#!/usr/bin/env bash
# Pure helpers for scripts/release.sh and the Release workflow. Sourcing this
# file defines functions and runs nothing. Each function prints to stdout and
# changes no file. Works in bash 3.2 (macOS) and with BSD or GNU awk.
#
# Subjects and CHANGELOG text reach awk only as input lines or files, never
# through `awk -v` (which turns `\` sequences into escapes) or a program text.

RELEASE_TYPES='feat|fix|docs|test|refactor|perf|ci|chore'

# commit_type SUBJECT: prints the conventional type of SUBJECT, or nothing.
commit_type() {
    local re="^($RELEASE_TYPES)(\\([^)]*\\))?!?: "
    if [[ $1 =~ $re ]]; then
        printf '%s\n' "${BASH_REMATCH[1]}"
    fi
}

# is_breaking_subject SUBJECT: exit 0 when a typed SUBJECT has `!` before the colon.
is_breaking_subject() {
    local re="^($RELEASE_TYPES)(\\([^)]*\\))?!: "
    [[ $1 =~ $re ]]
}

# has_breaking_body < commit bodies: exit 0 when a line starts with
# `BREAKING CHANGE:`. It reads all of stdin. `grep -q` stops at the first
# match, and under pipefail the writer's SIGPIPE would then hide the match.
has_breaking_body() {
    awk '/^BREAKING CHANGE:/ { found = 1 } END { exit !found }'
}

# bump_level BODY_HAS_BREAKING < subjects: prints major, minor, patch or none.
bump_level() {
    local breaking=$1 feat=0 fix=0 subject type
    while IFS= read -r subject || [ -n "$subject" ]; do
        type=$(commit_type "$subject")
        [ -n "$type" ] || continue
        if is_breaking_subject "$subject"; then breaking=1; fi
        case $type in
            feat) feat=1 ;;
            fix | perf) fix=1 ;;
        esac
    done
    if [ "$breaking" = 1 ]; then
        echo major
    elif [ "$feat" = 1 ]; then
        echo minor
    elif [ "$fix" = 1 ]; then
        echo patch
    else
        echo none
    fi
}

# apply_bump VERSION LEVEL: prints the next version. Below 1.0, major bumps
# the minor version.
apply_bump() {
    local major minor patch
    IFS=. read -r major minor patch <<<"$1"
    case $2 in
        major)
            if [ "$major" = 0 ]; then
                minor=$((minor + 1)) patch=0
            else
                major=$((major + 1)) minor=0 patch=0
            fi
            ;;
        minor) minor=$((minor + 1)) patch=0 ;;
        patch) patch=$((patch + 1)) ;;
    esac
    printf '%s.%s.%s\n' "$major" "$minor" "$patch"
}

# untyped_subjects < subjects: prints the subjects that have no known type.
untyped_subjects() {
    local subject
    while IFS= read -r subject || [ -n "$subject" ]; do
        [ -n "$subject" ] || continue
        [ -n "$(commit_type "$subject")" ] || printf '%s\n' "$subject"
    done
}

# strip_type SUBJECT: prints SUBJECT without its type prefix.
strip_type() {
    local re="^($RELEASE_TYPES)(\\([^)]*\\))?!?: "
    if [[ $1 =~ $re ]]; then
        printf '%s\n' "${1:${#BASH_REMATCH[0]}}"
    else
        printf '%s\n' "$1"
    fi
}

# draft_groups < subjects: prints changelog groups for feat, fix and perf.
draft_groups() {
    local subject features="" fixes="" nl='
'
    while IFS= read -r subject || [ -n "$subject" ]; do
        case $(commit_type "$subject") in
            feat) features="$features- $(strip_type "$subject")$nl" ;;
            fix | perf) fixes="$fixes- $(strip_type "$subject")$nl" ;;
        esac
    done
    local out=""
    if [ -n "$features" ]; then
        out="### ✨ New Features$nl$nl$features"
    fi
    if [ -n "$fixes" ]; then
        [ -z "$out" ] || out="$out$nl"
        out="$out### 🐛 Bug Fixes$nl$nl$fixes"
    fi
    [ -z "$out" ] || printf '%s' "$out"
}

# release_changelog FILE VERSION DATE DRAFT_FILE: prints FILE with a new
# `## [VERSION] - DATE` section holding the old [Unreleased] body and then the
# draft. Exit 1 when FILE has no `## [Unreleased]` line.
release_changelog() {
    awk -v version="$2" -v date="$3" -v draft="$4" '
        function blank(s) { return s ~ /^[ \t]*$/ }
        # Prints a[1..n] without leading or trailing blank lines, then one blank line.
        function emit(a, n,    first, last, i) {
            first = 1; last = n
            while (first <= n && blank(a[first])) first++
            while (last >= first && blank(a[last])) last--
            if (first > last) return
            for (i = first; i <= last; i++) print a[i]
            print ""
        }
        state == 0 && $0 == "## [Unreleased]" { state = 1; next }
        state == 0 { print; next }
        state == 1 && $0 == "---" { state = 2; next }
        state == 1 && index($0, "## [") == 1 { state = 3; rest[++nrest] = $0; next }
        state == 1 { body[++nbody] = $0; next }
        { rest[++nrest] = $0 }
        END {
            if (state == 0) exit 1
            while ((getline line < draft) > 0) d[++nd] = line
            print "## [Unreleased]"
            print ""
            print "---"
            print ""
            print "## [" version "] - " date
            print ""
            emit(body, nbody)
            emit(d, nd)
            print "---"
            if (state == 3) print ""
            for (i = 1; i <= nrest; i++) print rest[i]
        }
    ' "$1"
}

# changelog_section FILE VERSION: prints the body of `## [VERSION]`. Exit 1
# when there is no such section.
changelog_section() {
    awk -v heading="## [$2]" '
        function blank(s) { return s ~ /^[ \t]*$/ }
        state == 0 && index($0, heading) == 1 { state = 1; next }
        state == 1 && ($0 == "---" || index($0, "## [") == 1) { state = 2; next }
        state == 1 { body[++n] = $0 }
        END {
            if (state == 0) exit 1
            first = 1; last = n
            while (first <= n && blank(body[first])) first++
            while (last >= first && blank(body[last])) last--
            for (i = first; i <= last; i++) print body[i]
        }
    ' "$1"
}

# cargo_version FILE: prints the [package] version of a Cargo.toml.
cargo_version() {
    awk '
        /^\[/ { in_package = ($0 == "[package]"); next }
        in_package && /^version[ \t]*=/ {
            v = $0
            sub(/^version[ \t]*=[ \t]*"/, "", v)
            sub(/".*$/, "", v)
            print v
            exit
        }
    ' "$1"
}
