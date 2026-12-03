#!/usr/bin/env bash
# Tests for scripts/release-lib.sh. Run: bash scripts/test-release-lib.sh
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=scripts/release-lib.sh
source "$here/release-lib.sh"

failures=0
checks=0

check() {
    local name=$1 expected=$2 actual=$3
    checks=$((checks + 1))
    if [ "$expected" != "$actual" ]; then
        failures=$((failures + 1))
        printf 'FAIL: %s\n--- expected\n%s\n--- actual\n%s\n---\n' "$name" "$expected" "$actual"
    fi
}

tmp=$(mktemp -d "${TMPDIR:-/tmp}/release-lib-test.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

# commit_type
check "feat" feat "$(commit_type 'feat: Add x')"
check "scope and bang" feat "$(commit_type 'feat(ui)!: Add x')"
check "perf" perf "$(commit_type 'perf: Faster')"
check "capitalised type" "" "$(commit_type 'Feat: Add x')"
check "no space after colon" "" "$(commit_type 'fix:no space')"
check "merge commit" "" "$(commit_type "Merge branch 'x'")"
check "unknown type" "" "$(commit_type 'feature: Add x')"

# is_breaking_subject
if is_breaking_subject 'fix!: Drop x'; then r=yes; else r=no; fi
check "bang is breaking" yes "$r"
if is_breaking_subject 'fix: Drop x!'; then r=yes; else r=no; fi
check "bang after colon is not breaking" no "$r"
if is_breaking_subject 'Fix!: Drop x'; then r=yes; else r=no; fi
check "untyped bang is not breaking" no "$r"

# bump_level
check "fix and docs" patch "$(printf 'fix: a\ndocs: b\n' | bump_level 0)"
check "feat and fix" minor "$(printf 'feat: a\nfix: b\n' | bump_level 0)"
check "breaking subject" major "$(printf 'fix!: a\n' | bump_level 0)"
check "docs and chore" none "$(printf 'docs: a\nchore: b\n' | bump_level 0)"
check "perf" patch "$(printf 'perf: a\n' | bump_level 0)"
check "breaking body" major "$(printf 'fix: a\n' | bump_level 1)"
check "unknown type" none "$(printf 'Feature: x\n' | bump_level 0)"
check "no subjects" none "$(printf '' | bump_level 0)"

# has_breaking_body: reads all of stdin, so a writer piping into it never
# gets SIGPIPE, even with a long log after the match.
filler=$(awk 'BEGIN { for (i = 0; i < 2000; i++) print "filler line number " i " of the commit bodies after the match" }')
if printf 'body\nBREAKING CHANGE: drops x\n%s\n' "$filler" | has_breaking_body; then r=yes; else r=no; fi
check "breaking body before 64 KB of text" yes "$r"
if printf 'body\nnot a BREAKING CHANGE: here\n%s\n' "$filler" | has_breaking_body; then r=yes; else r=no; fi
check "breaking text mid-line does not count" no "$r"
if printf '' | has_breaking_body; then r=yes; else r=no; fi
check "no bodies" no "$r"
(
    set -o pipefail
    if { printf 'BREAKING CHANGE: x\n'; printf '%s\n' "$filler"; printf '%s\n' "$filler"; } | has_breaking_body; then
        echo yes
    else
        echo no
    fi
) > "$tmp/pipefail-result"
check "breaking body under pipefail" yes "$(cat "$tmp/pipefail-result")"

# apply_bump
check "0.x minor" 0.2.0 "$(apply_bump 0.1.0 minor)"
check "0.x major" 0.2.0 "$(apply_bump 0.1.0 major)"
check "0.x patch" 0.1.1 "$(apply_bump 0.1.0 patch)"
check "0.x none" 0.1.0 "$(apply_bump 0.1.0 none)"
check "1.x major" 2.0.0 "$(apply_bump 1.2.3 major)"
check "1.x minor" 1.3.0 "$(apply_bump 1.2.3 minor)"
check "1.x patch" 1.2.4 "$(apply_bump 1.2.3 patch)"
check "0.x minor resets patch" 0.4.0 "$(apply_bump 0.3.7 minor)"

# untyped_subjects
check "untyped" WIP "$(printf 'feat: A\nWIP\nfix: B\n' | untyped_subjects)"

# strip_type
# shellcheck disable=SC2016
check "strip keeps special characters" 'Add `t` & a/b \ $HOME' "$(strip_type 'feat(ui)!: Add `t` & a/b \ $HOME')"

# draft_groups
expected=$(printf '### ✨ New Features\n\n- N1\n\n### 🐛 Bug Fixes\n\n- F1\n- P1')
check "draft groups" "$expected" "$(printf 'docs: d\nfix: F1\nfeat: N1\nperf: P1\n' | draft_groups)"
check "draft only fixes" "$(printf '### 🐛 Bug Fixes\n\n- F1')" "$(printf 'fix: F1\n' | draft_groups)"
check "draft nothing" "" "$(printf 'docs: only\n' | draft_groups)"
# shellcheck disable=SC2016
check "draft keeps special characters" "$(printf '%s\n\n%s' '### ✨ New Features' '- Add `t` & a/b \ $HOME')" \
    "$(printf '%s\n' 'feat: Add `t` & a/b \ $HOME' | draft_groups)"

# cargo_version
cat > "$tmp/Cargo.toml" <<'EOF'
[package]
name = "x"
version = "0.3.1"
edition = "2024"

[dependencies]
foo = { version = "9.9" }
bar = "1"

[workspace.package]
version = "7.7.7"
EOF
check "cargo version" 0.3.1 "$(cargo_version "$tmp/Cargo.toml")"

# release_changelog
cat > "$tmp/CHANGELOG.md" <<'EOF'
# Changelog

Intro.

## [Unreleased]

### 🔄 Changed

- Hand item

---

## [0.1.0] - 2026-12-01

### ✨ New Features

- Old
EOF
printf '### 🐛 Bug Fixes\n\n- Fixed it\n' > "$tmp/draft"
cat > "$tmp/expected" <<'EOF'
# Changelog

Intro.

## [Unreleased]

---

## [0.2.0] - 2026-12-10

### 🔄 Changed

- Hand item

### 🐛 Bug Fixes

- Fixed it

---

## [0.1.0] - 2026-12-01

### ✨ New Features

- Old
EOF
release_changelog "$tmp/CHANGELOG.md" 0.2.0 2026-12-10 "$tmp/draft" > "$tmp/actual"
check "release changelog" "$(cat "$tmp/expected")" "$(cat "$tmp/actual")"

cat > "$tmp/empty.md" <<'EOF'
# Changelog

## [Unreleased]

---

## [0.1.0] - 2026-12-01

- Old
EOF
: > "$tmp/nodraft"
cat > "$tmp/expected" <<'EOF'
# Changelog

## [Unreleased]

---

## [0.1.1] - 2026-12-10

---

## [0.1.0] - 2026-12-01

- Old
EOF
check "empty unreleased, empty draft" "$(cat "$tmp/expected")" \
    "$(release_changelog "$tmp/empty.md" 0.1.1 2026-12-10 "$tmp/nodraft")"

cat > "$tmp/first.md" <<'EOF'
# Changelog

## [Unreleased]

### ✨ New Features

- Everything
EOF
cat > "$tmp/expected" <<'EOF'
# Changelog

## [Unreleased]

---

## [0.1.0] - 2026-12-02

### ✨ New Features

- Everything

---
EOF
check "first release, no closing rule" "$(cat "$tmp/expected")" \
    "$(release_changelog "$tmp/first.md" 0.1.0 2026-12-02 "$tmp/nodraft")"

cat > "$tmp/first-rule.md" <<'EOF'
# Changelog

## [Unreleased]

- Everything

---
EOF
cat > "$tmp/expected" <<'EOF'
# Changelog

## [Unreleased]

---

## [0.1.0] - 2026-12-02

- Everything

---
EOF
check "first release, closing rule" "$(cat "$tmp/expected")" \
    "$(release_changelog "$tmp/first-rule.md" 0.1.0 2026-12-02 "$tmp/nodraft")"

printf '# Changelog\n\n## [0.1.0] - 2026-12-01\n' > "$tmp/nounreleased.md"
release_changelog "$tmp/nounreleased.md" 0.2.0 2026-12-10 "$tmp/draft" > /dev/null 2>&1
check "no unreleased heading fails" 1 "$?"

# changelog_section
cat > "$tmp/released.md" <<'EOF'
# Changelog

## [Unreleased]

---

## [0.2.0] - 2026-12-10

### 🔄 Changed

- Hand item

### 🐛 Bug Fixes

- Fixed it

---

## [0.1.0] - 2026-12-01

### ✨ New Features

- Old
EOF
check "middle section" "$(printf '### 🔄 Changed\n\n- Hand item\n\n### 🐛 Bug Fixes\n\n- Fixed it')" \
    "$(changelog_section "$tmp/released.md" 0.2.0)"
check "last section" "$(printf '### ✨ New Features\n\n- Old')" \
    "$(changelog_section "$tmp/released.md" 0.1.0)"
out=$(changelog_section "$tmp/released.md" 0.9.9)
status=$?
check "missing section fails" 1 "$status"
check "missing section prints nothing" "" "$out"
changelog_section "$tmp/released.md" 0.1 > /dev/null
check "a prefix of a version does not match" 1 "$?"

if [ "$failures" -gt 0 ]; then
    echo "$failures of $checks checks failed"
    exit 1
fi
echo "all $checks checks passed"
