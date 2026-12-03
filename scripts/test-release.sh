#!/usr/bin/env bash
# End-to-end tests for scripts/release.sh. Each test runs it in a throwaway
# repo whose pushes go to a local bare repo, with a fake cargo and gh on PATH.
# Run: bash scripts/test-release.sh
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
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

root=$(mktemp -d "${TMPDIR:-/tmp}/release-test.XXXXXX")
trap 'rm -rf "$root"' EXIT
mkdir -p "$root/bin"

# cargo succeeds, except when its arguments contain $FAKE_CARGO_FAIL.
cat > "$root/bin/cargo" <<'EOF'
#!/bin/sh
if [ -n "${FAKE_CARGO_FAIL:-}" ]; then
    case "$*" in *"$FAKE_CARGO_FAIL"*) echo "fake cargo fails: $*" >&2; exit 1 ;; esac
fi
exit 0
EOF
# gh exists, so the script asks whether to wait for CI. Every call fails.
printf '#!/bin/sh\nexit 1\n' > "$root/bin/gh"
# An editor that takes an option before the file, like `code --wait`.
cat > "$root/bin/edit-with-option" <<'EOF'
#!/bin/sh
[ "$1" = "--wait" ] || exit 9
[ -f "$2" ] || exit 8
exit 0
EOF
# An editor that adds a hand-written line to the file.
cat > "$root/bin/edit-append" <<'EOF'
#!/bin/sh
printf -- '- Hand edit\n' >> "$1"
EOF
chmod +x "$root/bin/"*

# new_repo NAME VERSION: a repo at NAME with Cargo.toml at VERSION and an
# empty [Unreleased], pushing to NAME.git.
new_repo() {
    local repo=$root/$1
    git init -q -b main "$repo"
    git init -q --bare "$repo.git"
    mkdir -p "$repo/scripts"
    cp "$here/release.sh" "$here/release-lib.sh" "$here/test-release-lib.sh" "$repo/scripts/"
    printf '[package]\nname = "x"\nversion = "%s"\n' "$2" > "$repo/Cargo.toml"
    printf '# lock\n' > "$repo/Cargo.lock"
    printf '# Changelog\n\n## [Unreleased]\n\n- Hand item\n\n---\n' > "$repo/CHANGELOG.md"
    git -C "$repo" config user.name "Release Test"
    git -C "$repo" config user.email "release-test@example.com"
    git -C "$repo" config commit.gpgsign false
    git -C "$repo" config tag.gpgsign false
    git -C "$repo" remote add origin git@github.com:example/x.git
    git -C "$repo" remote set-url --push origin "$repo.git"
    git -C "$repo" add -A
    git -C "$repo" commit -q -m "chore: Start"
}

# release NAME ANSWERS [VAR=value...]: runs release.sh in NAME with ANSWERS on
# stdin. Prints the exit status. The output goes to NAME.log.
release() {
    local repo=$root/$1 answers=$2
    shift 2
    (cd "$repo" && printf '%b' "$answers" |
        env PATH="$root/bin:$PATH" VISUAL=true "$@" bash scripts/release.sh) > "$repo.log" 2>&1
    echo $?
}

clean() { git -C "$root/$1" diff-index --quiet HEAD -- && echo clean || echo dirty; }
headings() { grep -c "^## \[$2\]" "$root/$1/CHANGELOG.md"; }

# Answers for a full first release: version, correct, diff, push main, wait
# for CI, create tag, push tag.
FULL='\ny\ny\ny\nn\ny\ny\n'

new_repo first 0.1.0
check "first release exits 0" 0 "$(release first "$FULL")"
check "first release tag pushed" v0.1.0 "$(git -C "$root/first.git" tag)"
check "first release section" 1 "$(headings first 0.1.0)"

new_repo option 0.1.0
check "editor with an option exits 0" 0 "$(release option "$FULL" VISUAL="$root/bin/edit-with-option --wait")"
check "editor with an option tag pushed" v0.1.0 "$(git -C "$root/option.git" tag)"

new_repo editfail 0.1.0
status=$(release editfail "$FULL" VISUAL=false)
check "failing editor exits non-zero" yes "$([ "$status" != 0 ] && echo yes || echo no)"
check "failing editor leaves the tree clean" clean "$(clean editfail)"
check "failing editor makes no commit" 1 "$(git -C "$root/editfail" rev-list --count HEAD)"

new_repo checkfail 0.1.0
status=$(release checkfail "$FULL" VISUAL="$root/bin/edit-append" FAKE_CARGO_FAIL=clippy)
check "failing check exits non-zero" yes "$([ "$status" != 0 ] && echo yes || echo no)"
check "failing check leaves the tree clean" clean "$(clean checkfail)"
saved=$(sed -n 's/^Your CHANGELOG edits are saved in //p' "$root/checkfail.log")
check "failing check saves the edits" yes "$([ -n "$saved" ] && grep -q '^- Hand edit$' "$saved" && echo yes || echo no)"
[ -n "$saved" ] && rm -f "$saved"

# A release commit whose tag was never made, then a second run.
new_repo again 0.1.0
git -C "$root/again" tag v0.1.0
git -C "$root/again" commit -q --allow-empty -m "feat: Add a thing"
status=$(release again '\ny\ny\ny\nn\nn\n' VISUAL="$root/bin/edit-append")
check "declining the tag stops" yes "$([ "$status" != 0 ] && echo yes || echo no)"
check "declining the tag says how to finish" yes \
    "$(grep -q 'git tag v0.2.0 && git push origin v0.2.0' "$root/again.log" && echo yes || echo no)"
check "second run exits 0" 0 "$(release again "$FULL")"
check "second run keeps one section" 1 "$(headings again 0.2.0)"
check "second run keeps the hand edit" 1 "$(grep -c '^- Hand edit$' "$root/again/CHANGELOG.md")"
check "second run makes no second commit" 1 "$(git -C "$root/again" log --format=%s | grep -c '^chore: Release 0.2.0$')"
check "second run pushes the tag" v0.2.0 "$(git -C "$root/again.git" tag)"

# A breaking change in the newest body, so git log prints a long log after it.
new_repo breaking 1.2.3
git -C "$root/breaking" tag v1.2.3
filler=$(awk 'BEGIN { for (i = 0; i < 300; i++) print "filler line number " i " of a long commit body" }')
for i in 1 2 3 4 5 6 7 8; do
    git -C "$root/breaking" commit -q --allow-empty -m "docs: Note $i" -m "$filler"
done
git -C "$root/breaking" commit -q --allow-empty -m "fix: Drop the old flag" -m "BREAKING CHANGE: the flag is gone"
release breaking '\nn\n' > /dev/null
check "breaking body calls for a major release" yes \
    "$(grep -q 'call for a major release' "$root/breaking.log" && echo yes || echo no)"

# A merge commit has no type, and that's fine.
new_repo merges 0.1.0
git -C "$root/merges" tag v0.1.0
git -C "$root/merges" checkout -q -b side
git -C "$root/merges" commit -q --allow-empty -m "feat: Add a side thing"
git -C "$root/merges" checkout -q main
git -C "$root/merges" merge -q --no-ff --no-edit side
release merges '\nn\n' > /dev/null
check "merge commits are not called untyped" no \
    "$(grep -q 'have no type' "$root/merges.log" && echo yes || echo no)"
check "the merged feat still counts" yes \
    "$(grep -q 'call for a minor release' "$root/merges.log" && echo yes || echo no)"

if [ "$failures" -gt 0 ]; then
    echo "$failures of $checks checks failed"
    exit 1
fi
echo "all $checks checks passed"
