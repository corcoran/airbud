#!/usr/bin/env bash
# Cuts a release: suggests the next version from the commit types since the
# last tag, drafts the CHANGELOG section, runs the checks, commits, tags and
# pushes. It asks before every push. The tag push starts the Release workflow,
# which makes a draft release.
#
# Env: VISUAL or EDITOR (default vi) for the CHANGELOG, RELEASE_WAIT_MINUTES (15).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=scripts/release-lib.sh
source "$here/release-lib.sh"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_step() { echo -e "\n${BLUE}==== $1 ====${NC}\n"; }
print_success() { echo -e "${GREEN}✓ $1${NC}"; }
print_warning() { echo -e "${YELLOW}⚠ $1${NC}"; }
print_error() { echo -e "${RED}✗ $1${NC}"; }

confirm() {
    local prompt=$1 response
    while true; do
        if ! read -r -p "$prompt [y/n]: " response; then
            echo
            print_error "No answer. Stopping."
            exit 1
        fi
        case $response in
            [Yy]*) return 0 ;;
            [Nn]*) return 1 ;;
            *) echo "Answer y or n." ;;
        esac
    done
}

new_version=""
draft_file=""
new_changelog=""
# editing: Cargo.toml or CHANGELOG.md may differ from HEAD. On exit they go back.
editing=false
committed=false
tag_created=false
tag_pushed=false

on_exit() {
    local saved
    rm -f "$draft_file" "$new_changelog"
    if [ "$editing" = true ]; then
        saved=$(mktemp "${TMPDIR:-/tmp}/airbud-CHANGELOG-$new_version.XXXXXX")
        cp CHANGELOG.md "$saved"
        git checkout -q HEAD -- Cargo.toml Cargo.lock CHANGELOG.md
        echo
        print_warning "Stopped. Cargo.toml, Cargo.lock and CHANGELOG.md are as they were."
        echo "Your CHANGELOG edits are saved in $saved"
    elif [ "$committed" = true ] && [ "$tag_created" = false ]; then
        echo
        print_warning "The release commit is there, but tag v$new_version is not."
        echo "To finish, run scripts/release.sh again, or:"
        echo "  git tag v$new_version && git push origin v$new_version"
    elif [ "$tag_created" = true ] && [ "$tag_pushed" = false ]; then
        echo
        print_warning "Tag v$new_version exists only here. To push it:"
        echo "  git push origin v$new_version"
    fi
}
trap on_exit EXIT

# Prints the status of the newest workflow run on the branch and asks whether
# to rely on it. Commits that change only docs start no Tests run.
use_latest_branch_run() {
    local run status name conclusion sha
    echo "Looking for the newest Tests run on $branch..."
    run=$(gh run list --repo "$repo" --workflow tests.yml --branch "$branch" --limit 1 \
        --json status,conclusion,name,headSha \
        --jq '.[0] | {status, conclusion, name, headSha}' 2>/dev/null) || true
    if [ -z "$run" ] || [ "$run" = null ] || [ "$run" = "{}" ]; then
        print_warning "No Tests runs on $branch."
        confirm "Go on without CI results?" || exit 1
        return 0
    fi
    status=$(jq -r '.status // empty' <<<"$run")
    name=$(jq -r '.name // empty' <<<"$run")
    conclusion=$(jq -r '.conclusion // empty' <<<"$run")
    sha=$(jq -r '.headSha // empty' <<<"$run")
    echo "Newest run: '$name' on commit ${sha:0:7}."
    if [ "$status" = completed ] && [ "$conclusion" = success ]; then
        print_success "It passed."
        confirm "Use this run as the CI result?" || exit 1
    else
        print_error "Its status is $status, and its conclusion is ${conclusion:-none}."
        echo "Details: https://github.com/$repo/actions"
        confirm "Go on anyway?" || exit 1
    fi
}

wait_for_github_actions() {
    if ! command -v gh >/dev/null 2>&1; then
        print_warning "The GitHub CLI (gh) is not installed, so this script can't watch CI."
        echo "  See: https://cli.github.com/"
        return 0
    fi
    echo
    confirm "Wait for GitHub Actions to finish?" || return 0

    print_step "Watching GitHub Actions"
    local sha wait_minutes start deadline status workflow_status workflow_name conclusion
    sha=$(git rev-parse HEAD)
    echo "Repository: $repo"
    echo "Commit: $sha"
    sleep 3

    wait_minutes=${RELEASE_WAIT_MINUTES:-15}
    start=$SECONDS
    deadline=$((start + wait_minutes * 60))
    while [ $SECONDS -lt $deadline ]; do
        status=$(gh run list --repo "$repo" --commit "$sha" \
            --json status,conclusion,name \
            --jq '.[0] | {status, conclusion, name}' 2>/dev/null) || true
        if [ -n "$status" ] && [ "$status" != null ] && [ "$status" != "{}" ]; then
            workflow_status=$(jq -r '.status // empty' <<<"$status")
            workflow_name=$(jq -r '.name // empty' <<<"$status")
            if [ "$workflow_status" = completed ]; then
                conclusion=$(jq -r '.conclusion' <<<"$status")
                echo
                if [ "$conclusion" = success ]; then
                    print_success "Workflow '$workflow_name' passed."
                    return 0
                fi
                print_error "Workflow '$workflow_name' finished with conclusion $conclusion."
                echo "Details: https://github.com/$repo/actions"
                exit 1
            fi
            echo -ne "\rWaiting for workflow '$workflow_name' to finish... ($((SECONDS - start)) s)  "
        elif [ $((SECONDS - start)) -ge 90 ]; then
            echo
            print_warning "No workflow started for this commit after 90 s."
            use_latest_branch_run
            return 0
        else
            echo -ne "\rWaiting for a workflow to start... ($((SECONDS - start)) s)  "
        fi
        sleep 5 || true
    done
    echo
    print_warning "The workflow is still running after $wait_minutes minutes. Set RELEASE_WAIT_MINUTES to wait longer."
    echo "  https://github.com/$repo/actions"
    confirm "Go on anyway?" || exit 1
}

run_checks() {
    local check
    for check in \
        "cargo fmt --check" \
        "cargo clippy --all-targets --features e2e -- -D warnings" \
        "cargo test --features e2e" \
        "cargo test" \
        "bash scripts/test-release-lib.sh"; do
        echo "Running $check..."
        if ! bash -c "$check"; then
            print_error "$check failed."
            exit 1
        fi
    done
    print_success "All checks passed."
}

if [ ! -f Cargo.toml ]; then
    print_error "There is no Cargo.toml here. Run this script from the project root."
    exit 1
fi

branch=$(git branch --show-current)
if [ "$branch" != main ]; then
    print_warning "The current branch is '$branch', not 'main'."
    confirm "Go on anyway?" || exit 1
fi

if ! git diff-index --quiet HEAD --; then
    print_error "There are uncommitted changes. Commit or stash them first."
    git status --short
    exit 1
fi

remote_url=$(git remote get-url origin)
if [[ $remote_url =~ github\.com[:/]([^/]+/[^/]+)(\.git)?$ ]]; then
    repo=${BASH_REMATCH[1]}
    repo=${repo%.git}
else
    print_error "Can't read the GitHub repository from the remote URL: $remote_url"
    print_error "Expected git@github.com:owner/repo.git or https://github.com/owner/repo.git"
    exit 1
fi

print_step "Step 1: Pick the version"

current_version=$(cargo_version Cargo.toml)
last_tag=$(git describe --tags --abbrev=0 --match 'v*' 2>/dev/null || true)
draft_file=$(mktemp "${TMPDIR:-/tmp}/airbud-release-draft.XXXXXX")
new_changelog=$(mktemp "${TMPDIR:-/tmp}/airbud-release-changelog.XXXXXX")

echo "Version in Cargo.toml: $current_version"
if [ -z "$last_tag" ]; then
    echo "There is no release tag yet, so this is the first release."
    suggested=$current_version
else
    echo "Last release tag: $last_tag"
    subjects=$(git log --no-merges --format=%s "$last_tag"..HEAD)
    breaking=0
    if git log --format=%b "$last_tag"..HEAD | has_breaking_body; then
        breaking=1
    fi
    untyped=$(printf '%s\n' "$subjects" | untyped_subjects)
    if [ -n "$untyped" ]; then
        print_warning "These commits have no type and don't change the version:"
        printf '%s\n' "$untyped" | sed 's/^/  /'
        confirm "Go on?" || exit 1
    fi
    level=$(printf '%s\n' "$subjects" | bump_level "$breaking")
    if [ "$level" = none ]; then
        print_warning "Nothing since $last_tag calls for a new version."
        level="patch"
    fi
    suggested=$(apply_bump "${last_tag#v}" "$level")
    echo "The commits since $last_tag call for a $level release."
    printf '%s\n' "$subjects" | draft_groups > "$draft_file"
fi

echo
read -r -p "New version [$suggested]: " new_version || true
new_version=${new_version:-$suggested}
if ! [[ $new_version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    print_error "The version must look like X.Y.Z, such as 0.2.0."
    exit 1
fi
tag_name="v$new_version"

is_rerelease=false
if git rev-parse -q --verify "refs/tags/$tag_name" >/dev/null; then
    if [ "$new_version" != "$current_version" ]; then
        print_error "Tag $tag_name already exists, but Cargo.toml says $current_version. Pick a new version."
        exit 1
    fi
    print_warning "Tag $tag_name already exists. This is a re-release of $new_version."
    confirm "Re-release $new_version?" || exit 1
    is_rerelease=true
else
    echo "New release: $new_version"
    confirm "Is this correct?" || exit 1
fi

if [ "$is_rerelease" = false ]; then
    print_step "Step 2: Update Cargo.toml and CHANGELOG.md"

    editing=true
    if [ "$new_version" != "$current_version" ]; then
        awk -v v="$new_version" '
            !done && /^version = / { print "version = \"" v "\""; done = 1; next }
            { print }
        ' Cargo.toml > Cargo.toml.new && mv Cargo.toml.new Cargo.toml
        print_success "Cargo.toml now says $new_version."
    fi

    if changelog_section CHANGELOG.md "$new_version" >/dev/null; then
        print_warning "CHANGELOG.md already has a $new_version section. This run uses it as it is."
    else
        if ! release_changelog CHANGELOG.md "$new_version" "$(date +%Y-%m-%d)" "$draft_file" > "$new_changelog"; then
            print_error "CHANGELOG.md has no '## [Unreleased]' heading."
            exit 1
        fi
        cp "$new_changelog" CHANGELOG.md
    fi
    echo "Opening CHANGELOG.md. Edit the $new_version section, then save and close the editor."
    # Like git, let the shell split the editor command, so "code --wait" works.
    sh -c "${VISUAL:-${EDITOR:-vi}} \"\$1\"" sh CHANGELOG.md
    echo
    git --no-pager diff -- Cargo.toml CHANGELOG.md
    echo
    confirm "Go on with these changes?" || exit 1

    print_step "Step 3: Run the checks"
    run_checks

    print_step "Step 4: Commit"
    git add Cargo.toml Cargo.lock CHANGELOG.md
    if git diff --cached --quiet; then
        print_success "Nothing new to commit. HEAD is already the release of $new_version."
    else
        git commit -m "chore: Release $new_version"
        print_success "Committed the release of $new_version."
    fi
    editing=false
    committed=true

    echo
    if confirm "Push $branch to origin?"; then
        git push origin "$branch"
        print_success "Pushed $branch."
        wait_for_github_actions
    else
        print_warning "Did not push. Push $branch before you push the tag."
    fi
else
    print_step "Steps 2 to 4: Skipped for a re-release"
    if command -v gh >/dev/null 2>&1; then
        use_latest_branch_run
    else
        print_warning "The GitHub CLI (gh) is not installed, so this script can't check CI."
    fi
fi

print_step "Step 5: Create and push the tag"

if git rev-parse -q --verify "refs/tags/$tag_name" >/dev/null; then
    print_warning "Tag $tag_name already exists."
    if ! confirm "Delete the tag and create it again?"; then
        print_warning "Kept the tag. Stopping."
        exit 0
    fi
    git tag -d "$tag_name"
    print_success "Deleted the local tag $tag_name."
    if git ls-remote --tags origin | awk -v t="refs/tags/$tag_name" '$2 == t { found = 1 } END { exit !found }'; then
        git push origin ":refs/tags/$tag_name"
        print_success "Deleted the remote tag $tag_name."
    fi
    if command -v gh >/dev/null 2>&1 && gh release view "$tag_name" --repo "$repo" >/dev/null 2>&1; then
        print_warning "GitHub release $tag_name exists."
        if confirm "Delete the GitHub release $tag_name?"; then
            gh release delete "$tag_name" --repo "$repo" --yes
            print_success "Deleted the GitHub release $tag_name."
        else
            print_warning "Kept the release. The Release workflow may fail when it makes the release again."
        fi
    fi
fi

confirm "Create tag $tag_name?" || exit 1
git tag "$tag_name"
tag_created=true
print_success "Created tag $tag_name."

echo
confirm "Push the tag to origin? This starts the Release workflow." || exit 0
git push origin "$tag_name"
tag_pushed=true
print_success "Pushed tag $tag_name."

print_step "Next steps"
echo "The Release workflow builds four archives:"
echo "  Linux x86_64, Linux ARM64, macOS Intel and macOS Apple Silicon."
echo "Then it makes a draft release with the archives and SHA256SUMS."
echo
echo "When it finishes:"
echo "  1. Check the Tests run for $tag_name. It is the only run that tests macOS while the repo is private."
echo "  2. Review the draft: https://github.com/$repo/releases"
echo "  3. Publish it."
echo
print_success "Release $new_version is on its way."
