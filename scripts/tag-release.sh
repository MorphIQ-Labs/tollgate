#!/usr/bin/env sh
# Cut the tag and the GitHub release for the version currently in Cargo.toml.
#
# The version and the changelog section are bumped in an ordinary pull request
# opened by `prepare-release`; this runs on the default branch after that lands.
#
# Idempotent by design, so it is safe to run on every merge and safe to retry a
# failed run. A release is two things, the tag on the remote and the GitHub
# release, and each is checked on its own: a run that pushed the tag and then
# failed is completed by the next one. With both present it does nothing, except
# that a run of the release commit itself still reports the tag, so that
# retrying a run whose answer was lost publishes the crates. Publishing skips
# what is already on crates.io.
#
# Nothing is packaged here, which is deliberate: the tag and the release are
# cut in seconds, and publishing to crates.io is a separate, equally idempotent
# step (`publish-crates.sh`) that can be retried on its own.
set -eu

DRY_RUN="${TAG_RELEASE_DRY_RUN:-0}"

ROOT=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"

if [ "$DRY_RUN" != "1" ]; then
  : "${GH_TOKEN:?GH_TOKEN must allow contents write}"
  : "${GITHUB_REPOSITORY:?}"
  : "${RELEASE_BOT_NAME:?}" "${RELEASE_BOT_EMAIL:?}"
fi

version=$(sed -n 's/^version *= *"\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$version" ] || { echo "tag-release: no [workspace.package] version in Cargo.toml" >&2; exit 1; }
tag="v$version"

# The release workflow publishes only a tag cut or completed in this run, from
# that tag's own commit, so it needs to know which tag that was.
report_released() {
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    echo "released=$tag" >> "$GITHUB_OUTPUT"
  fi
}

# Whether the remote holds the tag. `ls-remote --exit-code` answers 2 for a tag
# it does not hold; any other failure is no answer, and nothing is decided.
tagged=0
status=0
git ls-remote --exit-code --tags origin "refs/tags/$tag" >/dev/null 2>&1 || status=$?
case "$status" in
  0) tagged=1 ;;
  2) ;;
  *)
    if [ "$DRY_RUN" != "1" ]; then
      echo "tag-release: cannot read the tags on origin (git exited $status)" >&2
      exit 1
    fi
    ;;
esac

# A dry run asks nothing of GitHub, so it can say only that the tag exists.
if [ "$DRY_RUN" = "1" ]; then
  if [ "$tagged" = "1" ] || git rev-parse -q --verify "refs/tags/$tag" >/dev/null 2>&1; then
    echo "tag-release: $tag is already tagged; a run would create its release if missing."
    exit 0
  fi
fi

released=0
if [ "$tagged" = "1" ]; then
  # Only "not found" means there is no release. Creating one on any other
  # failure would act on a question that was never answered.
  if answer=$(gh api "repos/$GITHUB_REPOSITORY/releases/tags/$tag" 2>&1); then
    released=1
  else
    case "$answer" in
      *"HTTP 404"*) ;;
      *)
        echo "tag-release: cannot tell whether $tag has a release: $answer" >&2
        exit 1
        ;;
    esac
  fi
fi

if [ "$released" = "1" ]; then
  git fetch -q origin "refs/tags/$tag"
  if [ "$(git rev-parse 'FETCH_HEAD^{commit}')" = "$(git rev-parse HEAD)" ]; then
    echo "tag-release: $tag is already released from this commit."
    report_released
  else
    echo "tag-release: $tag already released; nothing to do."
  fi
  exit 0
fi

# Tag the release commit itself, never HEAD (GL-142). With squash-only merging
# and branch protection requiring the branch to be up to date, the release pull
# request lands as exactly one commit on the first-parent history, whose tree is
# the tree its CHANGELOG section was written from and its checks tested. Later
# commits on the default branch belong to the next release, and
# `prepare-release` already attributes them there. A squash merge appends the
# pull request number to the subject; the unsuffixed form is accepted too.
release_commit=$(git log --first-parent --format='%H %s' HEAD | awk -v wanted="chore: release $tag" '
  {
    hash = $1
    sub(/^[^ ]+ /, "")
    sub(/ \(#[0-9]+\)$/, "")
    if ($0 == wanted) { print hash; exit }
  }
')
[ -n "$release_commit" ] || {
  echo "tag-release: no 'chore: release $tag' commit on the first-parent history; refusing to tag HEAD" >&2
  exit 1
}

# Headings in this repo look like `## [0.5.0](https://...)`; the pattern also
# accepts `## v0.5.0` and `## 0.5.0` so it survives a changelog style change
# rather than silently producing empty release notes.
notes=$(git show "$release_commit:CHANGELOG.md" | awk -v ver="$version" '
  BEGIN { inside = 0 }
  !inside && $0 ~ ("^#+[ \t]+\\[?v?" ver "([^0-9.]|$)") { inside = 1; next }
  inside && $0 ~ "^#+[ \t]+\\[?v?[0-9]" { exit }
  inside { print }
')

if [ -z "$(printf '%s' "$notes" | tr -d '[:space:]')" ]; then
  echo "tag-release: no CHANGELOG.md section found for $version at $release_commit" >&2
  exit 1
fi

if [ "$DRY_RUN" = "1" ]; then
  echo "tag-release: would release $tag at $release_commit"
  exit 0
fi

if [ "$tagged" = "1" ]; then
  # An earlier run pushed the tag and stopped. It is completed only if the tag
  # is where this run would have put it.
  git fetch -q origin "refs/tags/$tag"
  existing=$(git rev-parse 'FETCH_HEAD^{commit}')
  if [ "$existing" != "$release_commit" ]; then
    echo "tag-release: $tag is on $existing, not its release commit $release_commit; refusing to release it" >&2
    exit 1
  fi
  echo "tag-release: $tag is pushed but has no release; creating it"
else
  git config user.name "$RELEASE_BOT_NAME"
  git config user.email "$RELEASE_BOT_EMAIL"
  # Forced, because only the remote's tags count: a tag an earlier run made
  # here and failed to push is replaced.
  git tag -f -a "$tag" -m "$tag" "$release_commit"
  git push origin "refs/tags/$tag"
fi

printf '%s\n' "$notes" | gh release create "$tag" --repo "$GITHUB_REPOSITORY" \
  --verify-tag --title "$tag" --notes-file -
echo "tag-release: released $tag at $release_commit"
report_released
