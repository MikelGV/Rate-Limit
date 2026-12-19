# Git flow

RateLimit uses a lightweight git-flow: two long-lived branches, short-lived branches for work, and annotated SemVer tags for releases. `dev` is the develop branch.

A fresh clone can configure the matching `gitflow.*` values for a `git-flow` CLI with:

```sh
git config gitflow.branch.master main
git config gitflow.branch.develop dev
git config gitflow.prefix.feature feature/
git config gitflow.prefix.release release/
git config gitflow.prefix.hotfix hotfix/
git config gitflow.prefix.versiontag v
```

## Branches

| Branch | Base | Merges into | Purpose |
|---|---|---|---|
| `main` | — | — | Release history. Only receives release and hotfix merges; every release is tagged here. |
| `dev` | — | — | Integration. Finished features land here and release/hotfix work starts here. |
| `feature/<slug>` | `dev` | `dev` | One piece of work. |
| `release/<version>` | `dev` | `main`, then `main` back into `dev` | Stabilise a version; only release fixes belong here. |
| `hotfix/<version>` | `main` | `main`, then `main` back into `dev` | Urgent fix to a released version. |

Keep `main` an ancestor of `dev` by merging `main` back into `dev` after every release or hotfix. Do not merge `dev` straight into `main`; go through a release branch (or a hotfix branch for an urgent fix).

## Versions and tags

- Versions follow SemVer: `vMAJOR.MINOR.PATCH` (for example `v0.1.0`). Before `1.0.0`, minor (`0.y`) carries features and fixes carry patch (`0.y.z`); from `1.0.0`, standard SemVer applies.
- Tags are annotated and created on `main` at the release merge. They are the version record — there is no separate version file to bump.
- Published tags are immutable. Never move or delete a tag that has been pushed; ship the correction as the next patch version.

## Recipes

### Feature

```sh
git switch dev
git pull --ff-only
git switch -c feature/<slug>
# commit work
git switch dev
git merge --no-ff feature/<slug>
git branch -d feature/<slug>
git push origin dev
```

With GitHub PRs, push `feature/<slug>` and open a PR into `dev` instead of merging locally.

### Release

```sh
git switch dev
git pull --ff-only
git switch -c release/<version>
# stabilise; commit release fixes only
git switch main
git pull --ff-only
git merge --no-ff release/<version>
git tag -a v<version> -m "v<version>"
git push origin main v<version>
git switch dev
git merge --no-ff main
git branch -d release/<version>
git push origin dev
```

With GitHub PRs, push `release/<version>` and open a PR into `main`; after it merges, fetch, tag `main`, push the tag, and merge `main` into `dev`.

### Hotfix

```sh
git switch main
git pull --ff-only
git switch -c hotfix/<version>
# commit the fix
git switch main
git merge --no-ff hotfix/<version>
git tag -a v<version> -m "v<version>"
git push origin main v<version>
git switch dev
git merge --no-ff main
git branch -d hotfix/<version>
git push origin dev
```

With GitHub PRs, push `hotfix/<version>` and open a PR into `main`; after it merges, fetch, tag `main`, push the tag, and merge `main` into `dev`.

## Current state

- `v0.1.0` is the initial release, tagged on `main` at the gateway walking skeleton.
