This page describes how to mechanically make releases of DiracX and extensions. See the [reference](../reference/making-releases.md) documentation for more details about how releases are made.

# How to make a new DiracX release

Execute the following points in the presented order.

1. Find the `release-please` [pull request](https://github.com/DIRACGrid/diracx/pulls?q=is%3Apr+is%3Aopen+%22chore%28main%29%3A+release%22) for your release. If you can't find it, it means that the currently existing latest release includes already all code changes.

2. Review the release number **and** the content of the changelog

    - If you need to change the release number, follow the [ `release-please` doc](https://github.com/googleapis/release-please?tab=readme-ov-file#how-do-i-change-the-version-number)

    ```bash
    git commit --allow-empty -m "chore: release 0.0.3" -m "Release-As: v0.0.3"
    git push upstream HEAD:main
    ```

    - If you want to update the release notes manually, follow the [`release-please` doc](https://github.com/googleapis/release-please?tab=readme-ov-file#how-can-i-fix-release-notes)

3. Close and reopen the `release-please` PR to run its checks (see the [reference](../reference/making-releases.md#diracx-release)), wait for them to pass, then merge it. The [deployment action](https://github.com/DIRACGrid/diracx/actions/workflows/deployment.yml?query=event%3Apush) creates a **draft** [release](https://github.com/DIRACGrid/diracx/releases). No tag exists yet.

4. As a release manager, publish the draft without changing its target commit.

    Until it is published, `release-please` does not run on pushes to `main`: it cannot see a draft, finds no release for the new version and would build the release PR from the whole history. To stop the release, see [Postpone or skip a release](#postpone-or-skip-a-release): never delete the draft alone.

5. Publishing creates the tag and starts a new [deployment action](https://github.com/DIRACGrid/diracx/actions/workflows/deployment.yml?query=event%3Arelease). Another release manager approves its `pypi` deployment; the packages then go to PyPI and the images to `ghcr.io`. If a job fails, see [If the publish fails](#if-the-publish-fails).

6. Renovate opens a pull request in `diracx-charts` for the new version. Once it is merged, check that the [CI](https://github.com/DIRACGrid/diracx-charts/actions/workflows/chart-ci.yml) in `diracx-charts` is successful

7. On the Monday after the release, the [vulnerability scan](https://github.com/DIRACGrid/diracx/actions/workflows/vulnerabilities.yml) (Trivy) scans the released images. The release manager who published looks at its [alerts](https://github.com/DIRACGrid/diracx/security/code-scanning?query=is%3Aopen+tool%3ATrivy) and opens an issue for each critical or high finding.

At this stage, there is a new `diracx` and `diracx-chart` release.

## Postpone or skip a release

The draft is the last point where a release can be stopped: nothing is published and the tag does not exist yet.

- **Postpone**: leave the draft as it is. `release-please` waits, merges to `main` continue, and the next release pull request appears once the draft is published.
- **Skip** (for example, a bug found before publishing):
    1. Delete the draft release.

    2. Revert the `chore(main): release X` commit with a pull request. The revert puts `.release-please-manifest.json` and `CHANGELOG.md` back to the last published release. Title the pull request `chore: skip release X`: the title becomes the commit message on `main`.

        ```bash
        git switch -c skip-release-X upstream/main
        git revert <sha of the chore(main): release X commit>
        git push origin skip-release-X
        ```

    3. `release-please` then proposes version `X` again, with everything merged since the last published release. Reusing `X` is fine: it was never published.

Do both steps 1 and 2. With the draft deleted but the commit not reverted, the manifest still names `X`, `release-please` finds no release for it and builds the next release pull request from the whole history.

## If the publish fails

Retry, don't repair: a published tag is never fixed or published a second time.

- **Retry** when the failure is temporary (a PyPI or `ghcr.io` error, a timeout, an approval that came too late): use **Re-run failed jobs** on the same run. The re-run publishes what the original run built: the same wheels and sdists (files already on PyPI are skipped) and the same image digests, so nothing is rebuilt or replaced.
- **Release the next patch version** in every other case: the fix needs a change to the code or to `deployment.yml`, or the run is older than 30 days and its build artifact is gone. A re-run uses the workflow of the tagged commit, so it cannot pick up a fix.

To abandon version `X` and release `X+1`:

1. On PyPI, yank version `X` of every `diracx` package that has it, so that `pip` does not install it next to other versions of the sibling packages.

2. Edit the GitHub release `X`: start its notes with "Not published, see `X+1`" and make sure it is not marked as the latest release. The tag stays: releases are immutable.

3. Do not merge the Renovate pull request for `X` in `diracx-charts`, if there is one.

4. Merge the fix, then ask for the next version, since a `ci:` or `docs:` fix alone does not make `release-please` propose one:

    ```bash
    # e.g. 0.8.0 failed
    git commit --allow-empty -m "chore: release 0.8.1" -m "Release-As: v0.8.1"
    git push upstream HEAD:main
    ```

5. `release-please` writes the changelog of `X+1` from `X` onward: [edit the release notes](https://github.com/googleapis/release-please?tab=readme-ov-file#how-can-i-fix-release-notes) to add the changes of `X`, which users never received. Then continue the release from step 3 of [How to make a new DiracX release](#how-to-make-a-new-diracx-release).

# How to make a new DiracX-Web release

Execute the following points in the presented order.

1. Find the `release-please` [pull request](https://github.com/DIRACGrid/diracx-web/pulls?q=is%3Apr+is%3Aopen+%22chore%28main%29%3A+release%22) for your release. If you can't find it, it means that the currently existing latest release includes already all code changes.

2. Review the release number **and** the content of the changelog

    - If you need to change the release number, follow the [`release-please` doc](https://github.com/googleapis/release-please?tab=readme-ov-file#how-do-i-change-the-version-number)

    ```bash
    git commit --allow-empty -m "chore: release 0.0.3" -m "Release-As: v0.0.3"
    git push upstream HEAD:main
    ```

    - If you want to update the release notes manually, follow the [`release-please` doc](https://github.com/googleapis/release-please?tab=readme-ov-file#how-can-i-fix-release-notes)

3. Merge the `release-please` PR

4. Check the [deployment action](https://github.com/DIRACGrid/diracx-web/actions/workflows/deployment.yml?query=event%3Apush)

5. When the above is finished, check that the [CI](https://github.com/DIRACGrid/diracx-charts/actions/workflows/chart-ci.yml) in `diracx-charts` is successful

At this stage, there is a new `diracx-web` release and `diracx-chart` release.

## Making the extension release

Making a release of an extension depends on how the extension has been set up. Below are recommended workflows:

=== "Generic GitLab"

    1. Ensure any desired merge requests have been merged.
    2. Ensure the `pyproject.toml` contains the desired DiracX dependency
        - If it does not, run the pipeline schedule to run renovate, which should trigger a merge request to update the version.
        - Merge the renovate-generated MR.
    3. Create tag (and optionally [release](<>)) for your extension
    4. Updates to extension's "charts" repo will be pushed automatically or via merge requests depending on your setup.

=== "LHCb"

    - The LHCb installation follows the "Generic GitLab" workflow.
    - The renovate job runs every Monday at 22:10 UTC. It can be manually triggered [here](https://gitlab.cern.ch/lhcb-dirac/lhcbdiracx/-/pipeline_schedules).
    - A new DiracX chart comes as a Renovate [merge request](https://gitlab.cern.ch/lhcb-dirac/lhcbdiracx-charts/-/merge_requests) in `lhcbdiracx-charts`, one per branch, reviewed by hand. Merge it **before** tagging `lhcbdiracx`: the tag pipeline publishes no image until both branches use the DiracX chart whose `appVersion` is the DiracX version pinned by `lhcbdiracx`.
    - For a new `lhcbdiracx` tag, Renovate updates the images in `lhcbdiracx-charts`. The `lhcbdiracx-cert` branch takes them at once, which deploys certification (see the [pipelines](https://gitlab.cern.ch/lhcb-dirac/lhcbdiracx-charts/-/pipelines?page=1&scope=all&ref=lhcbdiracx-cert)). Production is deployed when the merge request against the `lhcbdiracx` branch is merged.
