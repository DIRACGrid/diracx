# Making and deploying releases

!!! warning "Version compatibility"

    DiracX should be upgraded before upgrading legacy DIRAC installations.

The versioning of `DIRAC`, `DIRACCommon`, `diracx`, `diracx-charts` and all the extensions are linked to one another.

## Dependencies between diracx, DIRAC and DIRACCommon

Both `DIRAC` and `diracx` depend on `DIRACCommon`. However, `DIRACCommon` is in the same repository as `DIRAC`, and versioned together. This means that if we need to move code from `DIRAC` to `DIRACCommon` such that it is usable by `diracx`, we need first a new release of `DIRAC` and `DIRACCommon` just moving the code, before being able to use it in `diracx`.

The releases of `DIRAC` and `DIRACCommon` are managed as they have always been, and are described in the `DIRAC` documentation

## Dependencies between diracx and diracx-charts

`diracx-charts` has a version number, as well as an `appversion`, which corresponds to the `diracx` version. This means that a new release of `diracx` requires a new `diracx-charts` release, which will update:

- the diracx-charts version
- the AppVersion
- the container versions

Renovate, configured in `diracx-charts`, detects the new `diracx` images and opens a pull request in `diracx-charts` with these changes. Once merged, it results in a new `diracx-charts` release.

## Dependencies between diracx, diracx-web and diracx-charts

The `diracx-web` version is only very loosely coupled with the `diracx` version.
A new `diracx-web` release leads, through the same Renovate pull request mechanism, to a new `diracx-charts` release updating:

- the chart version
- the container versions
- NOT the AppVersion

It does not bump the AppVersion because it refers to the `diracx` version, which is more relevant.

```mermaid
flowchart LR
    subgraph diracx-block["diracx"]
        diracx-charts("diracx-charts")
        diracx("diracx")
        diracx-web("diracx-web")
    end


    diracx -->|Renovate PR| diracx-charts
    diracx-web -->|Renovate PR| diracx-charts

    linkStyle 0 stroke: blue
    linkStyle 1 stroke: blue

```

## diracx release

Releases are managed by `ReleasePlease`, which runs in the deployment workflow with the job's own `GITHUB_TOKEN`. It keeps the release pull request up to date and, once that is merged, creates a **draft** GitHub release.

!!! info "Why a draft release?"

    No release credential is stored anywhere: CI uses only its short-lived `GITHUB_TOKEN`, and PyPI trusted publishing. That token cannot create tags (only release managers may), so release-please creates a **draft** release, which has no tag. A release manager publishes the draft: this creates the tag and starts the jobs that publish to PyPI (through the `pypi` environment, approved by a second release manager) and to `ghcr.io`.

    Letting CI create the tag would remove the draft step, but it needs a release credential stored in the repository or the organization, which is what this design avoids.

    release-please finds the previous release by its tag. While the draft is not published, it would find none and build the next release pull request from the whole history, so the deployment workflow skips `ReleasePlease` until the draft is published. Publishing runs it again, and the next release pull request includes everything merged in between. To drop a draft without publishing it, delete it **and** revert its release commit (see [Postpone or skip a release](../how-to/make-a-release.md#postpone-or-skip-a-release)). Deleting the draft alone leaves the manifest on a version that has no release, so release-please would again build from the whole history.

    Changes made with `GITHUB_TOKEN` trigger no workflows, so no CI runs on the release pull request. release-please updates that pull request after every merge to `main`, and each update removes its checks. To get checks, close and reopen it **right before merging**, then wait for them to pass.

    What each safeguard prevents:

    - **A second release manager approves `pypi`**, and cannot be the one who published the draft: no single person or stolen account can publish a release.
    - **Only the `publish` job runs in the `pypi` environment**, the only one PyPI accepts uploads from: code run while building cannot publish.
    - **Packages and images are built once**, before the approval, and only those files and image digests are published: a re-run cannot mix two builds in one version.
    - **Releases and tags are immutable**, and a release image tag is never moved: everyone who installs version `X` gets the same files.

A new release creates:

- a [github release](https://github.com/DIRACGrid/diracx/releases)
- a [pypi release](https://pypi.org/project/diracx/)
- new [docker images](https://github.com/DIRACGrid/diracx/)

The release runs in this order. The packages and the images are built once, before the second release manager approves, and only those files and digests are published (see [If the publish fails](../how-to/make-a-release.md#if-the-publish-fails)).

```mermaid
sequenceDiagram
    autonumber
    actor M as Maintainer
    actor RM1 as Release manager 1
    actor RM2 as Release manager 2
    participant GH as diracx CI
    participant PyPI
    participant GHCR as ghcr.io
    participant Charts as diracx-charts

    rect rgba(127, 127, 127, 0.12)
        Note over M,GHCR: No package or image tag is public before step 8
        M->>GH: merge the release PR
        GH->>GH: release-please creates a draft release (no tag)
        RM1->>GH: publish the draft: creates tag vX
        par build once
            GH->>GH: build wheels and sdists (diracx-dist artifact)
        and
            GH->>GHCR: build the 3 images, push by digest only, attest
        end
        GH-->>RM2: pypi environment waits for approval
        RM2->>GH: approve (not the person who published)
    end
    GH->>PyPI: publish the diracx-dist files
    GH->>GHCR: release-tags: services, tasks, then client :vX on those digests
    Charts->>GHCR: Renovate sees client:vX
    Charts->>Charts: chart bump PR, reviewed and merged, chart published
```

### Force version number

You can force a specific version number following the [doc](https://github.com/googleapis/release-please?tab=readme-ov-file#how-do-i-change-the-version-number)

```bash
git commit --allow-empty -m "chore: release 0.0.3" -m "Release-As: v0.0.3"
git push upstream HEAD:main
```

## diracx-web release

Releases are managed by `ReleasePlease`, which runs in the deployment workflow with the job's own `GITHUB_TOKEN`. A tag created with that token triggers no other workflow, so the release jobs run in the same workflow, after `ReleasePlease`.

A new release creates:

- a [github release](https://github.com/DIRACGrid/diracx-web/releases)
- an [npm release](https://www.npmjs.com/package/@dirac-grid/diracx-web-components) for `diracx-web-components`: CI stages the version, and a maintainer approves it on npm (2FA) before it is published
- new [docker images](https://github.com/DIRACGrid/diracx-web/)
- updated [Storybook documentation](https://diracgrid.github.io/diracx-web/) on GitHub Pages

## diracx-charts releases

Every commit in `master` that changes the chart publishes a new chart version. The chart is pushed to the `ghcr.io` registry, at `oci://ghcr.io/diracgrid/diracx-charts/diracx` ([package page](https://github.com/DIRACGrid/diracx-charts/pkgs/container/diracx-charts%2Fdiracx)).

No git tag and no GitHub release are created for a chart version: the version is the one in `diracx/Chart.yaml` at that commit. Unlike the other releases, no release manager is involved: merging the pull request publishes the chart.

!!! note "The former chart repository"

    Until version 1.1.20 the chart was published on `https://charts.diracgrid.org/`. That address no longer receives new versions.

The pull requests updating the chart for new `diracx` and `diracx-web` releases are opened by Renovate (see `renovate.json` in `diracx-charts`). Patch releases are marked for automerge, minor and major releases wait for a review. The `diracx-charts` ruleset requires an approving review on every pull request, so a maintainer still has to approve each of them before it merges.
