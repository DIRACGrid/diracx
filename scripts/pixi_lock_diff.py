#!/usr/bin/env python3
"""Summarise how pixi.lock changes between two revisions.

The raw diff of pixi.lock is too large to review, so this lists the packages
which were added, removed, upgraded or downgraded instead.

Usage:
    pixi run lock-diff [--base REF] [--head REF]
        Print the summary as markdown. By default the working tree's pixi.lock
        is compared with the one on origin/main.

In CI the summary is also written as a pull request comment with --comment.
The comment falls back to listing only the downgrades and major version changes
when the full table doesn't fit, linking to --details-url for the rest. The
number of downgraded packages is written to $GITHUB_OUTPUT as ``downgrades``.

A package is listed as explicit if pixi.toml names it, or if one of the local
packages pixi.toml installs from a path requires it in its pyproject.toml.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import tomllib
from collections import defaultdict
from pathlib import Path
from typing import Any

from pixi_diff_to_markdown.diff import generate_output
from pixi_diff_to_markdown.models import ChangeType, Diff, UpdateSpec
from pixi_diff_to_markdown.settings import MergeDependencies, Settings
from rattler import Version

MANIFEST = Path("pixi.toml")
# The name at the start of a PEP 508 requirement
REQUIREMENT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
# Used to find the comment again when updating it
COMMENT_MARKER = "<!-- pixi-lock-diff -->"
# GitHub rejects comments longer than 65536 characters, leave room for the header
MAX_TABLE_LENGTH = 60_000
# Maximum number of entries in each list of the fallback comment
MAX_LIST_ENTRIES = 100
KINDS = ["added", "removed", "upgraded", "downgraded", "rebuilt"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--base", default="origin/main", help="Revision to compare against"
    )
    parser.add_argument(
        "--head", help="Revision to compare, defaults to the working tree"
    )
    parser.add_argument("--summary", type=Path, help="Write the summary to this file")
    parser.add_argument(
        "--comment", type=Path, help="Write a pull request comment to this file"
    )
    parser.add_argument("--details-url", help="Where to find the full summary")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmpdir:
        before = Path(tmpdir) / "before.lock"
        before.write_bytes(read_lock(args.base))
        if args.head:
            after = Path(tmpdir) / "after.lock"
            after.write_bytes(read_lock(args.head))
        else:
            after = Path("pixi.lock")
        result = subprocess.run(  # noqa: S603
            ["pixi-diff", "--manifest-path", str(MANIFEST), str(before), str(after)],  # noqa: S607
            check=False,
            capture_output=True,
            text=True,
        )
    sys.stderr.write(result.stderr)
    if result.returncode != 0:
        sys.exit(result.returncode)
    # pixi-diff only logs this and carries on, listing every package as implicit
    if "Skipping workspace discovery" in result.stderr:
        sys.exit("pixi-diff could not read pixi.toml, see the error above")
    diff_json = json.loads(result.stdout)
    mark_path_requirements_explicit(diff_json, MANIFEST)
    diff = Diff.model_validate(diff_json)
    changes = collect_changes(diff)
    table = ""
    if diff.environment.root:
        table = generate_output(
            diff.environment,
            Settings(**{"merge-dependencies": MergeDependencies.split_explicit}),
        )

    summary = f"{describe_counts(changes)}\n\n{table}".strip()
    print(summary)
    if args.summary:
        args.summary.write_text(summary)
    if args.comment:
        args.comment.write_text(make_comment(changes, table, args.details_url))

    downgrades = changes["downgraded"]
    n_downgraded = len({spec.name for spec in downgrades})
    if downgrades:
        print(f"\n{n_downgraded} downgraded package(s):", file=sys.stderr)
        print("\n".join(format_list(downgrades)), file=sys.stderr)
    if github_output := os.environ.get("GITHUB_OUTPUT"):
        with open(github_output, "a") as fh:
            fh.write(f"downgrades={n_downgraded}\n")


def mark_path_requirements_explicit(diff: dict[str, Any], manifest_path: Path) -> None:
    """Mark the direct requirements of the local packages as explicit.

    pixi-diff only counts what pixi.toml names as explicit. Here that is mostly
    the local packages, installed from a path, so without this every package
    they require would be listed as implicit.
    """
    explicit = path_requirements(manifest_path)
    for environment, platforms in diff["environment"].items():
        names = explicit.get(environment, set())
        for specs in platforms.values():
            for spec in specs:
                if normalise(spec["name"]) in names:
                    spec["explicit"] = True


def path_requirements(manifest_path: Path) -> dict[str, set[str]]:
    """Map each environment to what its path packages require directly."""
    manifest = tomllib.loads(manifest_path.read_text())
    # The top level of the manifest is the default feature, keyed as None
    features = {None: manifest, **manifest.get("feature", {})}
    by_feature = {
        name: {
            requirement
            for spec in feature.get("pypi-dependencies", {}).values()
            if isinstance(spec, dict) and "path" in spec
            for requirement in package_requirements(
                manifest_path.parent / spec["path"], spec.get("extras", [])
            )
        }
        for name, feature in features.items()
    }

    environments = {"default": [], **manifest.get("environments", {})}
    result = {}
    for environment, definition in environments.items():
        if isinstance(definition, list):
            definition = {"features": definition}
        names: set[str | None] = set(definition.get("features", []))
        if not definition.get("no-default-feature", False):
            names.add(None)
        result[environment] = set().union(
            *(by_feature.get(name, set()) for name in names)
        )
    return result


def package_requirements(path: Path, extras: list[str]) -> set[str]:
    """Return what a local package requires, with the given extras."""
    project = tomllib.loads((path / "pyproject.toml").read_text())["project"]
    optional = project.get("optional-dependencies", {})
    requirements = [
        *project.get("dependencies", []),
        *(requirement for extra in extras for requirement in optional.get(extra, [])),
    ]
    return {requirement_name(requirement) for requirement in requirements}


def requirement_name(requirement: str) -> str:
    """Return the normalised name of the package a requirement is for."""
    match = REQUIREMENT_NAME.match(requirement.strip())
    if match is None:
        raise ValueError(f"No package name in requirement {requirement!r}")
    return normalise(match.group())


def normalise(name: str) -> str:
    """Normalise a package name as PEP 503 does."""
    return re.sub(r"[-_.]+", "-", name).lower()


def read_lock(revision: str) -> bytes:
    """Read pixi.lock as it is at the given git revision."""
    result = subprocess.run(  # noqa: S603
        ["git", "show", f"{revision}:pixi.lock"],  # noqa: S607
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        sys.exit(f"Failed to read pixi.lock at {revision}: {result.stderr.decode()}")
    return result.stdout


def classify(spec: UpdateSpec) -> str:
    """Describe a change using one of KINDS."""
    if spec.before is None:
        return "added"
    if spec.after is None:
        return "removed"
    try:
        before = Version(spec.before.version)
        after = Version(spec.after.version)
    except Exception:
        # Packages without a version, such as git dependencies
        return "rebuilt"
    if after > before:
        return "upgraded"
    if after < before:
        return "downgraded"
    return "rebuilt"


def collect_changes(diff: Diff) -> dict[str, dict[UpdateSpec, int]]:
    """Group the changes by kind, counting how many environments each affects.

    The same change appears once per environment and platform, UpdateSpec's
    hash ignores the package hashes so these are merged together.
    """
    changes: dict[str, dict[UpdateSpec, set[str]]] = {
        kind: defaultdict(set) for kind in KINDS
    }
    for environment, platforms in diff.environment.root.items():
        for dependencies in platforms.root.values():
            for spec in dependencies.root:
                changes[classify(spec)][spec].add(environment)
    return {
        kind: {
            spec: len(specs[spec])
            for spec in sorted(specs, key=lambda s: (s.name, s.before_after_str()))
        }
        for kind, specs in changes.items()
    }


def describe_counts(changes: dict[str, dict[UpdateSpec, int]]) -> str:
    counts = {
        kind: len({spec.name for spec in specs}) for kind, specs in changes.items()
    }
    if not any(counts.values()):
        return "No packages changed."
    total = len({spec.name for specs in changes.values() for spec in specs})
    details = ", ".join(f"{n} {kind}" for kind, n in counts.items() if n)
    return f"**{total} package(s) changed:** {details}."


def format_list(specs: dict[UpdateSpec, int]) -> list[str]:
    lines = []
    for spec, n_envs in list(specs.items())[:MAX_LIST_ENTRIES]:
        before, after = spec.before_after_str()
        lines.append(f"- `{spec.name}` {before} → {after} ({n_envs} environment(s))")
    if len(specs) > MAX_LIST_ENTRIES:
        lines.append(f"- … and {len(specs) - MAX_LIST_ENTRIES} more")
    return lines


def make_comment(
    changes: dict[str, dict[UpdateSpec, int]], table: str, details_url: str | None
) -> str:
    lines = [COMMENT_MARKER, "### `pixi.lock` changes", "", describe_counts(changes)]

    if downgrades := changes["downgraded"]:
        lines += [
            "",
            "> [!WARNING]",
            "> This pull request downgrades packages. If that isn't intended, it "
            "usually comes from resolving a `pixi.lock` conflict by keeping this "
            "branch's version, which rolls back changes made on `main`. Take the "
            "lock file from `main` and re-lock instead:",
            ">",
            "> ```bash",
            "> git checkout origin/main -- pixi.lock",
            "> pixi lock",
            "> ```",
            ">",
            "> If the downgrade is intended, explain why in the description and ask "
            "a maintainer to add the `deps: intentional-lock-change` label.",
        ]

    if len(table) <= MAX_TABLE_LENGTH:
        if table:
            lines += ["", table]
        return "\n".join(lines)

    see_details = f"[the job summary]({details_url})" if details_url else "the CI logs"
    lines += ["", f"The full table is too long for a comment, see {see_details}."]
    if downgrades:
        lines += ["", "#### Downgrades", "", *format_list(downgrades)]
    majors = {
        spec: n_envs
        for specs in changes.values()
        for spec, n_envs in specs.items()
        if spec.change_type in (ChangeType.MAJOR_UP, ChangeType.MAJOR_DOWN)
    }
    if majors:
        lines += ["", "#### Major version changes", "", *format_list(majors)]
    return "\n".join(lines)


if __name__ == "__main__":
    main()
