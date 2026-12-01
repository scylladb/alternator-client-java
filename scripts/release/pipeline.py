"""Select a release version and preview its POM without publishing or signing."""

import difflib
import os
from pathlib import Path
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
VERSION = re.compile(r"(?:v)?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
NS = {"m": "http://maven.apache.org/POM/4.0.0"}


def select_version(requested, tags, pom):
    parsed = [tuple(map(int, match.groups())) for tag in tags
              if (match := VERSION.fullmatch(tag))]
    latest = max(parsed) if parsed else None
    if requested:
        match = VERSION.fullmatch(requested)
        if not match:
            raise ValueError("Release version must be vX.Y.Z")
        selected = tuple(map(int, match.groups()))
    elif latest:
        selected = (*latest[:2], latest[2] + 1)
    else:
        raise ValueError("Cannot select the next patch: no stable release tag exists")
    if latest and selected <= latest:
        raise ValueError("Release version must be newer than existing release tags")
    return ".".join(map(str, selected))


def preview(version, pom):
    if not VERSION.fullmatch(version) or version.startswith("v"):
        raise ValueError("Preview requires the validated native Maven version")
    # Only the top-level project version changes, preserving POM formatting.
    source = ET.fromstring(pom).findtext("m:version", namespaces=NS)
    if source is None:
        raise ValueError("Project version is missing")
    updated, count = re.subn(r"(<version>)" + re.escape(source) + r"(</version>)",
                             lambda m: m[1] + version + m[2], pom, count=1)
    if count != 1:
        raise ValueError("Cannot locate project version")
    return "".join(difflib.unified_diff(pom.splitlines(True), updated.splitlines(True),
                                        fromfile="pom.xml", tofile="pom.xml"))


def main():
    pom = (ROOT / "pom.xml").read_text()
    if sys.argv[1:] == ["select-version"]:
        tags = subprocess.run(["git", "tag", "--list"], cwd=ROOT, check=True,
                              capture_output=True, text=True).stdout.splitlines()
        version = select_version(os.environ.get("RELEASE_VERSION", ""), tags, pom)
        if output := os.environ.get("GITHUB_OUTPUT"):
            with open(output, "a") as stream:
                stream.write(f"version={version}\n")
        print(f"Selected release v{version} (Maven version and tag: {version})")
    elif sys.argv[1:] == ["preview"]:
        version = os.environ["RELEASE_VERSION"]
        diff = preview(version, pom)
        summary = (f"## Release preview v{version}\n\n"
                   f"Maven coordinates: `com.scylladb.alternator:load-balancing:{version}`\n\n"
                   f"Native Git tag: `{version}`\n\n"
                   "Validation and CCM integration tests passed. No signing, staging, "
                   "SCM push, or publication performed.\n\n```diff\n" + diff + "```\n")
        print(summary)
        if destination := os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(destination, "a") as stream:
                stream.write(summary)
    else:
        raise ValueError("Expected select-version or preview")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error))
