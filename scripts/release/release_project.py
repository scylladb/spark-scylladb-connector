"""Version metadata of this SBT project, matching what `make release-prepare` writes."""

import re

REPOSITORY = "scylladb/spark-scylladb-connector"
BRANCH = "scylla-4.x"
VERSION = r"(?:0|[1-9][0-9]*)(?:[.](?:0|[1-9][0-9]*)){2}"
TAG_PREFIX = "v"
PATH = "version.sbt"


class VersionError(ValueError):
    pass


def numbers(version):
    return tuple(int(part) for part in re.findall(r"[0-9]+", version))


def tags(version):
    return [TAG_PREFIX + version]


def current_version(source):
    match = re.fullmatch(r'ThisBuild / version := "(' + VERSION + r'(?:-SNAPSHOT)?)"\n',
                         source.read(PATH).decode())
    if not match:
        raise VersionError(f"Expected exactly one project version in {PATH}.")
    return match[1]


def release_version(source):
    """Return the version released at source, or None during development."""
    version = current_version(source)
    return None if version.endswith("-SNAPSHOT") else version


def edits(version):
    return {PATH: f'ThisBuild / version := "{version}"\n'.encode()}


def release_edits(source, version):
    current = current_version(source)
    if not current.endswith("-SNAPSHOT"):
        raise VersionError("Merge the next -SNAPSHOT version before preparing another release.")
    if numbers(version) < numbers(current):
        raise VersionError(f"Release version must not be below {current}.")
    return edits(version)


def development_edits(source, version):
    current = current_version(source)
    if not re.fullmatch(VERSION + "-SNAPSHOT", version) or numbers(version) <= numbers(current):
        raise VersionError(f"Use a -SNAPSHOT version above {current}.")
    return edits(version)
