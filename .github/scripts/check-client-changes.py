"""Fails when ratchet-server's CLIENT-CHANGES.md has entries newer than the one this SDK reviewed.

Usage: check-client-changes.py CLIENT-CHANGES.md .github/client-changes.reviewed

An entry heading is "### <date> · <commit> · <kind>: <title>", newest first. Entries are compared
without the commit field, because a new entry says "(this commit)" until it is filled in.

A newer entry whose impact is plainly none ("Impact: none." with nothing but a new sentence after
it) needs no SDK work and does not fail the check. Any other impact does, also "none for an SDK
that ...", which holds only under a condition that somebody has to check, and so does an entry
that names no impact.
"""

import re
import sys

SEP = " · "
IMPACT = re.compile(r"\bImpact:\s*(.*)", re.IGNORECASE)
NONE = re.compile(r"none(\.|$)", re.IGNORECASE)


def key(heading):
    fields = heading[len("### ") :].strip().split(SEP)
    return SEP.join([fields[0]] + fields[2:]) if len(fields) >= 3 else SEP.join(fields)


def impact_is_none(body):
    """True when the first "Impact:" of an entry's lines says none without a condition."""
    for line in body:
        found = IMPACT.search(line)

        if found:
            return NONE.match(found.group(1).strip()) is not None

    return False


def main(changes_path, reviewed_path):
    with open(changes_path, encoding="utf-8") as f:
        lines = f.read().splitlines()

    start = lines.index("## Changes") if "## Changes" in lines else 0
    entries = []
    bodies = []

    for line in lines[start:]:
        if line.startswith("### "):
            entries.append(line)
            bodies.append([])
        elif entries:
            bodies[-1].append(line)

    with open(reviewed_path, encoding="utf-8") as f:
        reviewed = [
            line.strip() for line in f if line.strip() and not line.startswith("#")
        ]

    if len(reviewed) != 1:
        print(f"::error::{reviewed_path} must hold exactly one entry, found {len(reviewed)}")
        return 1

    keys = [key(e) for e in entries]

    if reviewed[0] not in keys:
        print(
            f"::error::the reviewed entry is not in the server's CLIENT-CHANGES.md (was it "
            f"reworded?): {reviewed[0]}"
        )
        return 1

    count = keys.index(reviewed[0])
    newer = [e for e, body in zip(entries[:count], bodies) if not impact_is_none(body)]
    harmless = [e for e, body in zip(entries[:count], bodies) if impact_is_none(body)]

    if harmless:
        print(f"Newer than the reviewed entry, with impact none ({len(harmless)}):")

        for e in harmless:
            print(f"  {e[len('### '):]}")

    if newer:
        print(
            f"::error::ratchet-server has {len(newer)} CLIENT-CHANGES.md "
            f"{'entry' if len(newer) == 1 else 'entries'} this SDK has not dealt with. Do the SDK "
            f"work, then put the newest entry in {reviewed_path}."
        )

        for e in newer:
            print(f"  {e[len('### '):]}")

        return 1

    print(f"Up to date with CLIENT-CHANGES.md: {reviewed[0]}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
