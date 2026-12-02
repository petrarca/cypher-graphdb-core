"""License gate over a Python repo's runtime dependencies (handbook template: copy unchanged).

Policy: standards/sdlc/third-party-licenses.md in the engineering handbook.
Reads `uv export` output on stdin -- the locked set a user installs, without dev
tooling -- and looks each package's license up in the installed metadata of the
running interpreter (so run it with the repo's venv). Fails on strong copyleft
and on a license that cannot be determined; weak copyleft passes, listed.
Standard library only.

Usage (the Taskfile's `licenses` task; add `--extra <name>` per shipped extra):
  uv export --frozen --no-hashes --no-header --no-annotate --no-emit-project \
    | .venv/bin/python scripts/licenses-python.py
"""

import re
import sys
from importlib import metadata

# Strong copyleft, as SPDX ids and trove classifiers; the lookbehind lets LGPL through.
DENIED = re.compile(r"(?<![L\w])A?GPL|GNU (Affero )?General Public|SSPL|EUPL|CC-BY-NC|CC-BY-ND", re.IGNORECASE)
WEAK_COPYLEFT = re.compile(r"LGPL|Lesser General Public|MPL|EPL|Eclipse Public|CDDL", re.IGNORECASE)


def is_denied(lic: str) -> bool:
    """A choice (`A OR B`) passes if one option does; anything with AND is judged as a whole."""
    if " AND " in lic.upper():
        return bool(DENIED.search(lic))
    return all(DENIED.search(option) for option in re.split(r"\s+OR\s+", lic.strip("() "), flags=re.IGNORECASE))


def parse_requirements(text: str) -> list[tuple[str, bool]]:
    """Return (name, platform_specific) per locked requirement line."""
    reqs = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith(("#", "-")):
            continue
        name = re.split(r"[ =<>;\[]", line, maxsplit=1)[0]
        reqs.append((name, ";" in line))
    return reqs


def license_of(dist: metadata.Distribution) -> str:
    """Best available license statement: SPDX expression, classifiers, or a short License field."""
    md = dist.metadata
    if expr := md.get("License-Expression"):
        return expr
    classifiers = [c.removeprefix("License :: ") for c in md.get_all("Classifier") or [] if c.startswith("License ::")]
    if classifiers:
        return " OR ".join(classifiers)  # several classifiers mean a choice of licenses
    text = (md.get("License") or "").strip()
    return text if text and "\n" not in text and len(text) < 80 else ""


def main() -> int:
    failures, notes = [], []
    for name, platform_specific in parse_requirements(sys.stdin.read()):
        try:
            lic = license_of(metadata.distribution(name))
        except metadata.PackageNotFoundError:
            # A marker-guarded dependency (e.g. Windows-only) is absent on other platforms.
            (notes if platform_specific else failures).append(f"{name}: not installed")
            continue
        if not lic:
            failures.append(f"{name}: license unknown")
        elif is_denied(lic):
            failures.append(f"{name}: {lic}")
        elif WEAK_COPYLEFT.search(lic) or DENIED.search(lic):
            notes.append(f"{name}: {lic} (weak copyleft or a choice of licenses, allowed)")
        print(f"{name:28} {lic}")
    for note in notes:
        print(f"note: {note}")
    for failure in failures:
        print(f"FAIL: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
