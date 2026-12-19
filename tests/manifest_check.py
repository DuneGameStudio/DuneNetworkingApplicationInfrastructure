#!/usr/bin/env python3
"""
What this is
------------
`tests/manifest.json` states the standard set of tests for this solution. A document like that is
only worth its claims while it matches the source, and it can drift without anything noticing: the
compiler, the test runner and the build are all silent about a test that exists but is not listed, or
a listed test that was renamed or deleted along with the feature it covered.

This script is the check. It reads the test methods out of the source (every `[Fact]` / `[Theory]`)
and compares them, per project and per class, against the manifest, then reports every difference in
both directions.

How to run it
-------------
    python3 tests/manifest_check.py            # exit 0 when the manifest matches the source
    python3 tests/manifest_check.py --write    # rewrite the manifest to match, keeping existing prose

`--write` preserves every hand-written purpose/function it already has; entries it has to add are
derived from the test itself (its own doc comment for the purpose, its assertions for the function),
which is honest but terser than a hand-written one. Run it after adding, renaming or deleting a test.
"""
import json, io, re, glob, os, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST = os.path.join(ROOT, "tests", "manifest.json")

ASSERT_RE = re.compile(r'\bAssert\.(\w+)\((.{0,110}?)\)(?:;|$)', re.S)
DOC_RE = re.compile(r'///\s*<summary>(.*?)</summary>', re.S)
CLASS_RE = re.compile(r'(?:public|internal)\s+(?:sealed\s+|partial\s+|abstract\s+)*class\s+(\w+)[^{]*\{')
TEST_RE = re.compile(r'\[(?:Fact|Theory)[^\]]*\]\s*(?:public\s+)?(?:async\s+)?(?:Task|void)\s+(\w+)\s*\(')


def clean(text):
    """Doc comment or code text, as one line of prose.

    A `<see cref="Some.Thing"/>` becomes the thing's own name rather than nothing: deleting it would
    quietly remove the subject from the sentence it was naming.
    """
    text = re.sub(r'<see\s+cref="([^"]+)"\s*/>', lambda m: m.group(1).rsplit('.', 1)[-1], text)
    text = re.sub(r'<see\s+cref="([^"]+)"[^>]*>(.*?)</see>', lambda m: m.group(2), text, flags=re.S)
    text = re.sub(r'<c>(.*?)</c>', r'\1', text, flags=re.S)
    text = re.sub(r'<[^>]+>', ' ', text)
    text = re.sub(r'^\s*///?', '', text, flags=re.M)
    text = re.sub(r'\s+', ' ', text).strip()
    return text


def first_sentence(text):
    parts = re.split(r'(?<=[.!?])\s+', text)
    out = parts[0].strip() if parts else ""
    return out if len(out) >= 12 else text.strip()


def source_tests():
    """{project: {class: [(method, purpose, function), ...]}} in source order."""
    projects = {}
    for proj_dir in sorted(glob.glob(os.path.join(ROOT, "tests", "*.Tests"))):
        project = os.path.basename(proj_dir)
        classes = projects.setdefault(project, {})
        for path in sorted(glob.glob(os.path.join(proj_dir, "**", "*.cs"), recursive=True)):
            text = io.open(path, encoding="utf-8").read()
            for match in CLASS_RE.finditer(text):
                cls, start = match.group(1), match.end()
                depth, i = 1, start
                while i < len(text) and depth:
                    if text[i] == '{':
                        depth += 1
                    elif text[i] == '}':
                        depth -= 1
                    i += 1
                body = text[start:i]
                found = []
                for tm in TEST_RE.finditer(body):
                    method = tm.group(1)
                    before = body[:tm.start()]
                    doc = DOC_RE.findall(before[max(0, len(before) - 2500):])
                    purpose = clean(doc[-1]) if doc else ""
                    assertions = ["%s(%s)" % (kind, clean(args)) for kind, args in ASSERT_RE.findall(
                        body[tm.start():tm.start() + 2200])][:3]
                    found.append((method, purpose, assertions))
                if found:
                    classes.setdefault(cls, []).extend(found)
    return projects


def load_manifest():
    return json.load(io.open(MANIFEST, encoding="utf-8"))


def compare(manifest, projects):
    listed = {}
    for project in manifest["testProjects"]:
        listed[project["name"]] = {c["name"]: {t["name"]: t for t in c.get("tests", [])}
                                   for c in project.get("testClasses", [])}
    problems = []
    for project, classes in projects.items():
        for cls, methods in sorted(classes.items()):
            entry = listed.get(project, {}).get(cls)
            if entry is None:
                problems.append("class not in manifest: %s / %s (%d tests)" % (project, cls, len(methods)))
                continue
            names = {m[0] for m in methods}
            for gone in sorted(set(entry) - names):
                problems.append("manifest lists a test that does not exist: %s / %s / %s" % (project, cls, gone))
            for fresh in sorted(names - set(entry)):
                problems.append("test not in manifest: %s / %s / %s" % (project, cls, fresh))
    for project, classes in listed.items():
        if project not in projects:
            problems.append("manifest lists a test project that does not exist: %s" % project)
            continue
        for cls in sorted(classes):
            if cls not in projects[project]:
                problems.append("manifest lists a test class that does not exist: %s / %s" % (project, cls))
    return problems


def word_prose(method):
    """Fallback purpose when a test has no doc comment: the name read as a sentence.

    Underscores are the boundary the name itself means ("subject_claim"), so they survive as the
    sentence break; a run of capitals (RST, FIN, MaxPeers) stays one word.
    """
    def words(text):
        return re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", text)

    parts = [words(part) for part in method.split("_")]
    return ": ".join([parts[0].capitalize()] + [part.lower() for part in parts[1:]]) if len(parts) > 1 \
        else parts[0].capitalize()


def rewrite(manifest, projects):
    kept, added = 0, 0
    by_name = {p["name"]: p for p in manifest["testProjects"]}
    new_projects = []
    for project in sorted(projects):
        old_classes = {c["name"]: c for c in by_name.get(project, {}).get("testClasses", [])}
        classes = []
        for cls in sorted(projects[project]):
            old = old_classes.get(cls)
            old_tests = {t["name"]: t for t in (old.get("tests", []) if old else [])}
            tests = []
            for method, purpose, assertions in projects[project][cls]:
                prior = old_tests.get(method)
                # Entries this script wrote are re-derived (its prose shape is recognisable, and a
                # stale derived entry is worth regenerating when the generator improves); everything
                # hand-written is kept exactly as it stands.
                derived = prior and str(prior.get("purpose", "")).startswith("///") or \
                          prior and str(prior.get("function", "")).startswith("Assertions: ")
                if prior and prior.get("purpose") and not derived:
                    tests.append(prior)
                    kept += 1
                    continue
                tests.append({
                    "name": method,
                    "purpose": first_sentence(purpose) if purpose else word_prose(method),
                    "function": ("Assertions: " + "; ".join(assertions)) if assertions
                                else "Runs the scenario the name states and asserts inside it",
                })
                added += 1
            classes.append({"name": cls,
                            "category": (old.get("category") if old else None) or "General",
                            "tests": tests})
        entry = by_name.get(project, {"name": project})
        entry["testClasses"] = classes
        new_projects.append(entry)
    manifest["testProjects"] = new_projects
    manifest["comment"]["last_updated"] = "2026-12-19"
    manifest["comment"]["verified_by"] = (
        "python3 tests/manifest_check.py — it compares every [Fact]/[Theory] in the source against "
        "this file, in both directions. Run it after adding, renaming or deleting a test; the file is "
        "only authoritative while that script is silent.")
    manifest["comment"]["note"] = (
        "Entries dated by the 2026-12-19 resynchronisation were derived from the test itself (its own "
        "doc comment for the purpose, its assertions for the function) rather than written by hand, so "
        "they are accurate but terser than the older prose. Tighten any of them freely; the names and "
        "the set are what the check enforces.")
    return kept, added


def main():
    write = "--write" in sys.argv
    manifest = load_manifest()
    projects = source_tests()
    if write:
        kept, added = rewrite(manifest, projects)
        io.open(MANIFEST, "w", encoding="utf-8").write(json.dumps(manifest, indent=2) + "\n")
        print("manifest rewritten: %d entries kept, %d added" % (kept, added))
    problems = compare(manifest if not write else load_manifest(), projects)
    for problem in problems:
        print("MISMATCH:", problem)
    print("manifest_check: %d mismatch(es)" % len(problems))
    return 1 if problems else 0


sys.exit(main())
