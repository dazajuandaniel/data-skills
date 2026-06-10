#!/usr/bin/env python3
"""Validate every skill's YAML frontmatter and check it against marketplace.json.

Run from the repo root. Exits non-zero (failing CI) if anything is invalid.
"""

import json
import re
import sys
from pathlib import Path

import yaml

KEBAB = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")
errors = []


def check(condition, message):
    if not condition:
        errors.append(message)


# --- Validate each skill's frontmatter ------------------------------------
skills = sorted(p for p in Path("skills").rglob("*") if p.name.lower() == "skill.md")
names = {}

for path in skills:
    text = path.read_text(encoding="utf-8")
    if not text.startswith("---"):
        errors.append(f"{path}: missing YAML frontmatter")
        continue

    front = yaml.safe_load(text.split("---", 2)[1]) or {}
    name = front.get("name", "")
    description = front.get("description", "")
    folder = path.parent.name

    check(name, f"{path}: missing `name`")
    check(description, f"{path}: missing `description`")
    check(KEBAB.match(name or ""), f"{path}: `name` must be kebab-case (got {name!r})")
    check(name == folder, f"{path}: `name` {name!r} must match folder {folder!r}")
    check(len(name) <= 64, f"{path}: `name` exceeds 64 chars")
    check(len(description) <= 1024, f"{path}: `description` exceeds 1024 chars")
    names[name] = path

# --- Check listed skills in marketplace.json actually exist ----------------
marketplace = json.loads(Path(".claude-plugin/marketplace.json").read_text())
for plugin in marketplace.get("plugins", []):
    for skill_dir in plugin.get("skills", []):
        folder = Path(skill_dir).name
        check(folder in names, f"marketplace.json lists unknown skill: {skill_dir}")

# --- Report ----------------------------------------------------------------
if errors:
    for e in errors:
        print(f"::error::{e}")
    sys.exit(1)

print(f"All {len(skills)} skill(s) passed validation.")
