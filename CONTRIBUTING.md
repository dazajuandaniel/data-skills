# Contributing a New Skill

## Workflow

### 1. Create the folder

```bash
mkdir -p skills/my-new-skill
```

Folder name: lowercase, hyphens, descriptive (e.g., `sql-optimizer`, `brand-voice`). It must match the `name` field in the frontmatter.

### 2. Write SKILL.md

Every skill needs a `SKILL.md` with YAML frontmatter:

```markdown
---
name: my-new-skill
description: What it does AND when to use it. Be specific and a little "pushy" — list trigger phrases and contexts, because agents tend to under-trigger skills. End with what NOT to use it for if there's risk of confusion.
---

# My New Skill

Instructions written for the agent (imperative voice).
```

Guidelines:

- **The description is the triggering mechanism.** All "when to use this" information goes in the description, not the body — the body is only loaded *after* the skill triggers.
- **Keep SKILL.md under ~500 lines.** Move long material into `references/` and link to it with guidance on when to read it ("For the full type table, see `references/types.md`").
- **Use progressive disclosure**: metadata (always in context) → SKILL.md body (loaded on trigger) → references/scripts/assets (loaded on demand).
- **Scripts** go in `scripts/` for deterministic, repetitive operations the agent should execute rather than reinvent.
- **Assets** go in `assets/` for files used in outputs (templates, fonts, logos).

### 3. Test it locally

```bash
# Symlink into your personal Claude Code skills directory
ln -s "$(pwd)/skills/my-new-skill" ~/.claude/skills/my-new-skill
```

Then open Claude Code and try 3–5 prompts that *should* trigger the skill and a couple that *shouldn't*. Refine the description until triggering is reliable.

### 4. Register it

- Add a row to the **Available skills** table in `README.md`.
- Add a per-skill plugin entry to `.claude-plugin/marketplace.json` so users can install just this skill:

```json
{
  "name": "my-new-skill",
  "source": "./",
  "description": "Same description as the frontmatter, shortened",
  "version": "1.0.0",
  "strict": false,
  "skills": ["./skills/my-new-skill"]
}
```

Note: `source` stays `"./"` (the repo root) — the skill's location goes in the `skills` array. The `all-skills` bundle picks the new skill up automatically.

### 5. Commit and push

```bash
git checkout -b add-my-new-skill
git add skills/my-new-skill README.md
git commit -m "feat: add my-new-skill"
git push -u origin add-my-new-skill
```

Open a PR; CI validates the frontmatter automatically.

### 6. Users update

Anyone who installed via the marketplace gets the new skill with:

```
claude plugin update all-skills@my-agent-skills
```

## Checklist before merging

- [ ] `SKILL.md` exists with valid `name` and `description` frontmatter
- [ ] `name` matches the folder name
- [ ] Description states what the skill does *and* when to trigger it
- [ ] SKILL.md body < 500 lines; long content moved to `references/`
- [ ] Tested locally with realistic prompts
- [ ] README table updated
