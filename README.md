# Data Agent Skills

A personal collection of skills useful for Data Engineering tasks

## Repository structure

```
.
├── README.md                      # This file
├── CONTRIBUTING.md                # How to add a new skill
├── .claude-plugin/
│   └── marketplace.json           # Makes this repo installable as a Claude Code plugin marketplace
├── .github/workflows/
│   └── validate-skills.yml        # CI: validates every skill's frontmatter on each PR
└── skills/    
    └── <your-next-skill>/         # One folder per skill
        └── SKILL.md
```

## Installing skills from this repo

### Claude Code (recommended)

Register this repo as a plugin marketplace, then install the skill bundle:

```
/plugin marketplace add YOUR_USERNAME/YOUR_REPO
/plugin install SKILL@YOUR_REPO_MARKETPLACE_NAME
```

Update later with `claude plugin update SKILL@YOUR_REPO_MARKETPLACE_NAME`.

### Claude Code (manual, single skill)

Copy any skill folder into your skills directory:

```bash
# Personal (all projects)
git clone https://github.com/YOUR_USERNAME/YOUR_REPO.git /tmp/agent-skills
cp -r /tmp/agent-skills/skills/data-ingestion ~/.claude/skills/

# Or project-scoped
cp -r /tmp/agent-skills/skills/data-ingestion .claude/skills/
```

### Claude.ai / Claude apps

Zip a skill folder (the zip must contain the folder with SKILL.md at its root) and upload it under **Settings → Capabilities → Skills**.

### Claude API

Upload the skill via the Skills API and reference it in your requests. See the [Agent Skills API docs](https://docs.claude.com/en/docs/agents-and-tools/agent-skills/overview).

## Available skills

| Skill | Description |
|---|---|
| [data-ingestion](skills/data-ingestion/) | Data Ingestion and Raw Layer Best Practices |

## Adding a skill

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License
See LICENSE file
