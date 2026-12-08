# Skill contract

A shipped skill is a directory under `skills/` that an agent can follow
without asking questions. `scripts/check_skills.py` enforces the mechanical
part in CI; this page states the intent behind each rule.

## Required shape

```
skills/<name>/
  SKILL.md          frontmatter plus a level-one heading
  references/*.md   optional, loaded only when the skill says so
  assets/**         optional examples an agent may copy
```

`SKILL.md` starts with a `---` block:

```yaml
---
name: <name>            # must equal the directory name
description: <40-600 characters, says "Use when …" or "Use for …">
---
```

## Rules and why

| Rule | Reason |
| --- | --- |
| `name` equals the directory | Agents address skills by name; a mismatch means the skill cannot be selected reliably. |
| `description` names the trigger | It is the only text an agent sees before loading the body. Descriptions that only describe the topic are not selectable. |
| A level-one heading exists | Some clients render the body as a document; a missing heading breaks the outline they build. |
| Every relative link resolves | A broken link is unrecoverable for an agent that is already following the skill. Links are resolved relative to the file that contains them. |
| No credential-shaped strings in assets | Examples ship placeholders. A real token in a shipped asset is a leak, and a check that only reads them for looks is not a check. |
| Placeholders, not live endpoints | The same skill is copied into machines with different CueMesh homes and ports. |

## What the checker does not do

It does not judge whether the instructions are correct or safe. That is the
reviewer's job, and the reason every skill change is a normal pull request.

Run it locally:

```bash
python scripts/check_skills.py
```

The CI job fails on any violation and prints the file and the rule.
