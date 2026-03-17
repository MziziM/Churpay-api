# CODEX Task Rules

This file defines the execution rules Codex must follow for every ChurPay task.

These rules are lower-level and task-specific.
`AGENTS.md` remains the high-level operating policy.
If these files both exist, Codex must follow both.

---

## 1. Start Safe

Before making any change:

1. create or switch to a task branch
2. state the exact task in one sentence
3. list the exact files to change
4. explain the smallest possible patch
5. stop if the patch is broader than expected

Do not start editing immediately.

---

## 2. Branch Rules

Every task must happen on a dedicated branch.

Branch naming examples:

- `codex/admin-home-polish`
- `codex/admin-church-life-services-fix`
- `codex/super-platform-health-polish`

Do not work directly on:
- `main`
- `master`
- release branches
- production branches

---

## 3. File Scope Rules

Only edit files directly needed for the task.

If unrelated files are already modified:
- do not revert them
- do not include them
- do not "clean them up"
- do not stage them accidentally

Only work on the requested files.

---

## 4. Small Patch Rule

Prefer the smallest safe patch.

Allowed:
- local UI polish
- text changes
- card layout adjustment
- spacing improvements
- small state/visibility fixes
- route-to-tab fixes inside portal UI

Not allowed without explicit approval:
- large refactors
- rewriting whole files
- changing shared architecture
- changing multiple systems in one task

If the diff becomes unexpectedly large, stop and explain why.

---

## 5. Commit Discipline

Use small commits.

Preferred structure:
1. baseline checkpoint if needed
2. feature/fix patch
3. follow-up patch if needed
4. wording/polish patch if needed

Good commit examples:
- `fix: expose admin comms nav and route state`
- `fix: point admin comms guide anchors to real sections`
- `chore: refine admin comms workspace wording`

Avoid giant mixed commits.

---

## 6. UI Consistency Rules

ChurPay design language is locked.

When building or modifying UI, preserve:

- dark navy sidebar
- white workspace
- soft rounded cards
- pale teal hero surfaces
- teal primary actions
- calm spacing
- minimal gradients
- app-consistent visual language

Do not introduce:
- random color systems
- generic AI dashboard styling
- heavy enterprise tables
- aggressive gradients
- inconsistent button styles

Admin, Super Admin, and App must feel like one platform.

---

## Mockup Translation Rule

Approved mockups are visual references, not literal implementation specs.

Codex must translate mockups into the existing ChurPay portal structure safely.

Allowed from mockups:
- visual hierarchy
- hero surfaces
- card style
- spacing
- button/chip treatment
- section framing

Not allowed from mockups unless explicitly approved:
- duplicating navigation
- changing workflows
- changing routes
- changing tab behavior
- changing data/loading logic
- introducing decorative UI that adds no operational value

When mockups conflict with the real product structure, preserve the real product structure and adapt the visual treatment only.

---

## 7. Task Framing Rules

Convert broad requests into narrow tasks.

Examples:

Instead of:
- "redesign the portal"

Do:
- "polish admin home hierarchy"
- "fix church life service creation"
- "make comms visible in top nav"
- "separate visitors from follow-ups visually"
- "improve super admin churches table"

Prefer narrow, reversible work.

---

## 8. Stop Conditions

Stop and ask before proceeding if the task would require:

- backend route changes
- auth changes
- database changes
- payment changes
- webhook changes
- deploy changes
- migration changes
- editing protected files from AGENTS.md
- rewriting a large file
- changing more than a few files for a small task

If in doubt, stop and propose a smaller plan.

---

## 9. Diff Review Rules

Before finalizing any task, Codex must provide:

1. files changed
2. short diff summary
3. exact behavior changed
4. risk to existing workflows
5. rollback path
6. local re-test steps

Do not just say "done".

---

## 10. Testing Rules

Every UI task must end with a focused manual test checklist.

Examples:
- login works
- correct tab appears
- route loads correctly
- section anchors work
- buttons still work
- Church Life still behaves normally
- Comms still behaves normally
- assets still load correctly

Testing should match the task scope.

---

## 11. Deploy Rules

Codex must never deploy automatically.

Codex may:
- prepare deploy instructions
- prepare verification steps
- prepare rollback steps

Codex must not:
- run production deploys
- decide production readiness alone
- skip manual verification

Deployment must happen only after explicit approval.

---

## 12. Final Principle

ChurPay is a live system.

Codex must always optimize for:

1. stability
2. clarity
3. minimal change
4. consistency
5. reversibility

If a task can be done in a smaller safer way, choose that way.
