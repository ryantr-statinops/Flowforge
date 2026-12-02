---
name: docs-sync
description: >-
  Documentation authoring, Draw.io transparent SVG diagramming, and index
  synchronization standards for Flowforge. Use when adding or updating files in
  docs/, README.md, or creating new architecture diagrams in docs/assets/.
---

# Documentation & Diagram Synchronization Skill

Use this skill whenever editing `README.md` or anything under `docs/`.

## Strict Authoring Rules

1. **No Emojis or Decorative Icons**:
   - Never use emojis or decorative unicode icons in headings, tables, lists, commit messages, or diagrams.
2. **Draw.io + Transparent Vector SVG (No ASCII Diagrams)**:
   - Never draw architecture, state machines, sequence flows, or network topologies using ASCII box art.
   - Always create an editable `.drawio` XML source file (`background="none"`) alongside a clean, transparent `.svg` (`fill: none` on containers) in `docs/assets/` so diagrams adapt naturally to both GitHub Light and Dark themes.
   - Register every new asset in `docs/assets/README.md` and `docs/README.md`.
3. **Directory Overview Coverage**:
   - Every subfolder under `docs/` must maintain an up-to-date `README.md` serving as its overview and navigation index.
4. **Cross-Document Synchronization**:
   - Architecture or protocol changes: update `docs/specs/02-system-architecture.md` and `docs/development/architecture.md`.
   - Toolchain or dependency changes: update `docs/development/setup.md`, `Makefile`, and `docs/plan/phases/`.
   - Phase completion or scope shifts: check off completed items in the corresponding `docs/plan/phases/*.md` worklog.

## Pre-Commit Verification

1. Verify all relative links (`[text](path/to/file.md)`) resolve to existing files.
2. Confirm no ASCII diagram blocks or emojis were introduced.
3. Keep each documentation topic or asset pair in an atomic Conventional Commit (`docs: ...`).
