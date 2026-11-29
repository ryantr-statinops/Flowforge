# Documentation Authoring Standards

This document establishes the authoring standards, diagram conventions, and formatting guidelines for all technical documentation within **Flowforge**.

---

## 1. Documentation Philosophy & Tone

* **Minimalist & Engineering-First:** Focus on precision, architectural clarity, and mathematical exactness. Avoid marketing buzzwords, vague abstractions, or decorative emojis in headings and tables.
* **Algorithmic Transparency:** Always document time and space complexities ($O(V+E)$, $O(1)$, $O(\log K)$) when describing algorithms and data structure operations.
* **Folder Overview Rule:** Every subfolder within `docs/` (except asset directories like `docs/assets/`) must contain an overview `README.md` (and `index.md` where applicable) acting as a navigation hub and summary.

---

## 2. Markdown & Formatting Standards

* **Headings:** Use GitHub Flavored Markdown (GFM). Use ATX-style headings (`#`, `##`, `###`). Avoid skipping heading levels (e.g., jumping from `#` to `###`).
* **Tables:** Format tables with clean alignment, clear column headers, and plain-text status indicators (`Yes`, `No`, `Partial`) instead of emojis.
* **Code Blocks:** Always specify the syntax highlighting language (e.g., ````go````, ````python````, ````protobuf````, ````bash````, ````sql````).
* **Cross-References:** Use relative markdown links between documents (e.g., `[DSA Engine](../specs/03-dsa-and-scheduling.md)`), ensuring that links resolve correctly both on GitHub and in static site generators.

---

## 3. Architecture Diagram Guidelines (Draw.io & Responsive SVGs)

Flowforge avoids plain ASCII art diagrams in public documentation. All architectural diagrams must support both GitHub Dark and Light themes:

```
docs/assets/
├── architecture.drawio          # Source of truth (editable in draw.io)
├── architecture-dark.svg        # Optimized for GitHub Dark theme (#0d1117)
└── architecture-light.svg       # Optimized for GitHub Light theme (#ffffff)
```

### 3.1 Embedding Diagrams via `<picture>`
In Markdown files, always embed architecture diagrams using the responsive HTML5 `<picture>` element:

```html
<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
    <img alt="Flowforge High-Level Architecture" src="docs/assets/architecture-dark.svg" width="100%">
  </picture>
</p>
```

### 3.2 Diagram Editing Workflow
1. Open `docs/assets/architecture.drawio` in VSCode (using the *Draw.io Integration* extension) or upload to [app.diagrams.net](https://app.diagrams.net).
2. Make your edits.
3. Export two SVG files:
   * **Dark Mode:** Dark background (`#0d1117`), light text (`#f0f6fc`), vivid accent borders (`#58a6ff`, `#bc8cff`, `#3fb950`).
   * **Light Mode:** Light background (`#ffffff`), dark text (`#1f2328`), subtle borders (`#0969da`, `#8250df`, `#1a7f37`).

---

## 4. Static Site Publication (MkDocs / VitePress)

The `docs/` structure is intentionally designed to be compatible with modern static documentation site generators (such as MkDocs Material or VitePress):

* `docs/README.md` or `docs/index.md` serves as the site root.
* Sub-folders (`specs/`, `plan/`, `development/`) map naturally to site navigation tabs and sidebars.
* Code blocks and formulas use standard MathJax / KaTeX syntax (`$O(V+E)$`).

### Local Preview with MkDocs (Optional)
```bash
pip install mkdocs-material
mkdocs serve
```
