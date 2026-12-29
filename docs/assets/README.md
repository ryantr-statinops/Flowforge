# Documentation Assets & Diagram Registry

This directory contains all visual architecture assets, state machines, sequence call flows, and editable source diagrams for Flowforge.

---

## Design Standards

1. **Format:** Pure vector SVG (`.svg`) for rendering in web browsers, GitHub markdown, and static documentation sites.
2. **Transparent Background:** Diagrams are rendered without solid background fills (`background="none"`), ensuring visual consistency across both Dark and Light themes.
3. **Editable Source:** Every rendered SVG is accompanied by an editable XML diagram (`.drawio`) compatible with [diagrams.net (Draw.io)](https://app.diagrams.net).
4. **No Emojis or Icons:** Visual elements strictly follow technical engineering standards without decorative emojis.

---

## Diagram Inventory

| Rendered Vector SVG | Editable Draw.io Source | Document Referenced | Description |
|---|---|---|---|
| [`architecture-dark.svg`](architecture-dark.svg) / [`architecture-light.svg`](architecture-light.svg) | [`architecture.drawio`](architecture.drawio) | [`README.md`](../../README.md) | Flowforge 3-tier high-level architecture with dual-theme HTML5 picture support |
| [`system-components.svg`](system-components.svg) | [`system-components.drawio`](system-components.drawio) | [`docs/specs/02-system-architecture.md`](../specs/02-system-architecture.md) | Component architecture, Go coordinator subsystems, and gRPC communication |
| [`lifecycle-state-machines.svg`](lifecycle-state-machines.svg) | [`lifecycle-state-machines.drawio`](lifecycle-state-machines.drawio) | [`docs/specs/04-data-model-and-schema.md`](../specs/04-data-model-and-schema.md) | Deterministic finite state machines for Workflow and Task Instance lifecycles |
| [`merkle-caching-flow.svg`](merkle-caching-flow.svg) | [`merkle-caching-flow.drawio`](merkle-caching-flow.drawio) | [`docs/specs/05-caching-and-lineage.md`](../specs/05-caching-and-lineage.md) | Task Merkle hash vector formula and zero-compute (<1ms) cache evaluation flow |
| [`roadmap-phases.svg`](roadmap-phases.svg) | [`roadmap-phases.drawio`](roadmap-phases.drawio) | [`docs/plan/roadmap.md`](../plan/roadmap.md) | Five-phase implementation roadmap pipeline from pure DSA to flagship release |
| [`sequence-callflow.svg`](sequence-callflow.svg) | [`sequence-callflow.drawio`](sequence-callflow.drawio) | [`docs/development/architecture.md`](../development/architecture.md) | End-to-end 17-step trace: DAG submission, scheduling, worker lease, and O(1) resolution |
| [`container-network.svg`](container-network.svg) | [`container-network.drawio`](container-network.drawio) | [`docs/development/architecture.md`](../development/architecture.md) | Docker Compose bridge network topology connecting Engine, Postgres, and Worker |
| [`scheduling-latency-comparison.svg`](scheduling-latency-comparison.svg) | [`scheduling-latency-comparison.drawio`](scheduling-latency-comparison.drawio) | [`docs/specs/01-project-overview.md`](../specs/01-project-overview.md) | Latency benchmark comparison: Traditional poll-driven (~2.5s-8s) vs Flowforge reactive (<10ms) |

---

## Dashboards

| Dashboard JSON | Provisioned By | Description |
|---|---|---|
| [`grafana-dashboard.json`](grafana-dashboard.json) | `docker-compose.monitoring.yml` + `monitoring/grafana/provisioning/` | Flowforge Coordinator metrics dashboard (workers, throughput, task outcomes, leases, cache, retries) |
