---
name: proto-grpc-sync
description: >-
  Workflow for maintaining and regenerating gRPC / Protocol Buffers contracts
  across the Go Control Plane and Python Worker SDK. Use whenever editing .proto
  definitions in proto/ or engine/api/proto/.
---

# Protocol Buffers & gRPC Contract Sync Skill

Use this skill whenever modifying `.proto` files (`ExecutionService`, `TaskLeaseAssignment`, `TaskCompletionReport`, `Heartbeat`).

## Contract Versioning & Compatibility Rules

1. **Package Layout**: Store canonical schemas under `proto/flowforge/v1/` (or `engine/api/proto/`).
2. **Backward Compatibility**:
   - Never reuse or renumber existing protobuf field tags.
   - Mark deprecated fields with `[deprecated = true]` instead of deleting them in-place.
3. **Single Source of Truth**:
   - All Engine-to-Worker communication (registration, bidirectional lease streaming, heartbeats, preemption, completion ACKs) must be defined in `.proto` first before writing Go or Python handler code.

## Regeneration Procedure

Whenever a `.proto` file changes, regenerate bindings for **both** Go and Python in the same change set:

```bash
# 1. Generate Go gRPC & Protobuf bindings
protoc -I proto \
  --go_out=engine/internal/pb --go_opt=paths=source_relative \
  --go-grpc_out=engine/internal/pb --go-grpc_opt=paths=source_relative \
  proto/flowforge/v1/*.proto

# 2. Generate Python gRPC & Protobuf bindings via uv
cd sdk/python && uv run python -m grpc_tools.protoc -I ../../proto \
  --python_out=src/flowforge/proto \
  --grpc_python_out=src/flowforge/proto \
  --mypy_out=src/flowforge/proto \
  ../../proto/flowforge/v1/*.proto
```

## Post-Generation Verification

1. Run `go test -race ./engine/...` to verify Go server/client stubs compile and pass.
2. Run `cd sdk/python && uv run mypy --strict src/ && uv run pytest tests/` to verify Python stub typing (`types-protobuf`) and serialization.
3. Update `docs/specs/02-system-architecture.md` if RPC signatures or message fields changed.
