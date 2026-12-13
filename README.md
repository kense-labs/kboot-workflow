# kboot-workflow

Part of [**KBoot**](https://github.com/kense-labs/kboot) — the full-stack DDD web framework for the [K programming language](https://github.com/kense-labs/klang) (inspired by Laravel for Rust).

## Overview

- **Module**: `kboot_workflow` (`kboot_workflow.k`)
- **Description**: Durable multi-step checkpointed workflow engine for KBoot: deterministic step memoization (`wf_step`), atomic signal wait/deliver (`BEGIN IMMEDIATE`), durable sleep timers, Saga compensation preservation, and terminal immutability.

## Development & Testing

This repository is mounted as a Git submodule at `packages/kboot-workflow` inside [`kense-labs/kboot`](https://github.com/kense-labs/kboot):

```bash
git clone --recursive https://github.com/kense-labs/kboot.git
cd kboot/packages/kboot-workflow
k test --locked
```

## License

MIT © Kense Labs
