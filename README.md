# kboot-workflow

Durable checkpointed workflow and Saga engine for [**KBoot**](https://github.com/kense-labs/kboot) — the 100% Pure-K full-stack web and microservices framework for the [K programming language](https://github.com/kense-labs/klang).

## Core Capabilities

- **Module**: `kboot_workflow` (`kboot_workflow.k`) — formally verified by `WorkflowSignal.tla`.
- **Deterministic Execution**: `@WorkflowDef` auto-discovery, memoized `wf_step` checkpoints, and durable sleep timers.
- **Zero Lost Wakeups & Saga Safety**: Atomic `BEGIN IMMEDIATE` signal wait/deliver (`wf_wait_signal` / `wf_deliver_signal`), single signal consumption, Saga compensation preservation (`wf_mark_compensated`), and immutable terminal states.

## Development & Testing

Mounted as a Git submodule at `packages/kboot-workflow` inside [`kense-labs/kboot`](https://github.com/kense-labs/kboot):

```bash
git clone --recursive https://github.com/kense-labs/kboot.git
cd kboot/packages/kboot-workflow
k test --locked
```

## License

MIT © Kense Labs
