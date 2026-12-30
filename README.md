# Cynaps secure execution PoC

A local-first Python runtime for agent workflows that need to resume reliably and recheck authorization before external actions. This prototype is designed for a developer to try with a personal or sandbox workflow in minutes. It uses Python and SQLite only, with no API keys, cloud services or paid infrastructure.

## Quick start

Python 3.10 or newer is required. From this folder, run:

```powershell
python demo.py
python -m unittest discover -s tests -v
```

The demo creates a fresh temporary directory and prints the path to `audit.json`. To choose a directory, use `python demo.py --directory my-demo-state`. Use a new or empty directory each run. The demo does not use real payments or external services. It deliberately kills a subprocess after a separate mock provider commits a transfer, which tests the recovery behavior under an actual worker exit.

## What to try

| Scenario | Expected behavior |
| --- | --- |
| Replay a completed workflow step | Return its persisted result without calling the provider again |
| Expired or revoked approval | Block a new write; allow a later authorized retry |
| Custom domain policy rejects an amount | Block before contacting the provider |
| Worker dies after provider commit | Look up the stable operation key and recover the original receipt |
| Request times out before provider commit | Reconcile; retry with the same key after fresh authorization |
| Approval revoked between failed attempt and retry | Block the retry |
| Provider outcome remains unknown | Stop and require resolution |
| Multi-step workflow pauses after first step | Preserve the completed result; resume remaining step only after fresh approval |

## Integrate a personal workflow

Copy `cynaps/` into your project or install the package from this directory (`python -m pip install .`, optional). Register a trusted tool adapter that implements an execution function and a read-only reconciliation function. Both receive a stable operation key and the same JSON-serializable arguments. Your application's trusted operator code grants and revokes approvals. The model should only propose actions, with your application choosing the run, step and registered tool.

Here is a complete local example using the bundled provider. Replace the adapter with your own sandbox API when comfortable.

```python
from pathlib import Path
import time
from cynaps import Runtime, Tool, PolicyDecision
from demo import MockProvider

provider = MockProvider(Path("personal-provider.db"))
runtime = Runtime("personal-runtime.db")

def policy(context, args):
    allowed = (
        context["actor"] == "my-user"
        and type(args.get("amount")) is int
        and 0 < args["amount"] <= 20
        and args.get("destination") == "sandbox-vendor"
    )
    return PolicyDecision(allowed, "sandbox transfer limits")

runtime.register("transfer", Tool(
    execute=provider.execute,
    reconcile=provider.reconcile,
    scope="transfer:create",
    policy=policy,
    idempotent=True,
))

run_id = runtime.start("my-user", run_id="personal-demo")
# This belongs in trusted approval-handling code, not inside a replay loop.
runtime.approve(run_id, "transfer:create", actor="my-user",
                expires_at=time.time() + 60)

def workflow():
    first = runtime.step(run_id, "deposit", "transfer",
                         {"destination": "sandbox-vendor", "amount": 5})
    return runtime.step(run_id, "balance", "transfer",
                        {"destination": "sandbox-vendor", "amount": first["amount"] + 3})

print(workflow())
print(runtime.inspect(run_id))
```

On restart, reconstruct the runtime and register the same adapters, then call the same workflow with the original run ID. Use stable step names and deterministic arguments. Persist any LLM-generated decisions as steps before replaying them; this PoC focuses on registered external actions. Do not automatically grant a new approval during recovery. Catch `Blocked` to prompt the trusted operator or end the workflow. Catch `Uncertain` to pause, inspect the adapter's reconciliation capability, and resume only when appropriate. A completed result can be read during replay even if its original approval expired, since replay makes no new external write.

## Execution model

```mermaid
flowchart TD
    A[Persist immutable action intent and stable key] --> B{Previously completed?}
    B -- Yes --> C[Return stored result]
    B -- No --> D{Previous attempt uncertain?}
    D -- Yes --> E[Read-only provider reconciliation]
    E -- Applied --> F[Persist recovered result]
    E -- Unknown --> G[Pause for resolution]
    E -- Absent and provider deduplicates --> H[Recheck current approval and custom policy]
    E -- Absent without deduplication --> G
    D -- No --> H
    H -- Denied --> I[Block and audit]
    H -- Allowed --> J[Persist attempt before external call]
    J --> K[Execute with stable key]
    K -- Result --> F
    K -- Crash or timeout --> D
    F --> C
```

The SQLite store records run identity, immutable step intent, approval scope, expiry, revocation, operation keys, attempts, outcomes and ordered audit events. Local workers are serialized through an OS file lock that releases on process death. Each attempt's authorization decision and `in_flight` state are persisted before the external request. The tool adapter must enforce the provider-specific idempotency contract and return `APPLIED`, `ABSENT`, or `UNKNOWN` from a trusted read-only reconciliation lookup. `ABSENT` means the provider can establish absence; it must never be inferred from a timeout or unreliable lookup.

## Prototype boundaries

- Single machine and one executing worker per runtime database. No distributed worker leases, automatic scheduling, or remote API server.
- Use trusted application code for identity, approval issuance, policy callbacks and tool registration. A model capable of running arbitrary Python or reaching provider credentials could bypass the SDK. Integration requires routing privileged actions through the runtime.
- Authorization is rechecked immediately before dispatch. Concurrent revocation after the check cannot cancel an already dispatched operation; a real integration may additionally enforce authorization at the external service. User-specific run context is immutable, so dynamic domain rules must consult current trusted application state.
- Provider reconciliation uses a scoped read-only adapter. Unknown outcomes stay paused; idempotency depends on the provider's actual guarantees. Completed result serialization must be JSON-compatible.
- Local audit history is append-oriented application data, but the database owner can modify it. It is suitable for observing prototype behavior, without tamper-evident or remote audit storage. Arguments and results are stored locally in SQLite; use synthetic or non-sensitive data for testing.

## Feedback for early testers

Try one personal workflow with two external actions and a pause for approval. Compare the custom expiry, user, scope, policy and audit logic you currently maintain with the logic needed to integrate the runtime. Useful observations are how many custom checks were removed, whether domain-specific policy remains expressive, whether retries are safe under injected failures, and what integration friction remains.
