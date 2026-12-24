# criteria-adapter-noop

A [Criteria](https://github.com/brokenbots/criteria) adapter that does nothing
and reports success, over the v2 adapter protocol. It is an out-of-process
plugin binary built on the [Go adapter SDK](https://github.com/brokenbots/criteria-go-adapter-sdk)
and the [wire contract](https://github.com/brokenbots/criteria-adapter-proto).

It runs no user code by default: it opens a session, optionally sleeps for
`delay_ms`, and emits a single `success` result. It exists for control-flow and
pipeline scaffolding (placeholder steps, joins, timing) and as a minimal
reference adapter for exercising the signing/lock path.

A step whose input names an adapter tool (`tool_target`) instead runs
noop's **tool-call caller mode** (CRI-165): the adapter issues the call through
the SDK's `CallAdapterTool` and passes the callee's outcome and outputs through
its own result under `callee.*` keys — a reusable test double for adapter-tool
conformance and examples.

> Note: noop's control-flow role is transitional and will eventually be replaced
> by a native engine step.

## Install

Published as a signed, multi-platform OCI artifact
(`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`). Pin and lock it:

```bash
criteria adapter lock <workflow-dir>
```

## Setup (adapter configuration)

The noop adapter takes **no adapter-level `config {}` keys** — just declare it
and bind it where a control-flow placeholder is needed:

```hcl
adapter "noop" "gate" {
  source  = "ghcr.io/brokenbots/criteria-adapter-noop"
  version = "0.5.x"
}
```

## Step inputs

| Input | Required | Description |
| --- | --- | --- |
| `delay_ms` | no | Milliseconds to sleep before completing. Must be a non-negative integer. Default `0`. |
| `outputs` | no | JSON object emitted as the result's typed outputs — the callee-side double a caller noop reads back through `callee.outputs`. |
| `tool_target` | no | Adapter tool target `adapter.<type>.<name>.tools[.<tool>]`. Selects tool-call caller mode; mutually exclusive with `outputs`. |
| `tool_name` | no | Tool of a bare `tool_target` (`...tools` without the tool segment); must agree with the target's tool segment when both are present. |
| `tool_args` | no | JSON object of call arguments rendered as the callee's input. |

The default mode (no `tool_target`, no `outputs`):

```hcl
step "join" {
  adapter = adapter.noop.gate
  input {
    delay_ms = "0"
  }
}
```

The tool-call caller mode (a noop step calling another adapter's tool and
passing the callee's result through under `callee.*`):

```hcl
step "call-gate" {
  adapter = adapter.noop.caller
  input {
    tool_target = "adapter.other.gate.tools.check"
    tool_args   = "{\"scope\":\"all\"}"
  }
}
```

## Config overrides

None — the knobs are the step inputs above, set per step. There is no
adapter `config {}` block to override.

## Outputs

Default mode: a single `success` outcome, no output keys. With `outputs`, the
input's JSON object is the result's typed outputs.

Tool-call caller mode: the round trip succeeds with `callee.outcome` and
`callee.outputs`, or the step ends with a `failure` outcome and `callee.error`
when the call round trip itself failed (denied, unknown adapter, callee crash,
…) — the step ran and produced a result rather than an Execute error.

## Build & test

```bash
make build
make test
```

## Security & dependencies

See [SECURITY.md](SECURITY.md) and [docs/dependency-policy.md](docs/dependency-policy.md).
Reproduce the CI security checks locally:

```bash
make vuln-scan      # osv-scanner — known-vulnerability gate (WS49)
make deps-outdated  # go-mod-outdated — freshness report (WS50)
make deps-majors    # gomajor — available major (/vN) upgrades
```

## Publish

Tagging `vX.Y.Z` runs [`.github/workflows/publish.yml`](.github/workflows/publish.yml),
which cross-builds all four platforms and publishes them as a single
multi-platform, signed OCI artifact to
`ghcr.io/brokenbots/criteria-adapter-noop:X.Y.Z` via the reusable
[`brokenbots/publish-adapter`](https://github.com/brokenbots/publish-adapter)
action.

## License

Apache-2.0. See [LICENSE](LICENSE).
