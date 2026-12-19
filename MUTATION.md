# Mutation testing

> gremlins v0.6.0, settings in `.gremlins.yaml` (efficacy 99, mutant-coverage 92, plain numbers: gremlins reads a quoted threshold as 0). Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md` section 4.

## Gates

| Where | Target | What it mutates |
|---|---|---|
| every PR (`mutation-fast`) | `make mutation` (under `ulimit -v 4000000`, timeout 30 min) | one gremlins run per package in `MUTATION_FAST_PKGS` = `$(sort $(wildcard ./internal/domain/*/))`: capabilityoffer, networkorder, shared |
| weekly / dispatch (`mutation`) | `gremlins unleash ./internal/domain` | the whole domain layer at once |

Before this change `mutation-fast` mutated only `./internal/domain/networkorder` (timeout 15). The Makefile variable is now the single list: CI runs `make mutation`, and a package added under `internal/domain` is gated from its first PR.

## Per package (local, `go clean -testcache` first, private GOCACHE, single worker)

| Package | Before (origin/develop) killed / lived / not covered, efficacy / coverage | After | Gate |
|---|---|---|---|
| `internal/domain/capabilityoffer` | 9 / 0 / 0, 100.00 % / 100.00 % | 9 / 0 / 0, 100.00 % / 100.00 % | pass |
| `internal/domain/networkorder` | 49 / 0 / 1, 100.00 % / 98.00 % | 50 / 0 / 1, 100.00 % / 98.04 % | pass |
| `internal/domain/shared` | no mutants | no mutants | pass (nothing to mutate) |

The one extra networkorder mutant after is the nil guard of the new `copyLocalOrderId` (killed by the model test and `TestLocalOrderIdIsACopy`).

## Survivors and equivalent mutants

- `internal/domain/networkorder/network_order.go:181:34` ARITHMETIC_BASE, NOT COVERED: the `AcknowledgementWindow = 24 * time.Hour` const declaration. A const has no runtime coverage line, so gremlins can never see a test cover it; the window itself is pinned by `TestReceiveDeadlinesAndProjectionProp` and the model test. This caps mutant coverage below 100 % (hence 92).
- No LIVED mutants in any package.
