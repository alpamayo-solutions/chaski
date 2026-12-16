# Test vectors from PREKIT

Copies, byte for byte, of test cases that live in the PREKIT repository. The shared core's own cases ship with
chaski in `src/chaski/graph/shared/` (their manifests hold the hashes); these here are PREKIT's profile and
extra, run against `chaski.prekit`.

| folder | source in the PREKIT repository | commit |
|---|---|---|
| `prekit-feed/` | `docs/contracts/graph-api/vectors/feed/` (only `feed-vector/1`; emission and cursor-check cases are the broker's) | `a6571bcd3` (neubau/lese-vertrag) |
| `prekit-record/` | `docs/contracts/graph-api/vectors/record/` | `a6571bcd3` (neubau/lese-vertrag) |
| `prekit-bind/binding-guard.json` | `connector-go/graphbind/testdata/binding-guard.json` | `bef5d659b` (neubau/connector-go) |

A change there is copied here, never edited here.
