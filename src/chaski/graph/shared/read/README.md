# Answer shapes of the read routes: shared core (format `read/1`)

Design 20 §1.2 and §3.15 (B59, 61-B5). Shared core, changed only by both sides together:

* **Envelope:** `nodes`, `edges` (tables; an id at most once), `next_cursor` (absent when nothing follows),
  `total` with `total_capped` (true: at least), `truncated` with `note` (which limit cut, one sentence),
  `hint` (a step found nothing: what would find something). Fields that would be empty are absent.
* **Error:** `{code, detail, errors?}`; `code` is stable, `detail` one sentence.
* **Node:** `id`, `type`, `display_name`, `owned_by`, `version`, `created_at`, `updated_at`, `properties`,
  `deleted`. **Edge:** `id`, `type`, `from`, `to`, `properties`, `owned_by`, `version`. A relation is never a
  field of a node.
* **Actor:** kinds `user` (`issuer`, `sub`) and `service` (`id`); any other kind carries a product prefix.
* **Paths** (`paths` of the path route): `{hops, sequence, nodes, edges}`; `sequence` names each step as the
  edge type followed by `>` (along the edge) or `<` (against it), separated by one space. The answer carries
  the shortest paths and up to two alternatives that are as long or exactly one step longer and have another
  type sequence; first all of length k, then those of length k + 1; within a length ordered by the node ids
  on the path, then the edge ids; `hops` of the answer is k. Without a path: `paths: []` and `note`.

Everything else in the answers of a product is its profile (for PREKIT: `../feed/profile-prekit.md`, reserved
names). Schema: `read.schema.json`. Test cases: `vectors/` (format `path-vector/1`: a graph, a query, the
expected paths), run by the reference implementation in `docs/contracts/graph-api/tools/refreader.py`.

Status: proposal, like `../feed/README.md`.
