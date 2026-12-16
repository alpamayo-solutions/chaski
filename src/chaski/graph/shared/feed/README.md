# Snapshot and change stream: shared core (format `feed/1`)

Normative text of the shared core of snapshot, change stream and cursor (design 20 §3.15, decisions 59 and
B59). One product offers the stream; another reads it. The core is changed only by both sides together, with
new test cases. Everything beyond it is a **product extension**: a field name or a value of an open set with
the product prefix (`<product>.`), introduced by one side alone, and only so that the forward rule (§5) leads a
reader that does not know it right. Names a product used before the prefix rule are listed in its profile and
are reserved in the core (`profile-prekit.md`).

Status: proposal to the reading side (20 §3.15, question 13 to Till). It is built against; it is frozen when
the reading side agrees or Till decides.

Files: `feed.schema.json` (JSON Schema 2020-12 of every shape below), `vectors/` (test cases, §8),
`profile-prekit.md` (the PREKIT profile), `MANIFEST.json` (SHA-256 of every file).

## 1. Snapshot and stream as a pair

* The **stream** is a state stream with one position per instance. Each entry carries the state after one
  change of a record (`record`) or its removal (`tombstone`), and the event where it is at hand. Whoever has
  applied the snapshot and every entry up to position p holds the state the instance had at p.
* The **snapshot** delivers the records in pages (`SnapshotPage`). Its first call fixes a marker K (the head
  of the stream). Each record is in it if and only if its last change at this instance is at or before K. The
  last page carries `done: true` and `feed_cursor`, the stream cursor at K. Records changed after K come from
  the stream; a record removed after K before the run reached it comes as the removal of an unknown id. No
  gap, no double.
* The stream pages up to the head reached at the end of the snapshot carry `initial_sync: true`.
* **Replacing snapshot** (`replace=true`): every page carries `replace: true`; the reader replaces each held
  record by the one of the snapshot without comparing versions.
* **Partial snapshot** (`from=<old stream cursor>`, `domains=<new>`): marker K' is the position of the old
  cursor; its `feed_cursor` reads on from K' for old and new domains together.

## 2. Entry (`Entry`)

`pos` (strictly rising, not gap-free for the reader), `tx` (position of the first entry of the local batch),
`kind`, `op`, `id`, `type`, `version`, and exactly one of `record` or `tombstone` for a change of state, or
`event` alone for `appended`. A part (`kind: part`) is named by `id` (its node) and `nodeset`.

| `kind` | `op` | carries | reader rule |
|---|---|---|---|
| `node`, `edge`, `part`, `value`, `nodeset` | `created` | `record` | insert |
| same | `updated` | `record` | replace; `event.change` says what happened |
| `node`, `edge`, `part` | `ended`, `purged` | `tombstone` | remove; history: end at `tombstone.at` |
| `event` | `appended` | `event` | who keeps history stores it (double known by `ev`); everyone else skips |

`version` is the triple `{hn, gen, seq}`, compared lexicographically and only for rule 1. A `record` is the
canonical record of the record: the same bytes in a read route and in the stream; it never contains parts or
per-reader computed fields. A `nodeset` entry carries only the head (`key`, `version`, `hash`).

`tombstone`: `id`, `kind`, `type`, `owner`, `version`, `reason` (core: `ended`, `purged`), `at`, `by`.
`event`: `ev`, `change`, `recorded_at`, `effective_at`, `actor`, `command`, `before`, `after`, `context`.
`actor`: `{kind: "user", issuer, sub}` or `{kind: "service", id}`. A person is never named by a node id.

## 3. Pages

`FeedPage`: `entries`, `next_cursor`, `more`, `head` (`pos`), `epoch`, `initial_sync`.
`SnapshotPage`: `records`, `snapshot` (id of this snapshot), `epoch`, `replace`, `done`, `next_cursor`,
`feed_cursor`. Pages hold up to 5,000 entries or 4 MiB; a page ends at a `tx` boundary while the batch fits.

## 4. Cursor

Opaque, with a format number in its prefix: `gf2.` stream, `gs2.` snapshot, `ge1.` history route. A reader
reads nothing else from it. A cursor is bound to its principal, its arguments, its instance and its epoch.

**Check order** (normative; the first hit answers; rights are checked only afterwards):

| step | check | answer | finding at the issuing instance |
|---|---|---|---|
| 1 | check code, instance, route, arguments, principal | `400 cursor_mismatch` | none |
| 2 | cursor from a foreign or outdated epoch of the instance | `410 cursor_mismatch`, `resync: true` | none |
| 3 | position before the oldest held entry | `410 cursor_expired`, `resync: true` | none; a shortened entry is never compared by hash |
| 4 | position above the head | `410 store_changed`, `resync: true` | `store_regressed` |
| 5 | entry at the position missing, or its hash differs from the cursor's | `410 store_changed`, `resync: true` | `store_regressed` |

The epoch changes only with a format change, an explicit reset of the store or a rebuild of the stream, never
with a detected restore. The finding arises at most once per (epoch, head at start) and triggers nothing. A
cursor with the same epoch, position at or below the head and the same hash reads on, also after a restore.

At the history route (`ge1.`) the same order holds on the stream read, with the stream (`structure` or
`parameters`) and the filters among the arguments of step 1; step 3 applies only to an instance that has
shortened that stream; an instance without a parent never shortens it.

Promises a reader may build on: order per instance as in §1; retention at least 90 days; pages up to 5,000
entries or 4 MiB; `wait` up to 30 s.

## 5. Forward rule (core)

Ignore unknown fields. Skip an unknown `kind`. An unknown `op` with `record`: replace the state as for
`updated`, but take history only from a carried `event`. An unknown `op` with `tombstone`: remove as for
`ended`, without an end in the history. Otherwise skip. An unknown value of `actor.kind` or `reason` leaves the
entry valid and is shown as opaque. New values without a prefix in `kind` and `op` arise only through this
shared specification.

## 6. Reader rules

1. **Apply repeatably.** Skip an entry whose version is not higher than the one held, also when the record
   was removed with that or a higher version. Delivery is at least once. Only exception: the pages of a
   replacing snapshot.
2. Removing an unknown id is not an error.
3. An edge with an unknown end is not an error; it takes effect when the end is there.
4. A value of an unknown node is not an error.
5. The trash is derived by the reader: a node is deleted when it or an ancestor carries `deleted`; the stream
   sends nothing for descendants.
6. `appended` is known as a double by `ev`.
7. A `410` with `resync: true` is followed by a snapshot: after `store_changed` and `cursor_mismatch` the
   replacing snapshot, after `cursor_expired` an ordinary one, after `scope_widened` the partial snapshot from
   the old cursor. After `403 rights_changed` sign in again and remove the data of a lost domain. After
   `400 cursor_mismatch` the fault is the reader's: a reader that holds state from the stream takes the
   replacing snapshot and reports its own finding; one that only passes events on may start again without a
   cursor. At the history route every `410` and the `400 cursor_mismatch` lead to reading it again from the
   start, never to a snapshot.

After an ordinary or a replacing snapshot over old state the reader removes, once the stream reports
`initial_sync: false`, every record the snapshot did not name and the stream did not bring. A partial
snapshot removes nothing.

## 7. Errors and rights

Codes: `400 cursor_mismatch`, `410 cursor_mismatch`, `410 cursor_expired`, `410 store_changed`,
`410 scope_widened` (with `domains`), `403 feed_requires_instance_read`, `403 rights_changed`. Every `410`
carries `resync: true`. Error body: `{code, detail, errors?}`. The schema sees only the body, not the status: it
requires `resync` for `cursor_expired`, `store_changed` and `scope_widened`, but cannot tell `410 cursor_mismatch`
(with `resync`) from `400 cursor_mismatch` (without). That rule is held by the vectors (`check-order`,
`epoch-change-mismatch`) and by the check order above, not by the schema.

Only a principal that reads the whole instance in every domain asked for gets the stream, the snapshot and
the history route. `domains=*` means every domain it reads now and later; when an existing domain becomes
readable, the stream ends with `410 scope_widened`.

## 8. Test cases

`vectors/*.json`, two formats. `feed-vector/1`: a reader is fed `steps` (stream pages, snapshot pages, error
answers, intermediate `observe` points) and must reach `expect` (held versions per `kind/id`, removals,
events taken, ends, actions taken). `cursor-check/1`: the instance state and cursors (as their decoded
fields), each with the answer of the check order. A reference reader that runs them:
`docs/contracts/graph-api/tools/refreader.py` in the PREKIT repository. Every case names the section it
comes from.
