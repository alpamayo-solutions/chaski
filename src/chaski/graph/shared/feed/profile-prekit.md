# PREKIT profile of the stream and the answer shapes

What PREKIT adds to the shared core (`README.md`, design 20 §1.2, §3.3, §3.15; B59). PREKIT introduces and sends
these from its first build. A reader that does not know them is led right by the forward rule of the core.

## Extensions with prefix

| Where | Name | Meaning | A reader without the profile |
|---|---|---|---|
| `op` | `prekit.restamped` | higher version, same content (re-stamping after a restore); replace the version, no history | replaces, no history |
| `op` | `prekit.swept` | removed after a snapshot of a parent without an event of the owner; tombstone without `at`; history end **unknown, at the latest `applied_at`**, never "now" | removes without end |
| `op` | `prekit.handed_over` | this instance hands its copy over after a handover; tombstone with `prekit.new_owner`; **no** end, only the change of owner | removes without end |
| `op` | `prekit.placed` | the place row of a node in the namespace view changed; carries `prekit.placement` | skips |
| `kind` (snapshot) | `prekit.placement` | the place row of a node; no version, always in the current state, also for a node the snapshot skips | skips |
| field | `prekit.placement` | `{view, parent, edge, placed, access_parent, depth, unique_name, kind}`; without `parent` and `edge` when `placed` is false | ignores |
| field | `prekit.new_owner` | in a tombstone of `prekit.handed_over` | ignores |
| `reason` | `prekit.swept`, `prekit.handed_over` | reasons of the tombstones above | shown as opaque |
| `actor.kind` | `prekit.system` | the instance itself, only in recovery mode | opaque |
| `actor.kind` | `prekit.instance` (`id`) | another instance wrote in replication or a handover | opaque |
| `actor.kind` | `prekit.job` (`job`, `id`) | a job wrote (job keys of design 14 §15.9); never `prekit.system`, never the starting person | opaque |
| `actor` field | `prekit.on_behalf_of` (`{calculation}`) | the calc service acts for this calculation | ignores |
| `kinds=` | `prekit.placement` | default stream filter `node,edge,part,nodeset,prekit.placement,event` | — |

## Reserved names (in use before the prefix rule; the core never gives them another meaning)

Entry: `domain`, `owner`, `applied_at`, `tx_end`. Event: `restamped_from`, `baseline`. Feed page: `behind`,
`applied`, `syncing`, `sync_done`, `scope`. Tombstone: `delete_id`, `last_name`, `last_parent`, `from`, `to`.
Record and answer shapes: `order`, `scope`, `partial`, `order_stable`, `behind`, `applied`, `kind`,
`unique_name`, `nodeset_version`, `parts`, `state`, `held_by`, `ends`, `effective`, the fields of `fields=`,
and at an edge `created_at`, `updated_at` (proposed to the core, `code-fragen/P-LESE-VERTRAG.md` Nr. 3).

## Profile rules for readers that evaluate the extensions

* Rule 6: `prekit.swept` sets no end "now"; `prekit.handed_over` sets no end, only the owner change;
  `prekit.restamped` makes no history.
* Rule 8: no seal verdict. A reader never concludes from `revision`, `authorized_revision` or `parts_hash`
  of a flow carrier that it acts or stands; only the instance's door says that.
* The trash is derived over the place rows (`prekit.placement.parent` while `placed` is true).
* After `403 rights_changed` the data of a lost domain is found by the entry field `domain`.

PREKIT's test cases for the profile: `docs/contracts/graph-api/vectors/feed/` in the PREKIT repository.
