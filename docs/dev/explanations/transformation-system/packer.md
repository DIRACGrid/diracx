# The packer

The packer is the part of the Transformation System that turns a transformation's `Unassigned` inputs into parcels. It is split in two, following [DX-ADR-006](../../../adr/DX-ADR-006_extensions.md):

- a **packer plugin**, chosen per transformation by its `Packer` column, decides how inputs are grouped;
- the **core**, `pack_transformation` in `diracx.logic.transformations`, claims the inputs, checks what the plugin proposes and is the only thing that writes to the database.

One rule applies throughout: **plugins propose, the core writes.**

## How a packer run works

`PackerSweepTask` runs periodically and schedules one `PackTransformationTask` for each `Active` transformation. Each of those tasks holds a packer mutex on its transformation id, so two runs for one transformation never overlap while different transformations, and the transformation's own feeder, run in parallel. It also holds the shared side of the transformation's `status` reader-writer lock, as the feeder does. Code that changes the status is to take the exclusive side, so that a Pause waits for a run in progress to finish. Nothing takes the exclusive side yet: the first to take it will likely be the task that applies the operations the `Active` hooks return, such as a Pause ([#1241](https://github.com/DIRACGrid/diracx/issues/1241)), and `SharedRWLock` must first recover from a reader that crashed ([#1142](https://github.com/DIRACGrid/diracx/issues/1142)). Until then, a run that has started finishes even if the transformation is paused meanwhile, and the next run sees the new status and skips it.

A run commits in batches:

1. The core loads the transformation. A transformation that is not `Active` is skipped.
2. It resolves the plugin from the `diracx.transformation.packers` entry point named by `Packer`, and validates `PackerArgs` against the plugin's arguments model.
3. It claims `Unassigned` inputs whose `DelayedUntil` has passed, with `SELECT ... FOR UPDATE SKIP LOCKED`, in pages of 1000 and up to `DIRACX_TASKS_PACKER_MAX_INPUTS_PER_INVOCATION`, and streams them to the plugin.
4. It checks and applies each proposal the plugin yields, writing and committing parcels in batches. Each commit releases the row locks taken so far, so a long run does not hold up the feeder.
5. Inputs the plugin did not use stay `Unassigned`; their row locks are released at the next commit.

If anything fails, whether a check, the plugin or the database, the task fails and only the batch in progress rolls back. Batches already committed stay, and the inputs of the failed batch stay `Unassigned`, so the next run carries on from there. A failure that would repeat on every attempt, such as a missing plugin, invalid `PackerArgs` or an invalid proposal, is not retried: it needs an operator. Other failures, such as an input that changed status under the run, are retried with exponential backoff. A transformation deleted after the sweep listed it is skipped.

The packer mutex is needed because inputs the plugin holds back are locked only until the batch that claimed them commits, so an overlapping run could take them, and the first run would then fail when it writes them.

## The plugin contract

A packer is an asynchronous generator function matching the `Packer` Protocol, called with keyword arguments only. [Add a feeder or packer](../../how-to/add-a-transformation-plugin.md) explains how it is loaded and checked.

| Argument         | Type                     | Meaning                                                                               |
| ---------------- | ------------------------ | ------------------------------------------------------------------------------------- |
| `packer_args`    | a `PluginArgs` subclass  | The transformation's `PackerArgs`, validated against the annotation of this parameter |
| `inputs`         | stream of `PackerInput`  | The claimed inputs, in `InputID` order                                                |
| `flush`          | `bool`                   | Pack groups that would otherwise be held back as too small                            |
| `feeder_active`  | `bool`                   | Whether more inputs may still arrive: the transformation has an enabled feeder        |
| `input_overview` | `dict[InputStatus, int]` | How many of the transformation's inputs are in each status                            |

`PackerInput` carries `input_id`, `parent_input_id`, `lfn`, `lfn_size`, `descriptor` and `error_count`.

The plugin yields proposals, all defined in `diracx.core.models.transformation`:

| Proposal        | Effect                                                                                                                                                                                                                                                                                                                                                  |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ComputeParcel` | A new `Unassigned` parcel made of the given inputs, which move to `Assigned`. Its `requirements` are merged recursively over the transformation's requirements template (nested mappings key by key; any other value, lists included, replaces the template's); `parameters` is the CWL input object; `metadata` is stored as the parcel's annotations. |
| `BadInput`      | The input moves to `Problematic`, and the reason is recorded as an `InputProblematic` event in `TransformationLog`.                                                                                                                                                                                                                                     |
| `DelayInput`    | The inputs get `DelayedUntil` and are not offered again before that time.                                                                                                                                                                                                                                                                               |
| `DataParcel`    | Not supported yet.                                                                                                                                                                                                                                                                                                                                      |

### What the core checks

- Every input in a proposal must have been offered to the plugin in this run.
- No input may appear in more than one proposal in a run.
- Every input must still be `Unassigned` when it is written. The core moves inputs only from `Unassigned` to `Assigned` or to `Problematic`, which the input state machine of [DX-ADR-005](../../../adr/DX-ADR-005_state_machines.md) allows; a test checks that they stay allowed.
- `PackerArgs` must validate against the plugin's arguments model.

### Using `flush` and `feeder_active`

Deciding when to pack a small remainder is the plugin's job, not the core's. While `feeder_active` is true, more inputs may arrive, so a packer that groups inputs can hold back an incomplete group. Once the feeder is off, or when `flush` is set, it should pack what is left, otherwise the transformation never finishes. A transformation without a feeder counts as having its feeder off, as it does for the drain condition of DX-ADR-005: its inputs are expected to be in place already, so its remainder is packed straight away. `input_overview` is there for packers whose thresholds depend on how much of the pool is left.

## Writing and registering a packer

A packer that groups inputs by run number:

<!-- blacken-docs:off -->

```python title="myext/logic/transformations/packers.py"
--8<-- "diracx-logic/tests/transformations/test_by_run_packer.py:by_run_packer"
```

<!-- blacken-docs:on -->

Register it in your extension's `pyproject.toml`:

```toml
[project.entry-points."diracx.transformation.packers"]
ByRun = "myext.logic.transformations.packers:by_run_packer"
```

A transformation then uses it with `Packer = "ByRun"` and, for example, `PackerArgs = {"group_size": 20}`. If both DiracX and the installed extension register the same name, the extension's packer is used, so an extension can replace a packer shipped by DiracX.

A synchronous generator function is rejected when the packer is loaded: it could not wait for the database between pages of inputs, so it would have to be offered every claimed input at once, and anything slow it did would block the worker.

DiracX ships one packer, `FixedSize`, which makes parcels of `group_size` inputs in the order they are offered and holds back a smaller last group until the feeder is off or a flush is requested.

## Configuration

The tasks are configured with environment variables, listed in the [environment variables reference](../../../admin/reference/env-variables.md#packersettings):

- `DIRACX_TASKS_PACKER_ENABLED` turns the periodic sweep on. It is off by default.
- `DIRACX_TASKS_PACKER_INTERVAL_SECONDS` sets how often the sweep runs.
- `DIRACX_TASKS_PACKER_MAX_INPUTS_PER_INVOCATION` caps the inputs offered to a packer in one run.

## Current limitations

- `DataParcel` proposals and transformations of the Data kind raise `NotImplementedError`.
- The journalled counters of DX-ADR-009 are not written yet, and `input_overview` is computed with a `GROUP BY` over `Inputs` ([#1238](https://github.com/DIRACGrid/diracx/issues/1238)).
- The sweep schedules a run for every `Active` transformation each time, even if one is still queued or running for it, so runs that outlast the sweep interval pile up as repeated lock contention ([#1413](https://github.com/DIRACGrid/diracx/issues/1413)).
- Plugins receive only the arguments above. Injecting databases and settings into them, as DX-ADR-006 describes, is not implemented yet.
