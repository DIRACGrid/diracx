# Transformation feeders

A transformation's **feeder** finds the inputs the transformation processes: it issues seeds for a simulation, or queries a file catalog for the files to reconstruct. Feeders are plugins, found by name through an entry-point group ([DX-ADR-006](../../../adr/DX-ADR-006_extensions.md)). DiracX ships its own, such as `Integer`, and an extension can add more or replace one by registering the same name. Like every plugin of the Transformation System, a feeder only proposes: it yields what should be added, and the core writes it to the `TransformationDB`.

This page explains how the core runs feeders and writes what they yield. To write a feeder, see [Add a feeder or packer](../../how-to/add-a-transformation-plugin.md).

Each transformation row stores which feeder it uses (`Feeder`), that feeder's arguments (`FeederArgs`), its bookmark (`FeederState`) and whether it may still run (`FeederEnabled`); the inputs it finds become rows of `Inputs` ([DX-ADR-004](../../../adr/DX-ADR-004_schema.md)). Workgraph submission fills `Feeder` and `FeederArgs` from the `dirac:Feeder` hint of the CWL document, and `FeederEnabled` starts true.

## Overview

```text
FeederSweepTask (periodic)
  → list_feedable_transformation_ids(): the transformations that are Active,
    have a Feeder, and FeederEnabled
  → schedule one FeedTransformationTask per transformation

FeedTransformationTask(transformation_id)
  → hold the transformation's feeder mutex and shared status lock
  → feed_transformation(transformation_db, transformation_id)
      → read the transformation again; skip it if it is no longer feedable
      → load the feeder plugin and validate FeederArgs
      → call the plugin with FeederArgs, FeederState and scouting=False
      → write_feeder_proposals(): write what the plugin yields
```

The code is split across the packages as usual. As with routers, the tasks hold no logic of their own: they decide when a run happens, which locks it holds and whether a failed run is retried, and call `diracx-logic` for the rest.

| Package        | Where                                                         | What                                                                                                                                                                                        |
| -------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `diracx-core`  | `diracx.core.models.transformation`, `diracx.core.exceptions` | the proposals (`FeederInput`, `SetFeederState`, `NoMoreFeederInputs`), with the input fields shared with packers in `TransformationInput`; the `Feeder` Protocol, `InvalidFeederStateError` |
| `diracx-db`    | `TransformationDB`                                            | `list_feedable_transformation_ids`, `get_transformation`, `insert_unassigned_inputs`, `set_feeder_state`, `set_feeder_enabled`                                                              |
| `diracx-logic` | `diracx.logic.transformations`                                | `list_feedable_transformation_ids`, `feed_transformation`, `write_feeder_proposals`, `load_plugin`, `validate_plugin_args`, and the `Integer` feeder in `feeders/`                          |
| `diracx-tasks` | `diracx.tasks.transformations`                                | `FeederSweepTask`, `FeedTransformationTask`, and what it shares with the packer's run task in `base.py`: `TransformationRunTask`, `TransformationRunRetryPolicy`                            |

## The sweep

`FeederSweepTask` is a periodic task, run every 60 seconds (see [Schedule and running by hand](#schedule-and-running-by-hand)). It lists the feedable transformations with `list_feedable_transformation_ids()` from `diracx.logic.transformations`, schedules one `FeedTransformationTask` for each, and returns how many it scheduled. Like every periodic task it holds a mutex on its own class, so only one sweep runs at a time.

The sweep does no feeding itself. One task per transformation, as DX-ADR-006 asks, means a slow feeder delays only its own transformation, while the workers feed many transformations in parallel.

## A feeder run

`FeedTransformationTask` derives from `TransformationRunTask`, the base class it shares with the packer's `PackTransformationTask`, which handles the transformation ID, the locks and the retries. It takes the ID of one transformation, as a string since task arguments are serialised with msgpack. It rewrites the ID in the canonical form of its UUID, lower case with hyphens, since its lock keys are built from the string: an ID spelt in upper case, without hyphens or in braces takes the same locks as the sweep's, and a string that is not a UUID raises `ValueError` before any lock is taken. Once it holds its [locks](#locks), it calls `feed_transformation()` from `diracx.logic.transformations` and returns its result. `feed_transformation()`:

1. Reads the transformation again, in a short transaction of its own. Between the sweep and the run the transformation may have left `Active`, or had its feeder unset or disabled; the run then logs why and returns `False` without loading anything. A transformation that does not exist raises `TransformationNotFoundError`, which the task catches: it logs that the transformation no longer exists and returns `False`, a skip rather than a failure.
2. Loads the plugin named in `Feeder` with `load_plugin()`, from the `diracx.transformation.feeders` entry-point group, which also checks its signature against the `Feeder` Protocol. Loads are cached, so this happens once per worker process.
3. Validates `FeederArgs` against the plugin's arguments model with `validate_plugin_args()`.
4. Calls the plugin with the validated arguments, the stored bookmark (`{}` if there is none) and `scouting=False`.
5. Hands the async iterator the plugin returns to `write_feeder_proposals()`, and returns `True`.

The task asks for its database as `Annotated[TransformationDB, NoTransaction()]`, so the task framework opens no transaction around the run. `feed_transformation()` opens its own instead: one to read the transformation, then one per batch of proposals, so a long run commits its progress as it goes rather than holding a single transaction until the feeder is done.

## Writing what the feeder yields

`write_feeder_proposals()`, in `diracx.logic.transformations.feeding`, writes the proposals of any feeder; it does not know which plugin produced them. It reads them in order and keeps the `FeederInput`s in a pending batch of at most `input_batch_size` (1000 by default):

| The feeder yields    | The core                                                                                                          |
| -------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `FeederInput`        | adds it to the pending batch. If the batch is already full, the batch is first inserted and committed on its own. |
| `SetFeederState`     | inserts the pending batch and replaces `FeederState`, in one transaction.                                         |
| `NoMoreFeederInputs` | inserts the pending batch and clears `FeederEnabled`, in one transaction, then stops reading from the feeder.     |
| anything else        | raises `TypeError`, since the feeder has broken its contract.                                                     |

If the feeder ends without `NoMoreFeederInputs`, the inputs still pending are committed and the bookmark is left as it was.

The result is that the stored bookmark is never ahead of the inputs it covers, since it commits with them or after them. Inputs can be ahead of the bookmark: a full batch is committed before the next `SetFeederState`, and a run that fails part way keeps the batches it committed. The next run starts again from the older bookmark and yields some inputs a second time, which is harmless because the core deduplicates them. The two sizes are independent: how many inputs are committed at once is the core's `input_batch_size`, while how often a bookmark is stored is up to the feeder. A full batch is held back until the next input arrives, so a feeder whose bookmark interval equals `input_batch_size`, as `Integer`'s does by default, gets each batch committed together with its bookmark.

### Deduplication

`insert_unassigned_inputs()` computes each input's `InputHash`: the leftmost 16 bytes of the SHA-256 digest of the RFC 8785 canonical JSON of `(lfn, descriptor)`, a missing descriptor counting as `{}`. It skips an input whose hash the transformation already has, or that appeared earlier in the same call; the unique key on `(TransformationID, InputHash)` backs this in the database. Each new row gets a UUIDv7 `InputID` and the status `Unassigned`, with the `lfn`, `lfn_size`, `descriptor` and `delayed_until` of its proposal.

## Locks

A feeder run holds two locks on its transformation:

- `MutexLock(TRANSFORMATION, id, "feeder")`: one feeder run per transformation at a time, which is what makes the bookmark safe (DX-ADR-006). The key is specific to the feeder, so it does not keep out other tasks on the transformation, such as its packer.
- `SharedRWLock(TRANSFORMATION, id, "status")`: shared between all the tasks that need the transformation's status to stay as it is. A task that changes the status is meant to take the exclusive side, and so waits for the runs in progress to end.

A run that finds a lock held is put back by the worker and tried again 5 seconds later, for as long as the lock is held. If a run lasts longer than the sweep interval, the next sweep schedules another run of the same transformation; it waits for the first to finish and then does whatever work is left, which is often nothing.

## Errors and retries

`FeedTransformationTask` is retried with exponential backoff (`TransformationRunRetryPolicy`: up to two retries, after 60 and then 120 seconds), except for errors that would fail the same way on every attempt and need an operator instead:

- `ConfigurationError`: no feeder is registered under the name, it cannot be loaded, it does not match the contract, or its arguments do not validate against its model;
- `InvalidFeederStateError`: the feeder cannot read the stored bookmark;
- `TypeError`: the feeder yields something other than a proposal.

Whatever was committed before a failure stays, and the transformation stays feedable, so the next sweep schedules another run, which resumes from the last bookmark.

## Schedule and running by hand

The sweep is enabled and runs every 60 seconds. Both are set on the class: `default_schedule = IntervalSeconds(60)`, and the `_enabled` flag that every `PeriodicBaseTask` has, true by default. There are no settings or environment variables for either. Being enabled costs one query per sweep, which schedules nothing until a transformation is `Active` with an enabled feeder. Both tasks need `DIRACX_DB_URL_TRANSFORMATIONDB`.

Either task can be run once with `diracx-tasks call` ([Run a task manually](../../../admin/how-to/tasks/run-task-manually.md)):

```bash
diracx-tasks call transformations:FeederSweepTask
diracx-tasks call transformations:FeedTransformationTask --args '["0199c5a4-7c1e-7d3f-8a2b-3c4d5e6f7a8b"]'
```

## The `Integer` feeder

DiracX ships one feeder, `Integer` (`diracx.logic.transformations.feeders.integer_feeder`). It issues seeds, inputs whose descriptor is `{"seed": n}`, from its bookmark `next_seed` (0 on the first run) up to `max_count`, excluded. It yields a bookmark after every `BOOKMARK_INTERVAL` (1000) seeds, a last one at `max_count`, then `NoMoreFeederInputs`; run again after that, it yields only `NoMoreFeederInputs`. It ignores `scouting`, and raises `InvalidFeederStateError` if `next_seed` is not an integer. The bookmark interval is a constant of the plugin rather than one of its arguments, so the workgraph document cannot set it.

```yaml
inputs:
  events:
    dirac:Feeder:
      name: Integer
      args: {max_count: 1000}
```

## Where the implementation differs from the ADRs

- **Async plugins.** DX-ADR-006 sketches feeders as synchronous generators. They are async generator functions, so that a feeder can await a catalog without blocking the worker, and the parameters the core injects default to `INJECTED`; [Add a feeder or packer](../../how-to/add-a-transformation-plugin.md) explains both.
- **Proposal names.** DX-ADR-006 sketches `Input`, `FileInput` and `NoMoreInputs`. There is one `FeederInput`, a file when its `lfn` and `lfn_size` are set, and `NoMoreFeederInputs`.
- **Inputs committed before their bookmark.** DX-ADR-006 has `SetFeederState` commit with the inputs yielded before it. It does, at the latest, but inputs may also be committed earlier in batches, which bounds the memory and the transaction a long run needs. The guarantee of DX-ADR-004, that the bookmark never claims an input that was not inserted, still holds.
- **`InputHash`.** DX-ADR-004 draws it as XXH3-128, and leaves the choice of hash open. It is the truncated SHA-256 above, computed with the canonicaliser already used for the content hashes of DX-ADR-007.
- **Which transformations are swept.** DX-ADR-006 has the sweep enqueue a task per active transformation. It enqueues one per feedable transformation, `Active` with a feeder that is enabled, and each run checks that again before it starts.

## Limitations

- **Scouting.** Feeders are always called with `scouting=False`, as `feed_transformation()` cannot yet read whether the transformation's workgraph is `Scouting`.
- **Injected dependencies.** `feed_transformation()` does not resolve `INJECTED` parameters yet, so `load_plugin()` refuses a feeder that declares one.
- **The feeder is checked late.** Workgraph submission (`submit_workgraph()`) checks only the shape of the `dirac:Feeder` hint, not that a feeder of that name exists or that its arguments match the feeder's model. Either mistake is found by the first feeder run, which raises `ConfigurationError` and is not retried. The transformation stays feedable, though, so every later sweep schedules a new run that fails the same way, until the transformation is fixed or its feeder disabled.
- **Fixed schedule.** DX-ADR-001 makes a periodic task's schedule and enabled flag defaults that the configuration can override, for all VOs or per VO, with the model described in [Tasks configuration reference](../../../admin/reference/tasks-configuration.md). The scheduler does not read that configuration yet ([#830](https://github.com/DIRACGrid/diracx/issues/830)), so changing how often the sweep runs, or turning it off, means changing the class.
- **Queued runs.** Nothing stops the sweep from scheduling a run for a transformation that already has one waiting, and a run waiting on a lock is retried without limit. A feeder that runs for longer than the sweep interval therefore collects waiting runs.
- **Feeders still to come.** The edge feeder that reads a producer's outputs ([#1087](https://github.com/DIRACGrid/diracx/issues/1087)), catalog feeders, the reconciliation action at `Finalizing`, the hooks that change `FeederArgs` or disable a feeder, the input counters of [DX-ADR-009](../../../adr/DX-ADR-009_counters.md), and pinning a feeder's version per transformation are all future work ([#1082](https://github.com/DIRACGrid/diracx/issues/1082)).
