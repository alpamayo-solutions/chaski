"""``chaski.DataOpsService``: a :class:`chaski.Service` that runs producers.

To the node it is one more local service: it registers, publishes
``_ServiceDetails`` and opens the door like any ``Service``, and adds the
producer runtime.

* **One ingest lane**: :class:`~chaski.dataops.ingest.Ingest` over
  ``self.stream("metrics", cursor="ingest-<generation>", signal_ids=...)``,
  acking after processing. There is no second path to the data.
* **MQTT wakes the ingest for the service's own inputs**:
  :meth:`DataOpsService._wake_on_inputs` subscribes the ``_Metric`` topic of
  each resolved input signal at QoS 0, again whenever the inputs resolve
  anew, and turns a burst of messages into one wake. The payload is not read.
* **The buffer is the only local state**: one SQLite
  :class:`~chaski.dataops.buffer.Buffer` under ``data_dir`` holds input
  windows and watermarks; :func:`trim_buffer` prunes it.
* **The historian is optional and read-only**: pass a
  :class:`~chaski.dataops.inputs.Historian` as ``historian=``, or let the
  service build a :class:`~chaski.dataops.NodeHistorian` over the node's API
  from a service account's environment. The SDK ships no database driver.
* **Outputs are catalogued**: :func:`~chaski.dataops.outputs.build_catalogue`
  declares them into the service's own catalogue, which is published as a
  ``_DataTags`` record like a connector's; annotations are ``_Annotation``
  records.
* **A code change replays**: a ``replay`` job of the backfill runner, keyed
  by :func:`~chaski.dataops.codehash.compute_code_hash`
  (:mod:`chaski.dataops.backfill`, "Replay").
* **History older than the stream is backfilled**: a producer that declares
  ``backfill`` is run once over its horizon from the historian, in windows,
  before its live dispatch starts, or beside it in ``independent`` mode
  (:mod:`chaski.dataops.backfill`);
  :meth:`DataOpsService.request_backfill` repairs a range.
* **``_Constant``/``_Signal`` are watched, not ingested**:
  :mod:`chaski.dataops.watch` subscribes ``@on_constant``/``@on_signal``
  triggers directly on the node's retained records — neither contract has a
  stream to poll or buffer.

Startup order inside :meth:`DataOpsService.serve`:

 1. ``start()``: connect, register, open the door, then open the buffer
 2. instantiate every producer, attach it and run ``setup()``; a producer
    whose ``setup()`` raises is reported (health door, ``producers_not_started``
    finding) and left out of this run: its outputs stay catalogued, none of
    its triggers is wired, and the other producers run. A code change or a
    restart runs its ``setup()`` again
 3. open the live resolution index (an unplaced local service: one KV read,
    then the node's retained ``_SystemElement``/``_Signal``/``_AnnotationType``
    records over MQTT), publish the ``SignalOutput`` catalogue if it changed,
    and bind every output, ``AnnotationOutput`` included
 4. run every producer's ``on_ready()`` — outputs are bound, and no trigger
    has fired yet, so this is where startup compute belongs
 5. check every input window against the broker's metrics retention
 6. record the first backfill of every producer that declares one and hold
    its live triggers unless it is ``independent``
    (:mod:`chaski.dataops.backfill`), then build the
    ``signal_id -> [handler]`` dispatch table and the set of input signal ids
 7. record a replay of every producer whose code hash changed, a new one
    included, and hold its live triggers: the backfill runner feeds the
    buffered records through the live handlers in windows, beside startup,
    and hands over at the live edge. Unchanged producers get their
    checkpoint back
 8. retire the ingest cursors of earlier buffer generations (a lost or
    deleted buffer starts a new generation; nothing reads its old cursor)
 9. start the ingest task, and resolve again whenever the live index changes
    (:func:`follow_index`); without one, whenever a ``_Signal`` record under
    the service changes, and after every reconnect; start the backfill runner
 10. subscribe every ``@on_constant``/``@on_signal`` trigger
     (:mod:`chaski.dataops.watch`); the input topics that wake the ingest
     are subscribed when its stream opens (step 8)
 11. schedule cron and interval ticks, and the periodic buffer trim
 12. open the health door and block until ``stop``, then unwind in reverse
     and ``close()``

Every producer runs on a worker of its own from step 2 on
(:mod:`chaski.dataops.worker`): one thread with one event loop, on which its
``setup``/``on_ready``/``teardown``, handlers, ticks, commands and backfill
windows run one at a time. The service's loop only routes work to the workers
and awaits the results; it never runs producer code and never waits on a
thread lock.

Every background task of steps 9 to 11, the backfill runner with the
replays of step 7 included, runs under :func:`supervise`: a task
that raises is logged at once, counted in ``handler_health`` (degraded, then
unhealthy) and restarted with jittered backoff. None dies silently.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import importlib
import logging
import pkgutil
import signal
import sys
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import fields
from pathlib import Path
from typing import Any, cast

import httpx
from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from colca_data_contracts import Metric, ServiceType

from chaski.door import Door, Gap, Record, Stream
from chaski.failures import HandlerHealth, Reject
from chaski.outage import Outage, expected_failure, warn_failure
from chaski.publishing import PublishBatch
from chaski.retained_view import ViewScope
from chaski.service import Service

from . import commands, health, resolve, ticks, watch
from .backfill import DEFAULT_BUSY, DEFAULT_RATE, DEFAULT_STALL_AFTER_S, GAP_REPAIR, BackfillRunner
from .backfill import request as record_backfill_request
from .base import PageCheckpoints, Producer, Runtime, event_time, save_checkpoint, state_copy
from .buffer import Buffer
from .ingest import Ingest, cursor_name
from .inputs import Historian, declared_inputs, validate_windows
from .outputs import SignalOutput, bind_annotation_outputs, build_catalogue, declared_outputs, resolved_outputs
from .scheduling import record_rejection
from .triggers import CronSpec, IntervalSpec, OnCommandSpec, OnConstantSpec, OnMetricSpec, OnSignalSpec
from .worker import ProducerWorker, call_on_worker, on_worker

log = logging.getLogger("chaski.dataops")

#: A burst of input metrics within this window wakes the ingest once.
WAKE_COALESCE_S = 0.2
#: After a failed read of the input topics, the first retry waits this long,
#: doubling per consecutive failure up to :data:`WAKE_RETRY_MAX_S`.
WAKE_RETRY_S = 1.0
WAKE_RETRY_MAX_S = 30.0
#: colca's default metrics retention — what a declared window is checked
#: against when the service is given no ``retention=`` of its own.
DEFAULT_RETENTION_S = 14 * 24 * 3600.0
#: After a change to the resolution index, wait this long for the rest of a
#: burst (a plant model applied, a batch of bindings) before resolving again.
INDEX_SETTLE_S = 0.5
#: A failed seed of the resolution index is retried after this long,
#: doubling per consecutive failure up to :data:`WAKE_RETRY_MAX_S`.
INDEX_RETRY_S = 1.0
_METRIC_FIELDS = {f.name for f in fields(Metric)}
#: The retained finding that names input records pruned before they were read.
GAP_FINDING = "stream_gap"
#: The retained ``_Finding`` naming producers that could not start in this run.
NOT_STARTED_FINDING = "producers_not_started"


def _error_text(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"[:200]


#: The verb, below the service's own path, of the command accepting their loss.
ACCEPT_GAP = "acceptGap"
ACCEPT_GAP_CONTRACT = "_CmdMaintain"
#: The cursor its executor reads the commands stream with.
ACCEPT_GAP_CURSOR = "accept-gap"
#: A gap's repair covers this much more on either side of what the node
#: stored in it: event times differ from storage times.
GAP_MARGIN_S = 3600.0


def _iso_span(span: tuple[float, float]) -> str:
    from datetime import UTC, datetime

    start, end = (datetime.fromtimestamp(ts, UTC).isoformat(timespec="seconds") for ts in span)
    return f"{start} to {end}"


def _gap_detail(gap: Gap) -> dict[str, Any]:
    return {
        "from_offset": gap.from_offset,
        "to_offset": gap.to_offset,
        "first_ts": gap.first_ts,
        "last_ts": gap.last_ts,
        "approx": gap.approx,
    }


# ─── discovery ──────────────────────────────────────────────────────────────


def import_package(package: str) -> list[str]:
    """Import ``package`` and every submodule, so their ``Producer`` subclasses
    register. Returns the imported module names; a missing package logs a
    warning and returns an empty list."""
    try:
        pkg = importlib.import_module(package)
    except ModuleNotFoundError:
        log.warning("Producer package %s not found — skipping", package)
        return []
    names = [package]
    if not hasattr(pkg, "__path__"):
        log.debug("Producer package %s is a single module, already imported", package)
        return names
    for module_info in pkgutil.walk_packages(pkg.__path__, prefix=f"{package}."):
        importlib.import_module(module_info.name)
        names.append(module_info.name)
        log.debug("Imported producer module %s", module_info.name)
    return names


def _claim_producers_built_in(module_names: Iterable[str]) -> None:
    """Point a producer built with ``type()`` at the module that holds it.

    Such a class names the module that made the call as its own (``abc``, for
    ``Producer``'s metaclass), so discovery would skip it and its code hash
    would cover the wrong source.
    """
    for module_name in module_names:
        module = sys.modules.get(module_name)
        if module is None:
            continue
        for value in list(vars(module).values()):
            if isinstance(value, type) and issubclass(value, Producer) and not _held_by_own_module(value):
                value.__module__ = module_name


def _held_by_own_module(cls: type) -> bool:
    obj: Any = sys.modules.get(cls.__module__)
    for part in cls.__qualname__.split("."):
        obj = getattr(obj, part, None)
    return obj is cls


def import_directory(path: Path, failed: dict[str, BaseException] | None = None) -> list[str]:
    """Import every top-level ``*.py`` under ``path`` so its ``Producer``
    subclasses register. Returns the imported module names.

    The directory goes on ``sys.path`` and each file is imported by its stem,
    so the modules can import each other (``from machine_base import
    MachineBase``). Files starting with ``_`` and subdirectories are skipped.
    A module that fails to import is logged and skipped, and its error put in
    ``failed`` under the module's name.
    """
    path = Path(path)
    if not path.is_dir():
        log.info("No producer directory at %s — nothing imported from it", path)
        return []

    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

    imported: list[str] = []
    for py in sorted(path.glob("*.py")):
        if py.name.startswith("_"):
            continue
        try:
            importlib.import_module(py.stem)
            log.info("Imported producer module %s", py.stem)
            imported.append(py.stem)
        except Exception as exc:
            log.exception("Producer module %s failed to import — skipping", py.stem)
            if failed is not None:
                failed[py.stem] = exc
    return imported


# ─── ticks: on the scheduler, off the loop ─────────────────────────────────


def off_loop(method, spec: CronSpec | IntervalSpec | None = None):
    """A producer tick as a job the scheduler runs off the event loop.

    APScheduler runs the job on the tick threads (:func:`use_tick_threads`);
    the job hands the tick to the producer's worker
    (:mod:`chaski.dataops.worker`) and waits for it there, so the tick runs
    after whatever the producer is doing, never beside it.
    ``max_instances=1`` keeps a slow tick from overlapping itself.

    With its ``spec``, the tick records the instant it ran for and accounts for
    the instants it missed (:mod:`chaski.dataops.ticks`), through the
    runtime's ``missed_ticks``.
    """

    instance = method.__self__
    consumer = f"{instance.name}.{method.__name__}"
    outage = Outage(log, consumer, recovered_as="succeeded again")

    async def tick() -> None:
        batch = PublishBatch()
        try:
            await _in_batch(batch, method)
        except Reject as rejected:
            await asyncio.to_thread(batch.settle)
            await asyncio.to_thread(
                record_rejection, instance._runtime, consumer, {"timer": consumer, "at": time.time()}, rejected
            )
        except BaseException:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(batch.settle)
            raise
        else:
            # A tick ends when the node confirmed what it published.
            await asyncio.to_thread(batch.settle)

    @functools.wraps(method)
    def job() -> None:
        if _held(instance):
            return  # its backfill runs this tick at its instant
        runtime = instance._runtime
        health = getattr(runtime, "handler_health", None)
        missed: ticks.MissedTicks | None = getattr(runtime, "missed_ticks", None)
        at = ticks.due(spec, time.time()) if spec is not None else None
        try:
            call_on_worker(instance, tick)
        except Exception as exc:
            # The next tick runs the method again. An expected failure (Colca
            # away) is logged here without a traceback; anything else is
            # raised for APScheduler to log with its traceback.
            if health is not None:
                health.failed(consumer, exc)
            _ran(missed, instance, method.__name__, spec, at)
            if outage.failed(exc):
                return
            raise
        _ran(missed, instance, method.__name__, spec, at)
        if health is not None:
            health.succeeded(consumer)
        outage.recovered()

    return job


def _ran(
    missed: ticks.MissedTicks | None, instance: Producer, tick: str, spec: CronSpec | IntervalSpec | None, at: Any
) -> None:
    """Record that a live tick ran (or failed) for its instant ``at``."""
    if missed is None or spec is None or at is None:
        return
    try:
        missed.ran(instance, tick, spec, at)
    except Exception as exc:
        warn_failure(log, exc, f"Could not record the progress of {instance.name}.{tick}")


async def _in_batch(batch: PublishBatch, method: Callable[[], Awaitable[Any]]) -> Any:
    """Run ``method()`` with its writes pipelined into ``batch``."""
    with batch.active():
        return await method()


def use_tick_threads(scheduler: AsyncIOScheduler) -> None:
    """Run the scheduler's jobs on a thread pool of their own, one thread per
    job. Call it after the last ``add_job`` and before ``start``.

    APScheduler's asyncio executor runs a plain function on the loop's default
    thread pool, the one ``asyncio.to_thread`` uses. A tick waits for its
    producer's worker (:func:`off_loop`); on that pool, enough waiting ticks
    would starve everything else that uses it (chaski 0.26.11 to 0.27.1 stopped
    an edge that way). With a thread per job (``max_instances=1`` each), a tick
    waiting for a busy producer never delays another producer's tick.
    """
    workers = max(1, len(scheduler.get_jobs()))
    scheduler.add_executor(
        ThreadPoolExecutor(max_workers=workers, pool_kwargs={"thread_name_prefix": "dataops-tick"}), "default"
    )


def schedule_periodic(scheduler: AsyncIOScheduler, instance: Producer) -> int:
    """Wire each (method, cron-or-interval) pair onto the scheduler.

    ``OnMetricSpec`` triggers are not scheduled here; they are in the dispatch
    table from :func:`build_dispatch`. ``OnConstantSpec``/``OnSignalSpec``
    triggers are not scheduled here either; :func:`watch.gather_triggers`
    subscribes them onto the constant/signal MQTT watch. ``OnCommandSpec``
    triggers run on :class:`commands.CommandExecutor`. Every job this
    function DOES schedule is wrapped by :func:`off_loop`.
    """
    count = 0
    for method_name, spec in instance.__class__._triggers:
        method = getattr(instance, method_name)
        if isinstance(spec, CronSpec):
            ap_trigger = ticks.live_trigger(spec)
            kind = f"cron({spec.expression!r})"
        elif isinstance(spec, IntervalSpec):
            ap_trigger = ticks.live_trigger(spec)
            kind = f"every({spec.seconds}s)"
        elif isinstance(spec, OnMetricSpec | OnConstantSpec | OnSignalSpec | OnCommandSpec):
            continue  # each owned and scheduled elsewhere (see docstring)
        else:
            log.warning("Unknown trigger spec %r on %s.%s — skipped", spec, instance.name, method_name)
            continue

        job_id = f"{instance.name}.{method_name}::{kind}"
        scheduler.add_job(
            off_loop(method, spec),
            trigger=ap_trigger,
            id=job_id,
            name=job_id,
            replace_existing=True,
            coalesce=True,  # if late, run once not N times
            max_instances=1,  # never overlap a slow method with itself
            misfire_grace_time=60,
        )
        log.debug("Scheduled %s.%s with %s", instance.name, method_name, kind)
        count += 1
    if count:
        log.info("Scheduled %d periodic job(s) for %s", count, instance.name)
    return count


# ─── on_metric dispatch (feeds the Ingest loop) ─────────────────────────────


def build_dispatch(
    runtime: Runtime,
    instances: list[Producer],
) -> tuple[dict[str, list], list[str], int]:
    """Resolve one pass's worth of names from a single KV read.

    A live runtime reuses dispatch while its watched definition index is
    unchanged. Definition events and reconnects force re-resolution. Runtimes
    without a definition subscription retain fresh reads on every pass.

    `forget_resolved` runs only when this pass pinned a fresh snapshot. If the
    read fails, inputs keep the ids they resolved before and only inputs that
    never resolved are attempted, so a refused read never looks like every
    signal disappeared.
    """
    with resolve.one_pass(runtime.door) as pinned:
        index = resolve._pinned_index() if pinned else None
        cache_key = (index, tuple(instances))
        previous = getattr(runtime, "_resolved_dispatch", None)
        watched = getattr(runtime.door, "_dataops_definitions", None) is not None
        if watched and previous is not None and previous[0][0] is index and previous[0][1] == cache_key[1]:
            return previous[1]
        if pinned:
            forget_resolved(instances)
        else:
            log.warning(
                "Could not pin a KV snapshot for this resolution pass — "
                "keeping every already-resolved input's id rather than risk "
                "narrowing the fetch filter below what is actually bound."
            )
        result = _resolve_dispatch(instances)
        for instance in instances:
            for _name, output in declared_outputs(instance):
                if isinstance(output, SignalOutput):
                    output.flush()
        if watched and pinned:
            cast(Any, runtime)._resolved_dispatch = (cache_key, result)
        return result


def forget_resolved(instances: list[Producer]) -> None:
    """Drop every held id, inputs and outputs together, so this pass resolves
    them again. Called only when `build_dispatch` pinned a fresh index.
    """
    for instance in instances:
        for _name, declared_input in declared_inputs(instance):
            declared_input.forget()
        for _name, declared_output in resolved_outputs(instance):
            declared_output.forget()


def _resolve_dispatch(
    instances: list[Producer],
) -> tuple[dict[str, list], list[str], int]:
    """Walk every producer's declared inputs and ``@on_metric`` triggers, and
    return ``(dispatch, signal_ids, unresolved)``.

    ``dispatch`` maps ``signal_id -> [async handler(record), ...]`` for
    :class:`~chaski.dataops.ingest.Ingest`, built only from ``@on_metric``
    declarations.

    ``signal_ids`` is the union of every declared input's signal id, sent with
    the fetch. It is wider than the dispatch keys, because a producer driven
    only by ticks still needs its inputs in the buffer.

    ``unresolved`` counts inputs that could not be resolved. They are logged,
    left out of both, and resolved again by :func:`follow_index` once they
    are commissioned; producers often start before their signals are.
    """
    dispatch: dict[str, list] = {}
    signal_ids: dict[str, None] = {}  # ordered de-dup, dict as a set
    unresolved = 0

    for instance in instances:
        cls = type(instance)

        # Resolve every declared SignalRangeInput on this producer exactly
        # once, whatever triggers it (or none at all).
        resolved: dict[str, str] = {}
        for attr_name, input_attr in declared_inputs(instance):
            try:
                signal_id = input_attr.signal_id
            except Exception as exc:
                log.warning(
                    "%s.%s: cannot resolve signal_id for declared input %r yet (%s) — "
                    "excluded from the fetch filter and dispatch until it resolves",
                    instance.name,
                    attr_name,
                    input_attr.signal_name,
                    exc,
                )
                unresolved += 1
                continue
            resolved[attr_name] = signal_id
            signal_ids.setdefault(signal_id, None)

        for method_name, spec in cls._triggers:
            if not isinstance(spec, OnMetricSpec):
                continue
            if spec.input_name not in resolved:
                if getattr(instance, spec.input_name, None) is None:
                    log.error(
                        "%s.%s declares @on_metric(%r) but %r is not a class attribute — skipped",
                        instance.name,
                        method_name,
                        spec.input_name,
                        spec.input_name,
                    )
                # else: a declared input that failed resolution above —
                # already warned there, skip this handler silently.
                continue

            signal_id = resolved[spec.input_name]
            method = getattr(instance, method_name)
            dispatch.setdefault(signal_id, []).append(make_handler(method))
            # One line per handler is DEBUG: a node with many producers re-resolves
            # on every definition change, and the per-handler lines then dominate
            # its log. The INFO summary below states the outcome once per pass.
            log.debug(
                "Will dispatch %s.%s for signal_id=%s (input %s)",
                instance.name,
                method_name,
                signal_id,
                spec.input_name,
            )

    log.info(
        "Dispatch bound: %d handler(s) on %d signal(s) for %d producer(s); %d input(s) unresolved",
        sum(len(handlers) for handlers in dispatch.values()),
        len(dispatch),
        len(instances),
        unresolved,
    )
    return dispatch, list(signal_ids), unresolved


#: A restarted task that runs this long without failing counts as recovered.
TASK_STABLE_S = 30.0
#: Upper bound on the backoff before a crashed task is restarted.
TASK_BACKOFF_MAX_S = 30.0


async def supervise(
    name: str,
    start: Callable[[], Awaitable[Any]],
    stop: asyncio.Event,
    health: HandlerHealth,
    *,
    stable_s: float = TASK_STABLE_S,
    backoff_max_s: float = TASK_BACKOFF_MAX_S,
) -> None:
    """Run the coroutine ``start()`` makes until it returns or ``stop`` is set.

    When it raises, the exception is logged at once, ``health`` counts it as
    ``task <name>`` (degraded; unhealthy after repeated crashes), and a new
    coroutine starts after a jittered backoff. A restarted task that runs
    ``stable_s`` without failing clears the count. Cancelling the supervisor
    cancels the task.
    """
    from chaski.retry import Backoff

    consumer = f"task {name}"
    retry = Backoff(minimum=0.5, maximum=backoff_max_s)
    outage = Outage(log, name, recovered_as="running again")
    while True:
        task = asyncio.ensure_future(start())
        try:
            if retry.failures:
                done, _pending = await asyncio.wait({task}, timeout=stable_s)
                if not done:
                    health.succeeded(consumer)
                    retry.reset()
                    outage.recovered()
            await task
            if retry.failures:
                health.succeeded(consumer)
            outage.recovered()
            return
        except asyncio.CancelledError:
            task.cancel()
            with contextlib.suppress(BaseException):
                await task
            raise
        except Exception as exc:
            if stop.is_set():
                log.error("%s failed while stopping", name, exc_info=exc)
                return
            count = health.failed(consumer, exc)
            delay = retry.delay(exc)
            if not outage.failed(exc, delay=delay):
                log.error("%s crashed (%d in a row); restarting it in %.1fs", name, count, delay, exc_info=exc)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
            if stop.is_set():
                return


async def reresolve_loop(
    runtime, instances, ingest, stop, ensure_running, *, known: Iterable[str] = (), resolved_late=None
) -> None:
    """Rebind on definition updates, including reconnect and late commissioning.

    The ingest's cursor has passed the records of an input that resolves only
    now; ``resolved_late(signal_ids)`` is told which inputs did (``known``: the
    ones read from the start), to repair what they missed.

    A pass that fails while the definition view is unavailable (Colca away)
    waits for the view to become available again and retries at once: the
    view's recovery is the event it resumes on, not a backoff step. A pass
    that fails while the view is available retries with backoff, or at once
    when the definitions change meanwhile.
    """
    cache = getattr(runtime.door, "_dataops_definitions", None)
    if cache is None:
        raise RuntimeError("DataOps requires its subscribed definition cache")
    from chaski.retry import Backoff

    retry = Backoff()
    outage = Outage(log, "Definition bindings")
    active_dispatch = None
    read = set(known)
    while not stop.is_set():
        version = cache.changes.version
        try:
            dispatch, signal_ids, _unresolved = await asyncio.to_thread(build_dispatch, runtime, instances)
            if dispatch is not active_dispatch:
                ingest.rebind(dispatch, signal_ids or [])
                active_dispatch = dispatch
                late = [signal_id for signal_id in signal_ids if signal_id not in read]
                read.update(signal_ids)
                if late and resolved_late is not None:
                    try:
                        await asyncio.to_thread(resolved_late, late)
                    except Exception as exc:
                        warn_failure(log, exc, "Could not repair the inputs that resolved late")
                if signal_ids:
                    ensure_running()
            retry.reset()
            outage.recovered()
            await cache.changes.wait_async(version, stop=stop)
        except Exception as exc:
            if not getattr(cache, "live", True):
                # Colca away: resume when the view is available again.
                if not outage.failed(exc):
                    log.error(
                        "Could not refresh definition bindings; retrying once definitions are available", exc_info=exc
                    )
                seen = version
                while not stop.is_set() and not getattr(cache, "live", True):
                    await cache.changes.wait_async(seen, stop=stop)
                    seen = cache.changes.version
                continue
            if cache.changes.version != version:
                # The view recovered or changed during the pass: retry with it now.
                if not outage.failed(exc):
                    log.error(
                        "Could not refresh definition bindings; retrying with the changed definitions", exc_info=exc
                    )
                continue
            delay = retry.delay(exc)
            if not outage.failed(exc, delay=delay):
                log.error("Could not refresh definition bindings; retrying in %.1fs", delay, exc_info=exc)
            await cache.changes.wait_async(version, delay, stop=stop)


#: What the buffer keeps beyond a signal's widest declared window.
TRIM_MARGIN_S = 3600.0


def compute_trim_horizons(
    instances: list[Producer],
    floor_s: float,
    *,
    margin_s: float = TRIM_MARGIN_S,
    behind: dict[str, float] | None = None,
) -> dict[str, float]:
    """Per-signal trim horizon: the widest window any producer declares on the
    signal plus ``margin_s``, at least ``floor_s``.

    ``floor_s`` is what a code-change replay can reach back (:mod:`.backfill`,
    "Replay": it reads the buffer from its earliest point); by default it is
    the broker's metrics retention, as before (see ``buffer_floor`` on
    :class:`DataOpsService`). ``behind`` names, per producer, how many seconds
    of pending work (a backfill or replay on the live instance, ticks to catch
    up) lag behind the wall clock: its inputs keep that much more, so a trim
    never deletes what that work still reads. Unresolved inputs are skipped;
    nothing lands in the buffer for them yet.
    """
    behind = behind or {}
    horizons: dict[str, float] = {}
    for instance in instances:
        lag = max(0.0, behind.get(instance.name, 0.0))
        for attr_name, input_attr in declared_inputs(instance):
            try:
                signal_id = input_attr.signal_id
            except Exception as exc:
                log.debug(
                    "%s.%s: cannot resolve signal_id for declared input %r yet (%s) — "
                    "excluded from the trim horizon until it resolves",
                    instance.name,
                    attr_name,
                    input_attr.signal_name,
                    exc,
                )
                continue
            horizon = max(input_attr.window_s + margin_s + lag, floor_s)
            if horizon > horizons.get(signal_id, 0.0):
                horizons[signal_id] = horizon
    return horizons


def trim_buffer(
    buffer: Buffer,
    instances: list[Producer],
    floor_s: float,
    *,
    margin_s: float = TRIM_MARGIN_S,
    behind: Callable[[], dict[str, float]] | None = None,
    caught_up: Callable[[], bool] | None = None,
) -> int:
    """Periodic job: drop buffered points older than each signal's horizon.

    Horizons are recomputed from the currently resolved inputs on every run,
    so a signal that resolves late is trimmed too; resolved ids are held in
    memory, so this needs no KV scan. While the ingest has not caught up with
    the stream (``caught_up``), nothing is trimmed: the records it still
    handles read windows that end in the past. The trim runs in short
    statements on the buffer's writer (:meth:`Buffer.trim`), so it never holds
    up ingest. A plain function, run on a thread of its own. Returns the rows
    deleted."""
    if caught_up is not None and not caught_up():
        log.info("Buffer trim skipped: the ingest is still catching up with the stream")
        return 0
    began = time.monotonic()
    horizons = compute_trim_horizons(instances, floor_s, margin_s=margin_s, behind=behind() if behind else None)
    deleted = buffer.trim(horizons)
    if deleted:
        log.info(
            "Buffer trim: deleted %d point(s) past their per-signal horizon in %.1f s",
            deleted,
            time.monotonic() - began,
        )
    else:
        log.debug("Buffer trim: nothing past its per-signal horizon")
    return deleted


def make_handler(method):
    """Adapt a producer's ``@on_metric`` method (``async def f(self, metric)``)
    into an Ingest handler (``async def h(record)``) that decodes the payload
    into a ``Metric``. It runs on the producer's worker; its ``producer``
    names the instance for the ingest to route it to.

    Within an ingest page (:class:`~chaski.dataops.base.PageCheckpoints`) a
    checkpointed producer's state is kept and saved once per page; outside
    one, around every record."""

    async def _handler(record: Record) -> None:
        if record.offset >= 0 and _held(method.__self__):
            return  # buffered; its backfill handles it before live dispatch resumes
        metric = decode_metric(record)
        instance = method.__self__
        if instance.state_version is not None and record.offset >= 0:
            page = PageCheckpoints.current()
            if page is not None:
                await page.handle(instance, method, metric, record)
                return
        await _handle_one(instance, method, metric, record)

    _handler.consumer = f"{method.__self__.name}.{method.__name__}"
    _handler.producer = method.__self__
    return _handler


async def _handle_one(instance: Producer, method: Any, metric: Metric, record: Record) -> None:
    """One ``@on_metric`` call outside an ingest page, its checkpoint after it."""
    with event_time(float(metric.timestamp)):
        checkpointed = instance.state_version is not None and record.offset >= 0
        key = method.__name__
        if checkpointed and record.offset <= instance._handled_offsets.get(key, -1):
            return
        previous = state_copy(instance) if checkpointed else None
        try:
            await method(metric)
            if checkpointed:
                offsets = dict(instance._handled_offsets)
                instance._handled_offsets[key] = record.offset
                try:
                    save_checkpoint(instance)
                except BaseException:
                    instance._handled_offsets = offsets
                    raise
        except BaseException:
            if checkpointed:
                instance.restore_state(previous)
            raise


def _held(instance: Producer) -> bool:
    """Whether the runtime holds ``instance``'s live triggers for its first backfill."""
    holds = getattr(instance._runtime, "backfill_holds", None)
    return holds is not None and holds(instance.name)


def _epoch_of(value: Any) -> float:
    from .outputs import _epoch

    return _epoch(value)


def decode_metric(record: Record) -> Metric:
    payload = record.payload if isinstance(record.payload, dict) else {}
    fields_only = {k: v for k, v in payload.items() if k in _METRIC_FIELDS}
    # record.ts is in milliseconds; fallback_timestamp_s converts to seconds.
    fields_only.setdefault("timestamp", record.fallback_timestamp_s)
    return Metric(**fields_only)


def synthetic_record(signal_id: str, ts: float, value: Any, *, actor: str = "replay") -> Record:
    """A ``Record`` built from a buffered point, so replay goes through the same
    handlers as live traffic. Offset and topic mean nothing here;
    ``written_by`` names the replaying ``actor``.
    """
    return Record(
        offset=-1,
        origin_offset=-1,
        topic="",
        payload={"signal_id": signal_id, "timestamp": ts, "value": value},
        ts=ts,
        written_by=f"dataops-{actor}",
        actor_id="",
        actor_label="",
        actor_kind=actor,
    )


# ─── MQTT dispatch ──────────────────────────────────────────────────────────


# ─── the service ────────────────────────────────────────────────────────────


class DataOpsService(Service):
    """A :class:`chaski.Service` that runs :class:`~chaski.dataops.Producer`
    classes. Everything the base class does works unchanged (``node=``,
    registration, logs, ``kv()``, ``stream()``); this adds the producer
    runtime described in the module docstring.

    ::

        import chaski
        from chaski.dataops import Producer, SignalRangeInput, SignalOutput, every

        class Oee(Producer):
            name = "oee"
            system_element_name = "press3"
            speed = SignalRangeInput("speed", window="1h")
            oee = SignalOutput("oee", data_type="float", description="Rolling OEE")

            @every("1m")
            async def tick(self):
                frame = self.speed.fetch(self.watermark, now())
                self.oee.publish(compute_oee(frame))
                self.advance_watermark(now())

        svc = chaski.DataOpsService("analytics", mount="site1/line1")
        svc.add(Oee)
        svc.run()

    ``data_dir`` holds the buffer (default: the service's own state
    directory, ``~/.colca/services/<name>``); ``retention`` is the broker's
    metrics retention in seconds, what a declared window is validated
    against; ``historian`` an optional read-only
    :class:`~chaski.dataops.inputs.Historian` -- without one, a
    :class:`~chaski.dataops.NodeHistorian` over the node's API when
    ``PREKIT_URL``, ``PREKIT_CLIENT_ID`` and ``PREKIT_CLIENT_SECRET`` are set
    (:meth:`NodeHistorian.from_env`); ``retry_min``/
    ``trim_interval`` the failure backoff minimum and buffer-trim cadence;
    ``buffer_floor`` the least history (seconds) the buffer keeps of every
    input, beyond each input's declared window plus a margin
    (:func:`compute_trim_horizons`): what a code-change replay can reach
    back. Without it, ``DATAOPS_BUFFER_FLOOR_S``, else ``retention``;
    ``health_port`` the health door (``0`` for an ephemeral port);
    ``backfill_rate`` (windows per second) and ``backfill_busy`` (share of
    wall time) the most a backfill may take, and ``backfill_stall_after``
    (seconds without a finished window) when the health door reports a running
    backfill as stalled (:mod:`chaski.dataops.backfill`).
    Every other keyword is the base class's.
    """

    def __init__(
        self,
        name: str,
        mount: str = "",
        *,
        node: Any = None,
        data_dir: Path | None = None,
        retention: float | None = None,
        historian: Historian | None = None,
        retry_min: float = 1.0,
        trim_interval: float = 3600.0,
        buffer_floor: float | None = None,
        health_port: int = health.PORT_DEFAULT,
        backfill_rate: float = DEFAULT_RATE,
        backfill_busy: float = DEFAULT_BUSY,
        backfill_stall_after: float = DEFAULT_STALL_AFTER_S,
        **service_kw: Any,
    ) -> None:
        if backfill_rate <= 0:
            raise ValueError("backfill_rate must be positive")
        if not 0 < backfill_busy <= 1:
            raise ValueError("backfill_busy must be in (0, 1]")
        if backfill_stall_after <= 0:
            raise ValueError("backfill_stall_after must be positive")
        service_kw.setdefault("service_type", ServiceType.DATAOPS)
        super().__init__(name, mount, node=node, **service_kw)
        self._data_dir = Path(data_dir) if data_dir is not None else self._state_dir
        self.retention_s = float(retention) if retention is not None else DEFAULT_RETENTION_S
        self._owns_historian = False
        if historian is None:
            from .node_historian import NodeHistorian

            historian = NodeHistorian.from_env()
            if historian is not None:
                self._owns_historian = True
                log.info("Historian: the node API at %s, as service account %r", historian.url, historian.client_id)
        self._historian = historian
        self._retry_min_s = retry_min
        self._trim_interval_s = trim_interval
        if buffer_floor is None:
            from decouple import config

            buffer_floor = config("DATAOPS_BUFFER_FLOOR_S", default=self.retention_s, cast=float)
        #: The least history the buffer keeps of every input (:func:`compute_trim_horizons`).
        self.buffer_floor_s = float(buffer_floor)
        self._health_port = health_port
        self._backfill_rate = backfill_rate
        self._backfill_busy = backfill_busy
        self._backfill_stall_after = backfill_stall_after
        self._backfill: BackfillRunner | None = None
        self._producers: dict[str, type[Producer]] = {}
        self._local_buffer: Buffer | None = None
        self._ingest: Ingest | None = None
        self._wake_topics: set[str] = set()
        self._wake_pending = False
        self._wake_failures = 0
        from ..retry import Backoff

        self._wake_backoff = Backoff(minimum=min(WAKE_RETRY_S, WAKE_RETRY_MAX_S), maximum=WAKE_RETRY_MAX_S)
        self._wake_retry: asyncio.TimerHandle | None = None
        self._wake_outage = Outage(log, "Input topics to wake on")
        self._loop: asyncio.AbstractEventLoop | None = None
        self._commands: commands.CommandExecutor | None = None
        self.instances: list[Producer] = []
        self._definition_cache: resolve.LiveIndex | None = None
        #: The gap the ingest waits at for an operator's acceptance, if any.
        self._pending_gap: Gap | None = None
        self._gap_executor: commands.CommandExecutor | None = None
        self._gap_task: asyncio.Future | None = None
        self._stop: asyncio.Event | None = None
        #: Producer modules that failed to import, and producers that could
        #: not be built: reported as failing on the health door at start.
        self._failed_modules: dict[str, BaseException] = {}
        self._failed_producers: dict[str, BaseException] = {}
        #: Producers whose setup() raised in this run: not wired, reported.
        self._failed_setups: dict[str, BaseException] = {}
        #: Missed tick instants: reported, and caught up where a producer does.
        self.missed_ticks: ticks.MissedTicks | None = None

    def _after_connect(self) -> None:
        super()._after_connect()
        self._definition_cache = resolve.DefinitionCache(
            self.retained_view(
                contracts=("_Signal", "_SystemElement", "_AnnotationType"),
                streams=("entities", "definitions"),
                cursor="dataops-definitions",
                # Resolution reaches any path a producer names.
                scope=ViewScope.whole_node(),
            )
        )
        cast(Any, self.door)._dataops_definitions = self._definition_cache

    def _placement_reannounced(self) -> None:
        super()._placement_reannounced()
        for topic in tuple(self._wake_topics):
            self._started_client.subscribe(topic, qos=1)

    # -- the run list ----------------------------------------------------

    def add(self, producer_cls: type[Producer]) -> DataOpsService:
        """Run ``producer_cls``. Explicit registration — the counterpart of
        :meth:`discover`. A second class with the same ``name`` replaces
        the first (one producer per name, the buffer keys watermarks by it).
        Returns ``self`` for chaining."""
        if not (isinstance(producer_cls, type) and issubclass(producer_cls, Producer)):
            raise TypeError(f"DataOpsService.add() takes a Producer subclass, got {producer_cls!r}")
        name = getattr(producer_cls, "name", None)
        if not name:
            raise ValueError(f"{producer_cls.__name__} has no `name` — every producer needs one")
        if name in self._producers and self._producers[name] is not producer_cls:
            log.warning(
                "Producer name %r added twice — %s replaces %s",
                name,
                producer_cls.__name__,
                self._producers[name].__name__,
            )
        self._producers[name] = producer_cls
        return self

    def discover(self, package: str) -> int:
        """Import ``package`` (and every submodule under it) and run every
        concrete producer it defines. Returns how many were added."""
        modules = set(import_package(package))
        _claim_producers_built_in(modules)
        return self._adopt(lambda cls: cls.__module__ in modules or cls.__module__.startswith(f"{package}."))

    def discover_directory(self, path: Path) -> int:
        """Import every top-level ``*.py`` under ``path`` (see
        :func:`import_directory`) and run every concrete producer those
        files define. Returns how many were added."""
        modules = set(import_directory(path, self._failed_modules))
        _claim_producers_built_in(modules)
        return self._adopt(lambda cls: cls.__module__ in modules)

    def _adopt(self, owned: Callable[[type[Producer]], bool]) -> int:
        added = 0
        for cls in Producer.all():
            if owned(cls) and self._producers.get(cls.name) is not cls:
                self.add(cls)
                added += 1
        return added

    @property
    def producers(self) -> list[type[Producer]]:
        """The producer classes this service runs, sorted by name."""
        return [self._producers[n] for n in sorted(self._producers)]

    # -- Runtime ---------------------------------------------------------

    @property
    def door(self) -> Door:
        """The door every input resolves through — the base class's own,
        open after :meth:`start`. Outputs write with :meth:`send`."""
        return self._require_http("door")

    @property
    def buffer(self) -> Buffer:
        """The one local state, open after :meth:`start`."""
        if self._local_buffer is None:
            raise RuntimeError(
                "chaski.DataOpsService: call start() (or run()/serve()) before buffer — "
                "the buffer is opened alongside the door"
            )
        return self._local_buffer

    @property
    def historian(self) -> Historian | None:
        return self._historian

    @property
    def data_dir(self) -> Path:
        return self._data_dir

    # -- backfill --------------------------------------------------------

    def backfill_holds(self, producer: str) -> bool:
        """Whether ``producer``'s live triggers are held while its first
        backfill runs (:mod:`chaski.dataops.backfill`)."""
        runner = self._backfill
        return runner is not None and runner.holds(producer)

    def _catch_up_ticks(self, producer: str, start: float, end: float, tick: str) -> str:
        """Record the catch-up of ``producer``'s tick ``tick`` over ``[start, end)``."""
        job = f"{ticks.TICKS}{tick}-{int(start)}"
        runner = self._backfill
        if runner is not None:
            return runner.request(producer, start, end, job_id=job)
        return record_backfill_request(self.buffer, self._producers[producer], start, end, job=job)

    def _publish_finding(self, reason: str, payload: dict[str, Any] | None) -> None:
        """Publish the retained ``_Finding`` ``reason`` of this service, or retire it (``None``)."""
        import json

        topic = self._finding_topic(reason)
        if payload is None:
            self.retract(topic)
        else:
            self.send(topic, json.dumps(payload), retain=True)

    def _publish_not_started_finding(self) -> None:
        """Publish the retained ``producers_not_started`` finding naming every
        producer module, producer and ``setup()`` that failed at this start,
        or retire it when everything started."""
        failed = [
            *(
                {"kind": "module", "name": name, "error": _error_text(exc)}
                for name, exc in self._failed_modules.items()
            ),
            *(
                {"kind": "producer", "name": name, "error": _error_text(exc)}
                for name, exc in self._failed_producers.items()
            ),
            *({"kind": "setup", "name": name, "error": _error_text(exc)} for name, exc in self._failed_setups.items()),
        ]
        payload: dict[str, Any] | None = None
        if failed:
            names = ", ".join(f"{f['name']} ({f['kind']})" for f in failed)
            payload = {
                "reason": NOT_STARTED_FINDING,
                "summary": f"{len(failed)} producer(s) did not start and do not run: {names}"[:300],
                "observed_at": time.time(),
                "suggested_severity": "critical",
                "detail": {"failed": failed},
                "remedy": (
                    "Fix the cause named in the error, then deploy the fix or restart the service; "
                    "the other producers keep running meanwhile."
                ),
            }
        try:
            self._publish_finding(NOT_STARTED_FINDING, payload)
        except Exception as exc:
            warn_failure(log, exc, "Could not publish the %s finding", NOT_STARTED_FINDING)

    def _account_missed_ticks(self, instances: list[Producer]) -> None:
        """At start: the tick instants missed while the service was down."""
        missed = self.missed_ticks
        if missed is None:
            return
        now = time.time()
        first_held = {
            job["producer"]
            for job in self.buffer.backfill_jobs(pending_only=True)
            if job["job"] == "initial" and job["end"] is None
        }
        for instance in instances:
            if instance.name in first_held:
                continue  # its first backfill runs its ticks up to the live edge
            for method_name, spec in type(instance)._triggers:
                if not isinstance(spec, CronSpec | IntervalSpec):
                    continue
                last = self.buffer.tick_progress(instance.name, method_name)
                if last is None:
                    continue  # never ran: nothing it could have missed
                at = ticks.due(spec, now)
                if at > last:
                    missed.account(instance, method_name, spec, last, now)
                    self.buffer.set_tick_progress(instance.name, method_name, at)

    def _inputs_resolved_late(self, signal_ids: list[str]) -> None:
        """Inputs resolved after the ingest's cursor passed their records
        (commissioned late, or bound anew): nothing read them. With a
        historian, each producer reading one gets a repair over its widest
        window of them, up to now; without one, the loss is reported."""
        late = set(signal_ids)
        now = time.time()
        reach: dict[str, float] = {}
        for instance in self.instances:
            for _attr, declared in declared_inputs(instance):
                with contextlib.suppress(Exception):  # unresolved: not one of these
                    if declared.signal_id in late:
                        reach[instance.name] = max(reach.get(instance.name, 0.0), declared.window_s)
        if not reach:
            return
        if self._historian is None:
            log.warning(
                "%d input(s) resolved after the ingest passed their records (%s); without a historian the "
                "windows of %s fill from now on",
                len(late),
                ", ".join(sorted(late)),
                ", ".join(sorted(reach)),
            )
            return
        for name, window in sorted(reach.items()):
            job = self.request_backfill(name, now - window, now)
            log.warning(
                "%s: inputs resolved late; repairing the last %.0f s from the historian (%s)", name, window, job
            )

    def _work_behind(self) -> dict[str, float]:
        """Per producer, how far its oldest pending work on buffered input
        lags behind the wall clock: a backfill or replay that holds its live
        triggers, or ticks it still catches up (:func:`trim_buffer` keeps that
        much more of its inputs)."""
        now = time.time()
        behind: dict[str, float] = {}
        for job in self.buffer.backfill_jobs(pending_only=True):
            if job["end"] is None or job["job"].startswith(ticks.TICKS):
                lag = now - job["position"]
                behind[job["producer"]] = max(behind.get(job["producer"], 0.0), lag)
        return behind

    def request_backfill(self, producer: str, start: Any, end: Any, *, window: Any = None) -> str:
        """Run ``producer`` again over ``[start, end)`` (unix seconds or
        datetimes), to repair what it emitted there. The job is recorded in the
        buffer and runs on a separate instance, throttled like every backfill,
        also after a restart. ``window`` (``"6h"`` or seconds) is how much
        history one step processes; without it, the producer's ``backfill``
        window, or one hour. Returns the job id. Requires :meth:`start`; a
        producer exposes it to the node with its own ``@on_command`` handler
        calling ``self.runtime.request_backfill(self.name, start, end)``."""
        producer_cls = self._producers.get(producer)
        if producer_cls is None:
            raise KeyError(f"no producer {producer!r} runs in this service")
        runner = self._backfill
        if runner is not None:
            return runner.request(producer, _epoch_of(start), _epoch_of(end), window=window)
        return record_backfill_request(self.buffer, producer_cls, start, end, window=window)

    def _backfill_finding_topic(self) -> str:
        from .backfill import FINDING

        return self._finding_topic(FINDING)

    # -- input records the stream pruned before they were read -------------

    def _finding_topic(self, reason: str) -> str:
        from colca_data_contracts import topic_prefix

        return f"{topic_prefix()}_Finding/{self._node_id}/{'/'.join(self._hierarchy)}/{reason}"

    @property
    def accept_gap_path(self) -> str:
        """The node-local path of this service's accept-gap command (``_CmdMaintain``)."""
        return "/".join((*self._hierarchy, ACCEPT_GAP))

    def _on_gap(self, gap: Gap, survivors: list[Record]) -> bool:
        """The ingest reached input records the stream pruned before it read
        them; in its worker thread. Whether it may go on past them.

        With a historian every producer reading inputs gets a repair backfill
        over the gap's time range (a job named after the gap, recorded once),
        and the ingest goes on; the ``stream_gap`` finding stands until the
        repairs are done. Without one the loss is the operator's to accept:
        the finding says how (a ``_CmdMaintain`` at :attr:`accept_gap_path`),
        and the ingest waits until the acceptance is recorded."""
        span = self._gap_span(gap, survivors)
        pruned = f"offsets {gap.from_offset}..{gap.to_offset} of the metrics stream ({_iso_span(span)})"
        if self._historian is not None:
            job = f"{GAP_REPAIR}{gap.from_offset}-{gap.to_offset}"
            producers = [i.name for i in self.instances if any(True for _ in declared_inputs(i))]
            runner = self._backfill
            for name in producers:
                if runner is not None:
                    runner.request(name, span[0], span[1], job_id=job)
                else:
                    record_backfill_request(self.buffer, self._producers[name], span[0], span[1], job=job)
            self._publish_gap_finding(
                f"{pruned} were pruned before this service read them; repaired from the historian ({job})",
                "warning",
                "None needed: the finding is retired when the repair backfills are done.",
                {"gap": _gap_detail(gap), "repair": job, "producers": producers},
            )
            log.warning("Input records were pruned before they were read: %s; repair backfill %s recorded", pruned, job)
            self._pending_gap = None
            return True
        if self.buffer.accepted_gap() >= gap.to_offset:
            log.warning("Going on past %s: the loss was accepted", pruned)
            self._pending_gap = None
            self._retract_gap_finding()
            return True
        if self._pending_gap != gap:
            self._pending_gap = gap
            route = (ACCEPT_GAP_CONTRACT, self.accept_gap_path)
            if route not in self._announced_commands:
                try:
                    self.announce_commands([*self._announced_commands, route])
                except Exception as exc:
                    warn_failure(log, exc, "Could not announce the accept-gap command")
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self._accept_gaps)
            self._publish_gap_finding(
                f"{pruned} were pruned before this service read them, and there is no historian to repair them "
                "from; its ingest waits",
                "error",
                f"Accept the loss with a _CmdMaintain command at {self.accept_gap_path}; the ingest then goes on.",
                {"gap": _gap_detail(gap), "accept": {"contract": "_CmdMaintain", "path": self.accept_gap_path}},
            )
        return False

    def _gap_span(self, gap: Gap, survivors: list[Record]) -> tuple[float, float]:
        """The event-time range a gap may have held, generously: the node's
        storage times with :data:`GAP_MARGIN_S` on each side."""
        first = gap.first_ts / 1000.0 if gap.first_ts is not None else None
        last = gap.last_ts / 1000.0 if gap.last_ts is not None else None
        after = min((Ingest._timestamp_of(r) for r in survivors), default=None)
        end = (last if last is not None else after if after is not None else time.time()) + GAP_MARGIN_S
        start = (first if first is not None else end - self.retention_s) - GAP_MARGIN_S
        return start, end

    def _publish_gap_finding(self, summary: str, severity: str, remedy: str, detail: dict[str, Any]) -> None:
        import json

        payload = {
            "reason": GAP_FINDING,
            "summary": summary[:300],
            "observed_at": time.time(),
            "suggested_severity": severity,
            "detail": detail,
            "remedy": remedy,
        }
        try:
            self.send(self._finding_topic(GAP_FINDING), json.dumps(payload), retain=True)
        except Exception as exc:
            warn_failure(log, exc, "Could not publish the stream_gap finding")

    def _retract_gap_finding(self) -> None:
        try:
            self.retract(self._finding_topic(GAP_FINDING))
        except Exception as exc:
            warn_failure(log, exc, "Could not retire the stream_gap finding")

    def _gap_repaired(self) -> None:
        """A gap repair finished; retire the finding once none is pending."""
        if not any(job["job"].startswith(GAP_REPAIR) for job in self.buffer.backfill_jobs(pending_only=True)):
            self._retract_gap_finding()

    async def _accept_gap(self, command: commands.Command) -> str:
        """``_CmdMaintain`` at :attr:`accept_gap_path`: accept the loss of the
        input records the ingest waits at, durably, and let it go on."""
        gap = self._pending_gap
        if gap is None:
            raise commands.CommandRejected(409, "no pruned input records wait for acceptance")
        await asyncio.to_thread(self.buffer.accept_gap, gap.to_offset)
        log.warning(
            "%s accepted the loss of input offsets %d..%d",
            command.actor_label or command.actor_id,
            gap.from_offset,
            gap.to_offset,
        )
        if self._ingest is not None:
            self._ingest.wake()
        return f"accepted: offsets {gap.from_offset}..{gap.to_offset} are not read; the ingest goes on"

    # -- lifecycle -------------------------------------------------------

    def start(self, *, connect_timeout: float = 10.0) -> DataOpsService:
        """The base class's :meth:`~chaski.Service.start`, then open the
        buffer. Idempotent. Every ``@on_command`` of the added producers is
        announced (:meth:`~chaski.Service.announce_commands`) before the
        service connects, so its last will carries them too."""
        declared = commands.declared_routes(self._producers.values())
        if declared:
            self.announce_commands([*self._announced_commands, *declared])
        super().start(connect_timeout=connect_timeout)
        if self._local_buffer is None:
            self._data_dir.mkdir(parents=True, exist_ok=True)
            self._local_buffer = Buffer(self._data_dir / "buffer.sqlite3")
        return self

    def close(self) -> None:
        self._cancel_wake_retry()
        super().close()
        if self._local_buffer is not None:
            self._local_buffer.close()
            self._local_buffer = None
        if self._owns_historian:
            cast(Any, self._historian).close()

    def instantiate(self) -> list[Producer]:
        """Instantiate every added producer and attach it to this runtime —
        without running ``setup()``; :meth:`serve` does that. A producer
        whose constructor raises is skipped with a logged reason."""
        instances: list[Producer] = []
        for cls in self.producers:
            try:
                instance = cls().attach(self)
            except Exception as exc:
                log.exception("Producer %s could not be instantiated — skipping", cls.name)
                self._failed_producers[cls.name] = exc
                continue
            instances.append(instance)
        return instances

    def bind_outputs(self, instances: list[Producer]) -> dict[str, str]:
        """Catalogue every declared ``SignalOutput`` and bind every
        ``AnnotationOutput`` on ``instances``. Returns the catalogue's
        ``{source: tag_id}``. Requires :meth:`start`."""
        node_id = self._node_id
        if node_id is None:
            raise RuntimeError("chaski.DataOpsService: call start() before bind_outputs()")
        with self._lock:
            result = build_catalogue(instances, self._started_catalogue)
            prepared = self._catalogue_to_publish()
        # Outside the lock — see _publish_outside_the_lock.
        if prepared is not None:
            self._publish_catalogue(prepared)
        bind_annotation_outputs(instances, node_id=node_id, mount=self._mount)
        return result

    def _seal_catalogue(self) -> None:
        """The declared outputs decide what is stale (:func:`build_catalogue`);
        a shutdown changes nothing, so the run's catalogue stays the node's."""

    def _retire_abandoned_ingest_cursors(self) -> None:
        """Delete this service's ingest cursors of other buffer generations.

        A new buffer (a fresh state volume, a lost buffer file) starts a new
        generation and with it a new cursor. Nothing reads the old one again:
        it would hold the node's retention, and the node's cursor watchdog
        would report its unread records as this service's ``cursor_lag``. The
        node lists the identity's cursors on its local door (``/backlog``); a
        node that does not (an external service) keeps them, and the health
        door does not count them (:meth:`_live_cursor_lag`).
        """
        prefix = self.cursor_prefix + "ingest-"
        current = self.cursor_prefix + cursor_name(self.buffer.generation)
        door = self._require_http("backlog")
        try:
            rows = door.backlog([prefix])
        except Exception as exc:
            warn_failure(log, exc, "Could not list earlier ingest cursors to retire them")
            return
        for row in rows:
            cursor, stream = row.get("cursor", ""), row.get("stream", "")
            if stream != "metrics" or not cursor.startswith(prefix) or cursor == current:
                continue
            try:
                door.delete_cursor(stream, cursor)
            except Exception as exc:
                warn_failure(log, exc, "Could not retire the earlier ingest cursor %s", cursor)
                continue
            log.info("Retired the ingest cursor %s of an earlier buffer generation (stream=%s)", cursor, stream)

    def _live_cursor_lag(self) -> str:
        """The node's ``cursor_lag`` finding, unless it names only ingest
        cursors of other buffer generations: nothing reads those any more, so
        their unread records are not this service's lag."""
        summary = self.cursor_lag
        cursors = self.cursor_lag_cursors
        if not summary or not cursors or self._local_buffer is None:
            return summary
        prefix = self.cursor_prefix + "ingest-"
        current = self.cursor_prefix + cursor_name(self._local_buffer.generation)
        if all(cursor.startswith(prefix) and cursor != current for cursor in cursors):
            return ""
        return summary

    def _open_ingest_stream(self, cursor: str, signal_ids: list[str] | None) -> Stream:
        self._wake_on_inputs(signal_ids or [])
        return self.stream("metrics", cursor=cursor, signal_ids=signal_ids)

    def _wake_on_inputs(self, signal_ids: list[str]) -> None:
        """Subscribe the ``_Metric`` topic of each input signal, and drop the
        ones no longer read. Called whenever the ingest stream (re)opens, so a
        late-resolved input starts waking the ingest from then on.

        QoS 1 on the service's persistent session, so a wake is not dropped on
        the way. A reconnect wakes the ingest too, a silent filter still drains
        every ``idle_drain_s`` (see :mod:`chaski.dataops.ingest`), and a
        consumer that stops reading anyway is reported by the node's cursor
        watchdog.

        The topics come from ``/kv``, which the node rate-limits. A transport
        error there (429, 5xx, a timeout) keeps the topics already
        subscribed and retries with backoff, or sooner if the inputs rebind.
        The ingest is woken once the retry subscribed, for what arrived before.
        """
        client = self._client
        if client is None:
            return
        self._cancel_wake_retry()
        try:
            topics = set(resolve.resolve_metric_topics(self.door, signal_ids).values())
        except httpx.HTTPError as exc:
            self._wake_failures += 1
            delay = self._wake_backoff.delay(exc)
            if not self._wake_outage.failed(exc, delay=delay):
                log.warning(
                    "Could not read the input topics to wake on (attempt %d): %s — keeping %d topic(s), retrying in %.0fs",
                    self._wake_failures,
                    exc,
                    len(self._wake_topics),
                    delay,
                )
            if self._loop is not None:
                self._wake_retry = self._loop.call_later(delay, self._wake_on_inputs, list(signal_ids))
            return
        self._wake_failures = 0
        self._wake_backoff.reset()
        self._wake_outage.recovered()
        if len(topics) < len(signal_ids):
            log.debug("%d input signal(s) have no known topic yet", len(signal_ids) - len(topics))
        added = sorted(topics - self._wake_topics)
        for topic in added:
            client.message_callback_add(topic, self._on_input_metric)
            client.subscribe(topic, qos=1)
        for topic in sorted(self._wake_topics - topics):
            client.message_callback_remove(topic)
            client.unsubscribe(topic)
        self._wake_topics = topics
        log.info("ingest wakes on %d input topic(s)", len(topics))
        if added and self._ingest is not None:
            # Records may have arrived before the subscription existed.
            self._ingest.wake()

    def _cancel_wake_retry(self) -> None:
        if self._wake_retry is not None:
            self._wake_retry.cancel()
            self._wake_retry = None

    def _on_input_metric(self, _client, _userdata, _message) -> None:
        loop = self._loop
        if loop is not None:
            loop.call_soon_threadsafe(self._wake_soon)

    def _wake_soon(self) -> None:
        if self._wake_pending or self._loop is None:
            return
        self._wake_pending = True
        self._loop.call_later(WAKE_COALESCE_S, self._wake_now)

    def _wake_now(self) -> None:
        self._wake_pending = False
        if self._ingest is not None:
            self._ingest.wake()

    def _watch_constants_and_signals(self, instances: list[Producer]) -> None:
        """Subscribe every ``@on_constant``/``@on_signal`` trigger declared
        across ``instances`` — see :mod:`chaski.dataops.watch`. A no-op when
        nothing declared either."""
        constant_triggers, signal_triggers = watch.gather_triggers(instances)
        watch.start(
            self._started_client,
            cast(str, self._node_id),
            self.door,
            cast(asyncio.AbstractEventLoop, self._loop),
            constant_triggers,
            signal_triggers,
            health=self.handler_health,
            reject=self.reject,
            watches=self._stream_watches,
        )

    def _execute_commands(self, instances: list[Producer]) -> commands.CommandExecutor | None:
        """Build the executor for every ``@on_command`` declared across
        ``instances`` — see :mod:`chaski.dataops.commands`. ``None``, with no
        stream watch and no cursor, when nothing declared one."""
        handlers = commands.gather(instances)
        if not handlers:
            return None
        return self._executor(handlers, commands.CURSOR)

    def _executor(self, handlers: dict[tuple[str, str], Callable], cursor: str) -> commands.CommandExecutor:
        node_id = cast(str, self._node_id)
        executor = commands.CommandExecutor(
            self.door,
            self.send,
            self.stream(
                commands.STREAM,
                cursor=cursor,
                contracts=commands.stream_contracts(handlers),
                topics=commands.stream_topics(handlers, node_id),
            ),
            handlers,
            node_id,
            ledger=self.buffer,
            health=self.handler_health,
        )
        if not self.is_broker_connected():
            executor.link_changed(False)
        return executor

    def _accept_gaps(self) -> None:
        """On the loop, once the ingest first waits at a gap: execute the
        accept-gap command (announced by :meth:`_on_gap`), on a cursor of its
        own. Nothing of it runs while no gap waits."""
        stop = self._stop
        if self._gap_executor is not None or stop is None or stop.is_set():
            return
        route = (ACCEPT_GAP_CONTRACT, self.accept_gap_path)
        executor = self._executor({route: self._accept_gap}, ACCEPT_GAP_CURSOR)
        self._gap_executor = executor
        self._gap_task = asyncio.ensure_future(
            supervise("accept gap", lambda: executor.run_forever(stop), stop, self.handler_health)
        )

    def _broker_state_changed(self, connected: bool) -> None:
        """Back on the broker: commands and input metrics sent while the link
        was down only rang a bell nobody heard, so drain both once."""
        super()._broker_state_changed(connected)
        loop = self._loop
        if connected and loop is not None and self._ingest is not None:
            loop.call_soon_threadsafe(self._ingest.wake)
        for executor in (self._commands, self._gap_executor):
            if loop is not None and executor is not None:
                loop.call_soon_threadsafe(executor.link_changed, connected)

    async def serve(self, stop: asyncio.Event | None = None) -> None:
        """Run the service on the current event loop until ``stop`` is set
        — see the module docstring for the startup order. :meth:`run` is
        the blocking wrapper with signal handling."""
        stop = stop or asyncio.Event()
        self._stop = stop
        loop = asyncio.get_running_loop()
        self._loop = loop

        # The health door answers before anything else, and says what startup
        # waits for: the node (reason from readiness), then the definition
        # index.
        waiting_for = ["Colca"]

        def not_ready() -> str:
            readiness = self.readiness
            if not readiness.ready:
                return readiness.reason
            return f"waiting for {waiting_for[0]}"

        health_state = health.HealthState(
            handlers=self.handler_health,
            ready=False,
            broker_connected=self.is_broker_connected,
            cursor_lag=self._live_cursor_lag,
            identity_conflict=lambda: self.identity_conflict,
            not_ready=not_ready,
        )
        health_server = None
        try:
            health_server = await health.serve(health_state, port=self._health_port)
            # Never gives up on a node that is down or not up yet; raises a
            # configuration error.
            if not await self.start_when_reachable_async(stop):
                return
            health_state.generation = self.buffer.generation
            if self._definition_cache is None:
                raise RuntimeError("DataOps definition subscription was not initialized")
            waiting_for[0] = "the node's signal and element definitions"
            while not stop.is_set():
                version = self._definition_cache.changes.version
                if self._definition_cache.view.available:
                    break
                await self._definition_cache.changes.wait_async(version, stop=stop)
            if stop.is_set():
                return
            health_state.ready = True
            producers = self.producers
            if not producers:
                log.warning("No producers added to %s — add() or discover() some before serve().", self.name)
            else:
                log.info("Running %d producer(s): %s", len(producers), [p.name for p in producers])

            # Every producer initializes before intake can advance. One whose
            # setup() raises is left out of this run: no trigger of it is
            # wired, nothing advances its progress, and the others run.
            instances: list[Producer] = []
            self.instances = instances
            not_set_up: list[Producer] = []
            for instance in self.instantiate():
                # Everything of a producer runs on its own worker from here on.
                instance._worker = ProducerWorker(instance.name)
                instances.append(instance)
                try:
                    await on_worker(instance, instance.setup)
                except Exception as error:
                    log.error("%s.setup failed; its triggers are not wired in this run", instance.name, exc_info=error)
                    self._failed_setups[instance.name] = error
                    not_set_up.append(instance)
            # What could not start stays visible: failing on the health door,
            # in the service's status and as a retained finding, until it is
            # fixed (a code change or a restart runs it again).
            for module, exc in self._failed_modules.items():
                self.handler_health.failed(f"module {module}", exc)
            for producer, exc in self._failed_producers.items():
                self.handler_health.failed(f"producer {producer}", exc)
            for producer, exc in self._failed_setups.items():
                self.handler_health.failed(f"{producer}.setup", exc)
            await asyncio.to_thread(self._publish_not_started_finding)

            # 3) Catalogue the SignalOutputs and bind the AnnotationOutputs,
            #    after opening the live resolution index so the bindings the
            #    node writes for the catalogue arrive on it. A producer whose
            #    setup failed still declares its outputs: they stay in the
            #    catalogue, not stale, for the run that sets it up.
            self.bind_outputs(instances)
            for instance in not_set_up:
                instances.remove(instance)
                if instance._worker is not None:
                    await asyncio.to_thread(instance._worker.stop)
            # Catalogue publication commits new Signal bindings. Synchronize
            # once at this causal boundary, before on_ready or durable ingest;
            # ordinary per-signal lookups thereafter use the pushed cache.
            await asyncio.to_thread(self._definition_cache.view.synchronize)

            # 4) Outputs are bound and no trigger has fired yet: producers do
            #    startup compute here instead of retrying publish() on the
            #    RuntimeError it raises before binding.
            # One that fails is reported and does not stop the service: its
            # triggers are wired like every other producer's.
            for instance in instances:
                try:
                    await on_worker(instance, instance.on_ready)
                except Exception as exc:
                    log.error("%s.on_ready failed; its triggers run anyway", instance.name, exc_info=exc)
                    self.handler_health.failed(f"{instance.name}.on_ready", exc)

            # 5) Refuse windows longer than the broker's retention without a historian.
            validate_windows(
                instances,
                retention_s=self.retention_s,
                historian_configured=self._historian is not None,
            )

            # 6) Record and hold the first backfill of every producer that
            #    declares one, and (7) the replay of every producer whose code
            #    changed; then the on_metric dispatch table and the declared
            #    input signal ids.
            backfill = BackfillRunner(
                self,
                instances,
                rate=self._backfill_rate,
                busy=self._backfill_busy,
                stall_after=self._backfill_stall_after,
            )
            await asyncio.to_thread(backfill.plan)
            self._backfill = backfill
            # Ticks missed while the service was down (chaski.dataops.ticks).
            self.missed_ticks = ticks.MissedTicks(
                self.buffer, request=self._catch_up_ticks, publish=self._publish_finding
            )
            await asyncio.to_thread(self._account_missed_ticks, instances)
            health_state.backfill = backfill.status
            dispatch, signal_ids, unresolved = build_dispatch(self, instances)

            health_state.handlers = self.handler_health

            # 8) Retire the ingest cursors of earlier generations and build
            #    the ingest loop over this service's own consume lane.
            await asyncio.to_thread(self._retire_abandoned_ingest_cursors)
            ingest = Ingest(
                self._open_ingest_stream,
                self.buffer,
                dispatch=dispatch,
                signal_ids=signal_ids or None,
                retry_min_s=self._retry_min_s,
                health=self.handler_health,
                reject=self.reject,
                on_gap=self._on_gap,
            )
            self._ingest = ingest

            # 9) Start ingest in the background and keep retrying unresolved inputs.
            health_state.producers = len(instances)
            health_state.last_drain_at = lambda: ingest.last_drain_at
            health_state.stall_after_s = health.STALL_AFTER_MIN_S
            health_state.waiting = lambda: ingest.waiting
            health_state.gap = lambda: ingest.gap_waiting
            health_state.connected = self.is_broker_connected
            ingest_task: asyncio.Task | None = None
            tasks_health = self.handler_health

            def supervised(name: str, start: Callable[[], Awaitable[Any]]) -> asyncio.Task:
                return asyncio.ensure_future(supervise(name, start, stop, tasks_health))

            if signal_ids:
                ingest_task = supervised("ingest", lambda: ingest.run_forever(stop))
                health_state.ingest_task = ingest_task
                log.info("Ingest loop started: cursor=%s signal_ids=%d", ingest.cursor, len(signal_ids))
            else:
                log.warning("No producer declared a resolved input — ingest loop not started (nothing to fetch yet).")

            def _ensure_ingest_running() -> None:
                """Start the loop if nothing resolved at startup and something has now."""
                nonlocal ingest_task
                if ingest_task is None:
                    ingest_task = supervised("ingest", lambda: ingest.run_forever(stop))
                    health_state.ingest_task = ingest_task
                    log.info("Ingest loop started after a late resolve: cursor=%s", ingest.cursor)

            reresolve_task: asyncio.Task | None = None
            if unresolved or self._definition_cache is not None:
                log.info("%d declared input(s) unresolved — retrying until they are commissioned.", unresolved)
                reresolve_task = supervised(
                    "re-resolve",
                    lambda: reresolve_loop(
                        self,
                        instances,
                        ingest,
                        stop,
                        _ensure_ingest_running,
                        known=signal_ids,
                        resolved_late=self._inputs_resolved_late,
                    ),
                )
                if unresolved:
                    log.info(
                        "%d declared input(s) unresolved — resolving again when they are commissioned.", unresolved
                    )

            # Backfills run beside live intake, throttled; a producer whose first
            # backfill runs has its live triggers held until it hands over.
            backfill_task = supervised("backfill", lambda: backfill.run(stop))

            # 10) Every @on_constant/@on_signal subscription, and the @on_command
            #     executor.
            self._watch_constants_and_signals(instances)
            self._commands = self._execute_commands(instances)
            commands_task: asyncio.Task | None = None
            executor = self._commands
            if executor is not None:
                commands_task = supervised("command executor", lambda: executor.run_forever(stop))

            # 11) Schedule cron/interval triggers (everything except @on_metric),
            #     plus the service's own periodic buffer trim.
            scheduler = AsyncIOScheduler()
            for instance in instances:
                schedule_periodic(scheduler, instance)
            scheduler.add_job(
                trim_buffer,
                args=(self.buffer, instances, self.buffer_floor_s),
                kwargs={"behind": self._work_behind, "caught_up": lambda: ingest.waiting},
                trigger=IntervalTrigger(seconds=self._trim_interval_s),
                id=f"{self.name}.buffer-trim",
                name=f"{self.name}.buffer-trim",
                replace_existing=True,
                coalesce=True,
                max_instances=1,
                misfire_grace_time=60,
            )
            missed_ticks = self.missed_ticks
            scheduler.add_job(
                missed_ticks.refresh,
                trigger=IntervalTrigger(seconds=60.0),
                id=f"{self.name}.missed-ticks",
                name=f"{self.name}.missed-ticks",
                replace_existing=True,
                coalesce=True,
                max_instances=1,
            )
            health_state.missed_ticks = missed_ticks.status
            use_tick_threads(scheduler)
            scheduler.start()
            log.info("Scheduler started (buffer trim every %.0fs).", self._trim_interval_s)

            try:
                await stop.wait()
            finally:
                log.info("Shutting down...")
                scheduler.shutdown(wait=False)
                if reresolve_task is not None:
                    # `stop` is already set, so the loop returns on its next wait;
                    # cancel covers the case where it is mid-KV-read.
                    reresolve_task.cancel()
                backfill_task.cancel()
                await asyncio.gather(backfill_task, return_exceptions=True)
                for name, running in (("Command executor", commands_task), ("Accept-gap executor", self._gap_task)):
                    if running is None:
                        continue
                    try:
                        await asyncio.wait_for(running, timeout=10.0)
                    except Exception:
                        log.exception("%s did not shut down cleanly", name)
                self._commands = self._gap_executor = self._gap_task = None
                if ingest_task is not None:
                    ingest.wake()
                    try:
                        await asyncio.wait_for(ingest_task, timeout=10.0)
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        log.exception("Ingest loop did not shut down cleanly")
                for instance in instances:
                    try:
                        await on_worker(instance, instance.teardown)
                    except Exception as exc:
                        reason = expected_failure(exc)
                        if reason is None:
                            log.exception("Error during teardown of %s", instance.name)
                        else:
                            log.warning("Teardown of %s could not finish: %s", instance.name, reason)
                self._ingest = None
                self._backfill = None

        finally:
            for instance in self.instances:
                worker = instance._worker
                if worker is not None:
                    await asyncio.to_thread(worker.stop)
            if health_server is not None:
                health_server.close()
                await health_server.wait_closed()
            self.close()

    def run(self) -> None:
        """Block: :meth:`serve` on a fresh event loop until SIGINT/SIGTERM."""

        async def _main() -> None:
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, stop.set)
            await self.serve(stop)

        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(_main())
