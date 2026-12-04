"""The dbt project, as Dagster assets.

Until now dbt ran by hand. That was a real gap rather than a stylistic one: the raw
partitions landed on a schedule and the marts did not, so anything reading the
warehouse was reading whatever the last manual `dbt build` produced. A serving layer
over stale marts is worse than no serving layer, because it looks fine.

It is wired in as `@dbt_assets` rather than one asset that shells out to `dbt build`,
and the difference is the whole argument for using Dagster at all. One opaque asset
would give a single green or red dot for twenty models -- which is what cron already
does. Per-model assets mean the lineage runs unbroken from a Parquet partition
through staging and intermediate to a mart, a failing model names itself, and
rebuilding one mart does not rebuild the other nineteen.

Each `source('raw', 'x')` in the dbt project becomes the asset key `["raw", "x"]`,
which is exactly the key the warehouse multi-asset emits. That is what makes the two
graphs one graph: no translator, no mapping table, just the same name on both sides.

The manifest is compiled at image build time (`dbt parse` in the Dockerfile), not on
startup. Parsing on load would make the code location's boot time depend on dbt, and
a parse error would present as a code location that will not load rather than as the
dbt error it is.
"""

from graphlib import TopologicalSorter
from pathlib import Path

from dagster import AssetCheckResult, AssetExecutionContext, Output
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from homelab_datalake import build_report, rebuild_state

DBT_PROJECT_DIR = Path(__file__).resolve().parents[3] / "dbt"

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR)
# Only in local development: in the image the manifest is already there, built by
# `dbt parse`, and regenerating it at runtime would be both slower and less
# reproducible than the artefact that was tested.
dbt_project.prepare_if_dev()


class _NonBlockingTests(DagsterDbtTranslator):
    """dbt tests as asset checks that report but do not block.

    dagster-dbt makes every severity=error test a *blocking* check, and a failed
    blocking check fails the whole step: one bad source took the publish, and so every
    dataset, down with it. Blocking is not what protects readers here. `dbt build`
    already skips everything downstream of a failed test, and the publish serves a
    mart whose own test failed from the previous copy (see build_report).
    """

    def get_asset_check_spec(self, asset_spec, manifest, unique_id, project):
        spec = super().get_asset_check_spec(asset_spec, manifest, unique_id, project)
        if spec is None or not spec.blocking:
            return spec
        from dagster._record import replace

        return replace(spec, blocking=False)


_FAILED = {"error", "fail", "runtime error"}
# A node that could not run, as opposed to a test that ran and found bad rows. Out of
# memory, a lock, a read that hit a half-written object: what changes on a second try.
_ERRORED = {"error", "runtime error"}


def _results(invocation) -> list[dict] | None:
    try:
        return invocation.get_artifact("run_results.json").get("results", [])
    except Exception:  # noqa: BLE001 - no artifact at all: dbt never got going
        return None


def _failures(*invocations) -> tuple[list[dict[str, str]], list[str]]:
    """What these dbt invocations failed, and which models must not be published as built.

    Later invocations are retries of what the earlier ones left, so a node's last result
    is the one that counts: a model that errored and then built on its retry did not fail.

    A model whose own test failed has already been rebuilt with the rows that failed
    it, so that table is held back. A model that errored kept its previous table,
    and one skipped because something upstream failed was never touched: both are
    safe to serve as they are.
    """
    latest: dict[str, dict] = {}
    for invocation in invocations:
        results = _results(invocation)
        if results is None:
            return [{"stage": "dbt", "name": "dbt build", "detail": "no run_results.json"}], []
        for result in results:
            latest[result.get("unique_id", "")] = result
    manifest = invocations[-1].manifest
    nodes = manifest.get("nodes", {})
    failures: list[dict[str, str]] = []
    held: set[str] = set()
    for unique_id, result in latest.items():
        status = str(result.get("status", "")).lower()
        if status not in _FAILED:
            continue
        node = nodes.get(unique_id, {})
        failures.append({
            "stage": "dbt",
            "name": node.get("name") or unique_id,
            "detail": f"{status}: {str(result.get('message') or '')[:300]}",
        })
        holds_back = node.get("config", {}).get("meta", {}).get("holds_back_data", True)
        if unique_id.startswith("test.") and holds_back:
            for parent in manifest.get("parent_map", {}).get(unique_id, []):
                if parent.startswith("model."):
                    model = nodes.get(parent, {})
                    held.add(model.get("alias") or model.get("name") or parent.split(".")[-1])
    if not failures and not invocations[-1].is_successful():
        failures.append({"stage": "dbt", "name": "dbt build", "detail": "dbt exited non-zero with no failed node"})
    return failures, sorted(held)


def _errored(invocation) -> tuple[str, ...]:
    """Nodes that could not run at all, which a second attempt on its own can fix."""
    return tuple(sorted(
        result.get("unique_id", "")
        for result in _results(invocation) or []
        if str(result.get("status", "")).lower() in _ERRORED
    ))


def _build(context, dbt: DbtCliResource, args: list[str], seen: set | None = None):
    """Run dbt without letting a failure end the step. Returns (outputs produced, invocation).

    `seen` holds every output and check a previous invocation in this step already
    reported. A retry reports only what is new, since Dagster takes each one once.
    """
    seen = set() if seen is None else seen
    invocation = dbt.cli(args, context=context, raise_on_error=False)
    produced: set[str] = set()
    for event in invocation.stream():
        if isinstance(event, Output):
            key = ("output", event.output_name)
            produced.add(event.output_name)
        elif isinstance(event, AssetCheckResult):
            key = ("check", event.asset_key, event.check_name)
        else:
            key = None
        if key is not None:
            if key in seen:
                continue
            seen.add(key)
        yield event
    return produced, invocation


def _full_refresh(args: list[str]) -> list[str]:
    """A full build rebuilds incremental models from scratch, and so does its retry."""
    return ["--full-refresh"] if "--full-refresh" in args else []


def _retry_errored(context, dbt: DbtCliResource, invocation, seen: set, retrying: list[str]):
    """Build once more, alone and one model at a time, whatever could not run.

    A model that runs out of memory usually did so beside three others sharing the same
    DuckDB budget. From 1 to 4 Dec 2026 one model's spike failed whichever neighbours
    were running at that moment -- dim_title_scd2, fct_library_item, fct_llm_call --
    each of which builds in seconds on its own. Alone, a model has the whole budget.
    What still fails then is a real failure, and is reported as one. A test that *failed*
    (bad rows) is not retried: running it again finds the same rows.
    """
    errored = _errored(invocation)
    if not errored:
        return set(), None
    plan = rebuild_state.plan_retry(dbt_project.manifest_path, errored)
    context.log.warning(
        "dbt: %d node(s) could not run; retrying them and what depends on them alone, "
        "one thread: %s", len(errored), ", ".join(e.split(".")[-1] for e in errored[:20]),
    )
    args = ["build", "--threads", "1", "--indirect-selection", "empty", *_full_refresh(retrying)]
    if plan.exclude:
        args += ["--exclude", " ".join(plan.exclude)]
    return (yield from _build(context, dbt, args, seen))


def _build_and_retry(context, dbt: DbtCliResource, args: list[str], seen: set):
    """A build, then one retry of whatever could not run. Returns (produced, invocations)."""
    produced, first = yield from _build(context, dbt, args, seen)
    retried, second = yield from _retry_errored(context, dbt, first, seen, args)
    return produced | retried, (first,) if second is None else (first, second)


def _settle(context, definition, already: set[str], invocations):
    """Placeholders for every model dbt did not build, then record what failed.

    Without an output, a model that failed or was skipped reads to Dagster as a
    skipped step and takes the publish down with it. Its table is still the last
    good one, so it gets an output saying it was not rebuilt.
    """
    failures, held = _failures(*invocations)
    outputs = {key: name for name, key in definition.keys_by_output_name.items()}
    graph = {key: definition.asset_deps[key] & outputs.keys() for key in outputs}
    for key in TopologicalSorter(graph).static_order():
        name = outputs[key]
        if name not in already:
            yield Output(None, output_name=name, metadata={"rebuilt": False})
    if failures:
        build_report.record(context.run_id, failures, held)
        context.log.error(
            "dbt: %d failure(s); everything else was built. Held back: %s. %s",
            len(failures), held or "none", "; ".join(f["name"] for f in failures[:20]),
        )
    return failures


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=_NonBlockingTests())
def dbt_marts(context: AssetExecutionContext, dbt: DbtCliResource):
    """Build and test the models downstream of what changed. See rebuild_state.

    `build`, not `run`: it interleaves each model with its own tests, so a model that
    fails its test does not become a dependency of everything downstream. The privacy
    tests are in that set, which is the point -- a build that would put a raw address
    in a mart fails instead of publishing it.
    """
    definition = context.assets_def
    if definition.keys_by_output_name != definition.node_keys_by_output_name:
        # Someone materialised a few models by hand. They asked for those, and building
        # a few says nothing about the state of the rest.
        seen: set = set()
        produced, invocations = yield from _build_and_retry(context, dbt, ["build"], seen)
        yield from _settle(context, definition, produced, invocations)
        return

    plan = rebuild_state.pending()
    if plan.full:
        # --full-refresh: the incremental models (fct_http_request, int_npm_requests)
        # rebuild only their last days on an hourly run. The daily full build, and any
        # code or inventory change, rebuilds them whole.
        context.log.info("full build")
        produced, invocations = yield from _build_and_retry(context, dbt, ["build", "--full-refresh"], set())
        failures = yield from _settle(context, definition, produced, invocations)
        # Left pending on a failure, so the next run tries the same build again. What
        # did build is still published (record_partial_build).
        if not failures:
            rebuild_state.record_built(marts_changed=True)
        elif produced:
            rebuild_state.record_partial_build()
        return

    build = rebuild_state.plan_build(dbt_project.manifest_path, plan.sources)

    # The steps after this one wait on these outputs. A model left alone still holds
    # correct rows, so it must not read as a skipped step and take the publish with it.
    # They go first and in dependency order because Dagster refuses a model yielded before
    # its upstream, and nothing left alone is downstream of anything being rebuilt.
    outputs = {key: name for name, key in definition.keys_by_output_name.items()}
    graph = {key: definition.asset_deps[key] & outputs.keys() for key in outputs}
    produced: set[str] = set()
    seen: set = set()
    for key in TopologicalSorter(graph).static_order():
        if key.path[-1] in build.untouched_models:
            yield Output(None, output_name=outputs[key], metadata={"rebuilt": False})
            produced.add(outputs[key])
            seen.add(("output", outputs[key]))

    if build.rebuilds_anything:
        context.log.info(
            "partial build, sources changed: %s; leaving alone %d models",
            list(plan.sources), len(build.untouched_models),
        )
        # An exclude list rather than `--select source:raw.x+`, because dagster-dbt adds
        # its own `--select fqn:*`, and dbt builds the union of the two: everything.
        # Indirect selection off because by default excluding a model also drops any test
        # touching it, including a test joining it to a model being rebuilt, which is
        # exactly the test that must run. The list names every test to leave out instead.
        args = ["build", "--indirect-selection", "empty"]
        if build.exclude:
            args += ["--exclude", " ".join(build.exclude)]
        built, invocations = yield from _build_and_retry(context, dbt, args, seen)
        failures = yield from _settle(context, definition, produced | built, invocations)
        if failures:
            if built and build.marts_changed:
                rebuild_state.record_partial_build()
            return
    else:
        context.log.info("no source dbt reads has changed; nothing to build")

    rebuild_state.record_built(marts_changed=build.marts_changed)
