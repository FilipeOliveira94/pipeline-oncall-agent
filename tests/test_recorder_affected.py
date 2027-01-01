"""The five steps to the affected tables, on made-up tables and the cases that the issue names."""

import datetime as dt
from dataclasses import replace

import pytest
from recorder_fixture import an_entry, evidence

from evals.recorder.affected import affected_tables
from pipeline_oncall_agent.evidence import (
    AirflowRun,
    DatasetRun,
    Evidence,
    ExtractCoverage,
    ManifestNode,
    StepRun,
)

OPS, FINANCE = "bioguardia_ops", "bioguardia_finance"
DAY = dt.date(2026, 12, 19)
MIDNIGHT = dt.datetime(2026, 12, 20, tzinfo=dt.UTC)
NAMES = ("patrols", "incidents", "devices", "canopy_surveys")
PATROLS_MART = "bioguardia_operations.mart_patrols"
DEVICES_MART = "bioguardia_operations.mart_devices"
FINES_MART = "bioguardia_operations.mart_fines"
STREAM_MART = "bioguardia_watershed.mart_readings"
HISTORY = f"silver.{OPS}__devices_scd2"
ALL = (f"bronze.{OPS}__*", f"silver.{OPS}__*")


def at(hour: int) -> dt.datetime:
    return MIDNIGHT + dt.timedelta(hours=hour)


def bronze(*names: str) -> set[str]:
    return {f"bronze.{OPS}__{name}" for name in names}


def silver(*names: str) -> set[str]:
    return {f"silver.{OPS}__{name}" for name in names}


def node(schema: str, name: str, *parents: str, kind: str = "model") -> ManifestNode:
    fields = {"unique_id": f"{schema}.{name}", "name": name, "resource_type": kind}
    return ManifestNode(**fields, schema=schema, depends_on=parents, columns=())


def source(table: str) -> ManifestNode:
    return node(*table.split("."), kind="source")


MANIFEST = (
    *(source(f"{layer}.{OPS}__{name}") for layer in ("bronze", "silver") for name in NAMES),
    source(HISTORY),
    source(f"silver.{FINANCE}__fine_payments"),
    source("silver.bioguardia_telemetry__readings"),
    node("gold_staging", "stg_patrols", f"silver.{OPS}__patrols"),
    node("bioguardia_operations", "int_patrols", "gold_staging.stg_patrols"),
    node(*PATROLS_MART.split("."), "bioguardia_operations.int_patrols"),
    node(*DEVICES_MART.split("."), HISTORY, f"silver.{OPS}__devices"),
    node(*FINES_MART.split("."), f"silver.{FINANCE}__fine_payments"),
    node(*STREAM_MART.split("."), "silver.bioguardia_telemetry__readings"),
    node("gold_audit", "test_results", PATROLS_MART),
    node("bioguardia_operations", "a_test", PATROLS_MART, kind="test"),
)


def landed(day: dt.date, when: dt.datetime, of: str = OPS, version: int = 1) -> ExtractCoverage:
    start = dt.datetime.combine(day, dt.time(3), dt.UTC)
    return ExtractCoverage(
        source_id=of, dataset="patrols", execution_id=f"{day}-v{version}", frequency="daily",
        window_start=start, window_end=start + dt.timedelta(days=1), dag_id=None,
        airflow_run_id=None, row_count=1, recorded_at=when,
    )  # fmt: skip


class Platform:
    def __init__(self, *exports: ExtractCoverage) -> None:
        self.exports = exports
        self.runs: list[AirflowRun] = []
        self.rows: list[DatasetRun] = []
        self.steps: list[StepRun] = []

    def run(self, hour: int, *tables: str, history: bool = False, dag: str = "transform_lakehouse"):
        """A run that wrote these tables, and maybe the history of the devices."""
        label = f"run-{hour}"
        none = dict.fromkeys(
            ("logical_date", "data_interval_start", "data_interval_end", "end_date")
        )
        self.runs.append(
            AirflowRun(dag_id=dag, run_id=label, state="failed", start_date=at(hour), **none)
        )
        counts = dict.fromkeys(("objects_read", "rows_read", "rows_written", "table_rows"))
        for table in tables:
            layer, name = table.split(".")
            of, dataset = name.split("__")
            self.rows.append(
                DatasetRun(
                    run_label=label, layer=layer, source_id=of, dataset=dataset, status="ran",
                    mode="full", seconds=1.0, recorded_at=at(hour), **counts,
                )
            )  # fmt: skip
        if history:
            self.steps.append(
                StepRun(
                    run_label=label, step="silver-scd2", started_at=at(hour), status="ran",
                    finished_at=at(hour), seconds=1.0, full_rebuild=False, error_type=None,
                    error_message=None,
                )
            )  # fmt: skip
        return self

    @property
    def evidence(self) -> Evidence:
        return replace(
            evidence(), manifest_nodes=MANIFEST, extract_coverage=self.exports,
            airflow_runs=tuple(self.runs), dataset_runs=tuple(self.rows),
            step_runs=tuple(self.steps),
        )  # fmt: skip


def affected(platform: Platform, *start: str, task: str | None = None, **more) -> set[str]:
    waiting = more.pop("waiting", None)
    changes = {"failing_task": task, "affected_from": list(start), "expected_difficulty": None}
    changes |= {"expected_difficulty": "indirect"} | more
    found = affected_tables(an_entry(**changes), platform.evidence, waiting)
    assert list(found) == sorted(set(found))
    return set(found)


def table(name: str) -> dict:
    return {"cause": "blocked_by_open_check", "object": {"kind": "table", "name": name}}


SILVER_STEP = "transform_lakehouse.silver"
GOLD = {PATROLS_MART, DEVICES_MART}


def test_a_failure_in_the_middle_of_a_layer() -> None:
    """Bronze was written, and one table of Silver."""
    platform = Platform(landed(DAY, at(4)))
    platform.run(5, *bronze(*NAMES), *silver("patrols"))
    assert affected(platform, *ALL, task=SILVER_STEP) == {
        *silver("incidents", "devices", "devices_scd2"),
        *GOLD,
    }


def test_a_refused_login_after_silver() -> None:
    platform = Platform(landed(DAY, at(4)))
    platform.run(5, *bronze(*NAMES), *silver(*NAMES), history=True)
    assert affected(platform, *ALL, task="transform_lakehouse.dbt_build") == GOLD


def test_an_open_bronze_check() -> None:
    """Its run wrote all of Bronze, and the table at fault comes back."""
    platform = Platform(landed(DAY, at(4))).run(5, *bronze(*NAMES))
    at_fault = f"bronze.{OPS}__patrols"
    found = affected(platform, *ALL, task="transform_lakehouse.bronze", **table(at_fault))
    assert found == {
        at_fault,
        *silver("patrols", "incidents", "devices", "devices_scd2"),
        *GOLD,
    }


def test_an_open_silver_check_that_fails_again_in_a_second_run() -> None:
    """The second run wrote what the first one did not."""
    platform = Platform(landed(DAY, at(4)))
    platform.run(5, *bronze(*NAMES), *silver("patrols", "incidents"))
    platform.run(9, *silver("devices"), history=True)
    at_fault = f"silver.{OPS}__patrols"
    found = affected(platform, *ALL, task=SILVER_STEP, **table(at_fault))
    assert found == {at_fault, *GOLD}


def test_a_missing_file_takes_nothing_out() -> None:
    """The drop was refused in the landing, so what later runs wrote is from older days."""
    platform = Platform(landed(DAY - dt.timedelta(days=1), at(-20)))
    platform.run(5, *bronze(*NAMES), *silver(*NAMES), history=True)
    found = affected(platform, *ALL, task="ingest_bioguardia_ops.land_drop")
    kept = ("patrols", "incidents", "devices")
    assert found == {*bronze(*kept), *silver(*kept, "devices_scd2"), *GOLD}


def test_a_refused_correction_leaves_out_the_snapshots_that_silver_has_newer() -> None:
    day = dt.date(2026, 12, 17)
    platform = Platform(landed(day, at(-44)), landed(DAY, at(4)))
    platform.run(5, *bronze(*NAMES), *silver(*NAMES), history=True)
    settings = {"seed": 5, "export_date": str(DAY), "parameters": {"corrected_date": str(day)}}
    task = "ingest_bioguardia_ops.land_drop"
    found = affected(platform, *ALL, task=task, settings=settings)
    # Bronze keeps every export. The mart reads only the devices, which are good.
    assert found == {*bronze("patrols", "incidents", "devices"), *silver("patrols", "incidents"),
                     PATROLS_MART}  # fmt: skip
    # Landed and not loaded: Silver would still take the older snapshot.
    waits = Platform(landed(DAY, at(4))).run(3, *silver(*NAMES), history=True)
    found = affected(waits, *ALL, task=task, settings=settings)
    assert found >= silver("devices", "devices_scd2")


def test_a_monthly_table_counts_on_the_first_only() -> None:
    settings = {"seed": 5, "export_date": "2026-12-01", "parameters": {}}
    nothing = Platform()
    assert affected(nothing, *ALL) & {*bronze("canopy_surveys"), *silver("canopy_surveys")} == set()
    assert affected(nothing, *ALL, settings=settings) > {
        *bronze("canopy_surveys"),
        *silver("canopy_surveys"),
    }


@pytest.mark.parametrize(
    ("runs", "good"),
    [
        ([(5, True, True)], True),
        ([(5, True, False), (9, False, True)], True),
        ([(5, True, False)], False),
        ([(5, False, True)], False),  # The step says "ran" also when it wrote nothing.
        ([(5, False, True), (9, True, False)], False),  # And it was before the devices.
        ([(3, True, True)], False),  # Before the export landed.
    ],
)
def test_the_history_of_the_devices_needs_both(runs: list, good: bool) -> None:
    platform = Platform(landed(DAY, at(4)))
    for hour, devices, history in runs:
        platform.run(hour, *(silver("devices") if devices else ()), history=history)
    found = affected(platform, HISTORY, task=SILVER_STEP)
    assert found == ({DEVICES_MART} if good else {HISTORY, DEVICES_MART})


def test_only_runs_of_the_refresh_after_the_landing_make_a_table_good() -> None:
    start = f"silver.{OPS}__patrols"
    both = {start, PATROLS_MART}
    early = Platform(landed(DAY, at(4))).run(3, start)
    other = Platform(landed(DAY, at(4))).run(5, start, dag="another_dag")
    # A second version of the day landed after the run.
    again = Platform(landed(DAY, at(4)), landed(DAY, at(8), version=2)).run(5, start)
    for platform in (early, other, again):
        assert affected(platform, start, task=SILVER_STEP) == both
    good = Platform(landed(DAY, at(4))).run(5, start)
    assert affected(good, start, task=SILVER_STEP) == {PATROLS_MART}
    assert affected(good, start, task="another_dag.a_task") == both
    assert affected(good, start, task=None) == both


def test_another_source_has_its_own_waiting_export() -> None:
    fines = f"silver.{FINANCE}__fine_payments"
    newest = DAY + dt.timedelta(days=1)
    platform = Platform(landed(DAY, at(4), FINANCE), landed(newest, at(8), FINANCE)).run(5, fines)
    assert affected(platform, fines, task=SILVER_STEP) == {FINES_MART}
    found = affected(platform, fines, task=SILVER_STEP, waiting={FINANCE: newest})
    assert found == {fines, FINES_MART}


def test_the_stream_has_no_exports() -> None:
    readings = "silver.bioguardia_telemetry__readings"
    assert affected(Platform(), readings, "bronze.bioguardia_telemetry__*") == {
        readings,
        STREAM_MART,
    }


def test_only_what_the_manifest_names_counts() -> None:
    gone = "bronze.bioguardia_ops__not_in_the_manifest"
    assert affected(Platform(), PATROLS_MART, **table(gone)) == {PATROLS_MART}
    bookkeeping = ("gold_audit.test_results", "bioguardia_operations.int_patrols")
    assert affected(Platform(), *bookkeeping) == {PATROLS_MART}
