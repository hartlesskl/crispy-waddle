"""The trip history keeps every month when landing holds only the latest one.

A pipeline that overwrites the landing table leaves one file there per run. Each step below makes
landing hold exactly one file, as such a pipeline does, then runs dbt and reads the history and
the trips built from it. Everything runs on one DuckDB file under pytest's tmp folder.
"""

from __future__ import annotations

import os
from pathlib import Path
from unittest import mock

import duckdb
import pytest
from nyc_taxi.conftest import TRIP_COLUMNS_2024, TRIPS_2024_01, write_parquet, write_planted_files
from support.dbt_cli import REPO_ROOT, FabricCompile, run_dbt

from starter_cli.landing import load_entity
from starter_cli.nyc_taxi import ENTITIES

LANDING = "landing.nyc_taxi__yellow_trips"
HISTORY = "bronze.nyc_taxi__yellow_trips_history"
BRONZE = "bronze.nyc_taxi__yellow_trips"
HISTORY_MODEL = "bronze__nyc_taxi__yellow_trips_history"
HISTORY_TESTS = (
    "yellow_trips_landing_kept_in_history",
    "unique_yellow_trips_history_row_key",
    "yellow_trips_history_equals_bronze",
)
JAN = "yellow_tripdata_2024-01.parquet"
FEB = "yellow_tripdata_2024-02.parquet"
SEP = "yellow_tripdata_2026-09.parquet"


class OneMonthLanding:
    """A database whose trips landing table holds one file at a time."""

    def __init__(self, work: Path) -> None:
        self.work = work
        self.database = work / "history.duckdb"

    def query(self, sql: str) -> list[tuple]:
        con = duckdb.connect(str(self.database))
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def land_only(self, folder: Path, month: str) -> None:
        """Land one month and drop every other file, as an overwrite of the table does."""
        with mock.patch.dict(os.environ, {"DBT_DUCKDB_PATH": str(self.database)}):
            load_entity(ENTITIES["yellow_trips"], REPO_ROOT, from_dir=folder, months=[month])
        self.query(f"delete from {LANDING} where _source_file not like '%{month}%'")

    def dbt(self, command: str, *args: str) -> None:
        run_dbt(
            [command, *args, "--target-path", str(self.work / "target")],
            env={"DBT_DUCKDB_PATH": str(self.database)},
        )

    def run(self, *extra: str) -> None:
        """Build the trips and the models they read."""
        self.dbt("run", "--select", "+bronze__nyc_taxi__yellow_trips", *extra)

    def check(self) -> None:
        """Run the tests that must hold whatever landing holds."""
        self.dbt("test", "--select", *HISTORY_TESTS)

    def files(self, relation: str) -> dict[str, int]:
        return dict(
            self.query(f"select _source_file, count(*) from {relation} group by 1 order by 1")
        )


@pytest.fixture
def one_month(dbt_packages_ready: None, tmp_path: Path) -> OneMonthLanding:
    return OneMonthLanding(tmp_path)


def test_months_build_up_and_a_month_loaded_again_is_replaced(
    one_month: OneMonthLanding, tmp_path: Path
) -> None:
    files = tmp_path / "files"
    write_planted_files(files)
    # February holds one trip that January already published, so it is a cross-file duplicate.
    write_parquet(files / FEB, TRIP_COLUMNS_2024, TRIPS_2024_01[:1])
    with mock.patch.dict(os.environ, {"DBT_DUCKDB_PATH": str(one_month.database)}):
        load_entity(ENTITIES["taxi_zones"], REPO_ROOT, from_dir=files)

    one_month.dbt("seed")
    one_month.land_only(files, "2024-01")
    one_month.run()
    assert one_month.files(HISTORY) == {JAN: 4}

    # The next months arrive alone, and the earlier ones stay.
    one_month.land_only(files, "2024-02")
    one_month.run()
    one_month.land_only(files, "2026-09")
    one_month.run()
    expected = {JAN: 4, FEB: 1, SEP: 1}
    assert one_month.files(LANDING) == {SEP: 1}
    assert one_month.files(HISTORY) == expected
    assert one_month.files(BRONZE) == expected
    one_month.check()

    # Duplicates are still found across months that were never in landing together.
    ranks = one_month.query(
        f"select _source_file, duplicate_rank from {BRONZE} "
        f"where _source_row_number = 1 and _source_file in ('{JAN}', '{FEB}') order by 1"
    )
    assert ranks == [(JAN, 1), (FEB, 2)]

    # The same month again changes nothing.
    one_month.run()
    assert one_month.files(HISTORY) == expected

    # A month delivered again with fewer rows replaces all its old rows.
    shorter = tmp_path / "shorter"
    shorter.mkdir()
    write_parquet(shorter / JAN, TRIP_COLUMNS_2024, TRIPS_2024_01[:2])
    one_month.land_only(shorter, "2024-01")
    one_month.run()
    assert one_month.files(HISTORY) == {**expected, JAN: 2}
    assert one_month.query(
        f"select count(distinct _batch_id) from {HISTORY} where _source_file = '{JAN}'"
    ) == [(1,)]
    one_month.check()

    # A full refresh, and an empty landing table, both leave the earlier months in place.
    one_month.run("--full-refresh")
    assert one_month.files(HISTORY) == {**expected, JAN: 2}
    one_month.query(f"delete from {LANDING}")
    one_month.run()
    assert one_month.files(HISTORY) == {**expected, JAN: 2}


def _config(manifest: dict) -> dict:
    return manifest["nodes"][f"model.dbt_starter.{HISTORY_MODEL}"]["config"]


def test_the_history_replaces_by_file_on_duckdb(duckdb_manifest: dict) -> None:
    config = _config(duckdb_manifest)
    assert config["materialized"] == "incremental"
    assert config["full_refresh"] is False
    assert config["incremental_strategy"] == "delete+insert"
    assert config["unique_key"] == "_source_file"


def test_the_history_replaces_by_file_on_fabric(fabric_compiled: FabricCompile) -> None:
    """`insert_overwrite` without `partition_by` would replace the whole table on every run."""
    config = _config(fabric_compiled.manifest)
    assert config["materialized"] == "incremental"
    assert config["full_refresh"] is False
    assert config["incremental_strategy"] == "insert_overwrite"
    assert config["partition_by"] == "_source_file"
