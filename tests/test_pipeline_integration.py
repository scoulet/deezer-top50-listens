from datetime import date, timedelta
from pathlib import Path

from conftest import naive_rankings, parse_ranked_output, write_daily_logs

from deezer_top50.layout import country_output, user_output
from deezer_top50.pipeline import PipelineConfig, run


def test_pipeline_matches_naive_oracle_and_excludes_dates_outside_window(
    tmp_path: Path,
) -> None:
    j = date(2024, 3, 3)
    rows_by_day = {
        j - timedelta(days=7): [(900, 99, "ZZ")],
        j - timedelta(days=6): [(10, 1, "FR"), (20, 1, "FR"), (10, 2, "US")],
        j - timedelta(days=5): [(10, 1, "FR"), (30, 3, "FR")],
        j - timedelta(days=4): [(20, 1, "FR"), (10, 2, "US")],
        j - timedelta(days=3): [(10, 1, "FR"), (30, 4, "FR"), (40, 2, "US")],
        j - timedelta(days=2): [(20, 1, "FR"), (10, 4, "FR")],
        j - timedelta(days=1): [(10, 4, "FR"), (50, 3, "US")],
        j: [(10, 1, "FR"), (20, 1, "FR"), (50, 3, "US")],
        j + timedelta(days=1): [(999, 88, "ZZ")],
    }
    input_dir = tmp_path / "input"
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "output"
    write_daily_logs(input_dir, rows_by_day)

    run(
        j,
        PipelineConfig(
            input_dir=input_dir,
            work_dir=work_dir,
            output_dir=output_dir,
            shards=4,
            top_n=2,
            strict=True,
            keep_all=True,
        ),
    )

    expected_countries, expected_users = naive_rankings(rows_by_day, j, top_n=2)
    actual_countries = parse_ranked_output(country_output(output_dir, j))
    actual_users = parse_ranked_output(user_output(output_dir, j))

    assert actual_countries == expected_countries
    assert {int(key): value for key, value in actual_users.items()} == expected_users
    assert "900" not in country_output(output_dir, j).read_text(encoding="utf-8")
    assert "999" not in country_output(output_dir, j).read_text(encoding="utf-8")


def test_pipeline_supports_a_custom_window_size(tmp_path: Path) -> None:
    j = date(2024, 1, 3)
    rows_by_day = {
        j - timedelta(days=2): [(1, 10, "FR")],
        j - timedelta(days=1): [(2, 10, "FR")],
        j: [(3, 10, "FR")],
        j - timedelta(days=3): [(999, 10, "FR")],
    }
    input_dir = tmp_path / "input"
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "output"
    write_daily_logs(input_dir, rows_by_day)

    run(
        j,
        PipelineConfig(
            input_dir=input_dir,
            work_dir=work_dir,
            output_dir=output_dir,
            shards=2,
            window_days=3,
            strict=True,
        ),
    )

    assert country_output(output_dir, j).read_text(encoding="utf-8") == "FR|1:1,2:1,3:1\n"
    retained = sorted(path.name for path in (work_dir / "daily").iterdir())
    assert retained == ["20240101", "20240102", "20240103"]


def test_pipeline_cleans_old_days_after_success(tmp_path: Path) -> None:
    j = date(2024, 2, 2)
    rows_by_day = {
        j - timedelta(days=offset): [(offset + 1, 1, "FR")] for offset in range(8)
    }
    input_dir = tmp_path / "input"
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "output"
    write_daily_logs(input_dir, rows_by_day)

    run(
        j,
        PipelineConfig(
            input_dir=input_dir,
            work_dir=work_dir,
            output_dir=output_dir,
            shards=1,
            strict=True,
            keep_all=False,
        ),
    )

    retained = sorted(path.name for path in (work_dir / "daily").iterdir())
    expected = sorted((j - timedelta(days=offset)).strftime("%Y%m%d") for offset in range(7))
    assert retained == expected
