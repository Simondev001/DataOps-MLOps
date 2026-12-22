from datetime import date, datetime
from unittest.mock import MagicMock, patch

import pytest

from src.batch import daily_air_quality as batch


def test_day_runs_in_one_transaction_and_replaces_only_aggregates():
    connection = MagicMock()
    cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
    cursor.rowcount = 3
    day = date(2026, 1, 2)
    with patch.object(batch, "_connect", return_value=connection):
        assert batch.aggregate_day(day) == 3
    calls = cursor.execute.call_args_list
    assert "pg_advisory_xact_lock" in calls[0].args[0]
    assert calls[1].args == (
        "DELETE FROM daily_air_quality_aggregates WHERE aggregate_date = %s", (day,)
    )
    assert calls[2].args == (batch.AGGREGATE_SQL, (day, day, day))
    connection.__exit__.assert_called_once_with(None, None, None)


def test_empty_day_and_database_failure_propagate():
    connection = MagicMock()
    cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
    cursor.rowcount = 0
    with patch.object(batch, "_connect", return_value=connection):
        assert batch.aggregate_day(date(2026, 1, 1)) == 0
        cursor.execute.side_effect = RuntimeError("database unavailable")
        with pytest.raises(RuntimeError, match="database unavailable"):
            batch.aggregate_day(date(2026, 1, 1))
    assert connection.__exit__.call_args.args[0] is RuntimeError


def test_lookback_and_validation():
    with patch.object(batch, "aggregate_day", return_value=2) as aggregate:
        assert batch.run_batch(date(2026, 1, 2), 3) == 6
        assert [call.args[0] for call in aggregate.call_args_list] == [
            date(2026, 1, 2), date(2026, 1, 1), date(2025, 12, 31)
        ]
    with pytest.raises(ValueError):
        batch.run_batch(date(2026, 1, 1), 0)
    with pytest.raises(TypeError):
        batch.aggregate_day(datetime(2026, 1, 1))
