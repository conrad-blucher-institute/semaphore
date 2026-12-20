# -*- coding: utf-8 -*-
# test_get_model_family_output_stats.py
#----------------------------------
# Unit tests for local_tools/get_model_family_output_stats.py
#
# local_tools/ is not copied to the containers, so these tests live here instead of in tests/UnitTests
# and run on the host only. From the repo root:
#     python -m pytest local_tools/tests
#----------------------------------
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

# local_tools is not a package: make its scripts importable
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import get_model_family_output_stats as script  # noqa: E402

EVENT_ID = 'CRPS_202611200000_202611200300'
MODELS = {'CRPS_3hr': timedelta(hours=3), 'CRPS_6hr': timedelta(hours=6)}
START = datetime(2026, 11, 20, 0)
END = datetime(2026, 11, 20, 3)

FILLED_COLUMNS = ['eventId', 'fromDateTime', 'toDateTime', 'modelName', 'timeGenerated', 'leadTime', 'verifiedTime']


def test_one_row_per_model_and_hour_in_order():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START, END)

    hours = pd.date_range(START, END, freq='h', tz='UTC')
    expected_models = [name for name in MODELS for _ in hours]
    expected_times = list(hours) * len(MODELS)

    assert len(results) == len(MODELS) * 4  # 00:00, 01:00, 02:00 and 03:00, both ends included
    assert list(results['modelName']) == expected_models
    assert list(results['timeGenerated']) == expected_times


def test_filled_columns():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START, END)

    assert (results['eventId'] == EVENT_ID).all()
    assert (results['fromDateTime'] == pd.Timestamp(START, tz='UTC')).all()
    assert (results['toDateTime'] == pd.Timestamp(END, tz='UTC')).all()
    assert str(results['timeGenerated'].dt.tz) == 'UTC'
    for name, lead_time in MODELS.items():
        model_rows = results[results['modelName'] == name]
        assert (model_rows['leadTime'] == lead_time).all()
        assert (model_rows['verifiedTime'] == model_rows['timeGenerated'] + lead_time).all()


def test_other_columns_are_empty():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START, END)

    other_columns = [column for column in results.columns if column not in FILLED_COLUMNS]
    assert set(script.STORED_STATS) <= set(other_columns)
    assert results[other_columns].isna().all(axis=None)


def test_start_equal_to_end_gives_one_row_per_model():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START, START)

    assert list(results['modelName']) == list(MODELS)


@pytest.mark.parametrize('event_id, models, start, end', [
    ('', MODELS, START, END),                                          # empty event id
    (EVENT_ID, {}, START, END),                                        # no models
    (EVENT_ID, MODELS, START.replace(minute=30), END),                 # start not on the hour
    (EVENT_ID, MODELS, START, END.replace(second=1)),                  # end not on the hour
    (EVENT_ID, MODELS, END, START),                                    # start after end
])
def test_invalid_arguments_raise(event_id, models, start, end):
    with pytest.raises(ValueError):
        script.create_results_dataframe(event_id, models, start, end)
