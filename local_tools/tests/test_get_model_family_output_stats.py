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
from unittest.mock import MagicMock

import pandas as pd
import pytest

# local_tools is not a package: make its scripts importable
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import get_model_family_output_stats as script  # noqa: E402

EVENT_ID = 'CRPS_202611200000_202611200300'
MODELS = {'CRPS_3hr': timedelta(hours=3), 'CRPS_6hr': timedelta(hours=6)}
START = datetime(2026, 11, 20, 0)
END = datetime(2026, 11, 20, 3)
# create_results_dataframe and update_results_with_stored_stats take the range in UTC with a time zone
START_UTC = pd.Timestamp(START, tz='UTC')
END_UTC = pd.Timestamp(END, tz='UTC')

FILLED_COLUMNS = script.EVENT_METADATA_COLUMNS + script.STATS_METADATA_COLUMNS


#----------------------------------
# find_family_models, with DSPEC_FOLDER pointing to a temporary folder
#----------------------------------
@pytest.fixture
def dspec_folder(tmp_path, monkeypatch):
    ''' Points the script's DSPEC_FOLDER to an empty temporary folder. '''
    monkeypatch.setattr(script, 'DSPEC_FOLDER', tmp_path)
    return tmp_path


def test_find_family_models_reads_names_and_lead_times_from_file_names(dspec_folder):
    (dspec_folder / 'CRPS').mkdir()
    (dspec_folder / 'CRPS' / 'nested').mkdir()
    # the content is not valid JSON: the files must not be opened
    for path in ['CRPS/CRPS_12hr.json', 'CRPS/CRPS_6hr.json', 'CRPS/nested/CRPS_120hr.json']:
        (dspec_folder / path).write_text('not json')

    models = script.find_family_models('CRPS')

    # sorted by lead time, not alphabetically
    assert models == {'CRPS_6hr': timedelta(hours=6), 'CRPS_12hr': timedelta(hours=12), 'CRPS_120hr': timedelta(hours=120)}
    assert list(models) == ['CRPS_6hr', 'CRPS_12hr', 'CRPS_120hr']


def test_find_family_models_ignores_other_file_names(dspec_folder):
    for name in ['CRPS_6hr_old.json', 'CRPSX_6hr.json', 'OTHER_6hr.json', 'CRPS_6hr.txt', 'CRPS_hr.json', 'CRPS_6.json']:
        (dspec_folder / name).write_text('{}')

    assert script.find_family_models('CRPS') == {}


def test_find_family_models_with_empty_family_raises(dspec_folder):
    with pytest.raises(ValueError):
        script.find_family_models('')


#----------------------------------
# create_results_dataframe
#----------------------------------
def test_columns_are_results_columns_in_order():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)

    assert list(results.columns) == script.RESULTS_COLUMNS


def test_one_row_per_model_and_hour_in_order():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)

    hours = pd.date_range(START_UTC, END_UTC, freq='h')
    expected_models = [name for name in MODELS for _ in hours]
    expected_times = list(hours) * len(MODELS)

    assert len(results) == len(MODELS) * 4  # 00:00, 01:00, 02:00 and 03:00, both ends included
    assert list(results['modelName']) == expected_models
    assert list(results['timeGenerated']) == expected_times


def test_filled_columns():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)

    assert (results['eventId'] == EVENT_ID).all()
    assert (results['fromDateTime'] == START_UTC).all()
    assert (results['toDateTime'] == END_UTC).all()
    assert str(results['timeGenerated'].dt.tz) == 'UTC'
    for name, lead_time in MODELS.items():
        model_rows = results[results['modelName'] == name]
        assert (model_rows['leadTime'] == lead_time.total_seconds() / 3600).all()
        assert (model_rows['verifiedTime'] == model_rows['timeGenerated'] + lead_time).all()


def test_other_columns_are_empty():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)

    other_columns = [column for column in results.columns if column not in FILLED_COLUMNS]
    assert set(script.STORED_STATS) <= set(other_columns)
    assert results[other_columns].isna().all(axis=None)


def test_start_equal_to_end_gives_one_row_per_model():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, START_UTC)

    assert list(results['modelName']) == list(MODELS)


@pytest.mark.parametrize('event_id, models, start, end', [
    ('', MODELS, START_UTC, END_UTC),                                  # empty event id
    (EVENT_ID, {}, START_UTC, END_UTC),                                # no models
    (EVENT_ID, MODELS, pd.Timestamp(START), END_UTC),                  # start without a time zone
    (EVENT_ID, MODELS, START_UTC, END_UTC.tz_convert('US/Central')),   # end not in UTC
    (EVENT_ID, MODELS, START_UTC.replace(minute=30), END_UTC),         # start not on the hour
    (EVENT_ID, MODELS, START_UTC, END_UTC.replace(second=1)),          # end not on the hour
    (EVENT_ID, MODELS, END_UTC, START_UTC),                            # start after end
])
def test_invalid_arguments_raise(event_id, models, start, end):
    with pytest.raises(ValueError):
        script.create_results_dataframe(event_id, models, start, end)


#----------------------------------
# get_family_output_stats, with find_family_models and Statistics replaced by mocks
#----------------------------------
FAMILY = 'CRPS'


def make_stored_stat(model_name: str, time_generated: datetime, value: float) -> dict:
    ''' Builds one entry as Statistics.retrieve_statistics returns it: time generated in UTC without
        a time zone, and every stored statistic set to value.
    '''
    stat = {'modelName': model_name, 'timeGenerated': time_generated, 'leadTime': MODELS[model_name]}
    stat.update({name: value for name in script.STORED_STATS})
    return stat


@pytest.fixture
def mock_statistics(monkeypatch):
    ''' Replaces the script's models lookup with MODELS and its Statistics class with a mock.
        Set mock_statistics.return_value.retrieve_statistics.return_value to choose the stored stats.
    '''
    monkeypatch.setattr(script, 'find_family_models', lambda family: dict(MODELS))
    statistics_class = MagicMock()
    monkeypatch.setattr(script, 'Statistics', statistics_class)
    return statistics_class


def test_retrieves_stats_for_the_family_models_and_range(mock_statistics):
    mock_statistics.return_value.retrieve_statistics.return_value = []

    script.get_family_output_stats(FAMILY, START, END)

    mock_statistics.return_value.retrieve_statistics.assert_called_once_with(
        list(MODELS), fromDateTime='2026112000', toDateTime='2026112003')


def test_stored_stats_fill_their_matching_rows_only(mock_statistics):
    mock_statistics.return_value.retrieve_statistics.return_value = [
        make_stored_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0),
        make_stored_stat('CRPS_6hr', datetime(2026, 11, 20, 3), 2.0),
    ]

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4  # no extra rows
    filled = results[script.STORED_STATS].notna().all(axis=1)
    assert filled.sum() == 2
    row_3hr = results[(results['modelName'] == 'CRPS_3hr') & (results['timeGenerated'] == pd.Timestamp('2026-11-20 01:00', tz='UTC'))]
    row_6hr = results[(results['modelName'] == 'CRPS_6hr') & (results['timeGenerated'] == pd.Timestamp('2026-11-20 03:00', tz='UTC'))]
    assert (row_3hr[script.STORED_STATS] == 1.0).all(axis=None)
    assert (row_6hr[script.STORED_STATS] == 2.0).all(axis=None)
    assert results.loc[~filled, script.STORED_STATS].isna().all(axis=None)


@pytest.mark.parametrize('returned', [None, []])
def test_no_stored_stats_leaves_every_row_empty(mock_statistics, returned):
    mock_statistics.return_value.retrieve_statistics.return_value = returned

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4
    assert results[script.STORED_STATS].isna().all(axis=None)


def test_unmatched_stored_stat_is_skipped_with_warning(mock_statistics, capsys):
    # generated after END, so there is no row for it
    unmatched_time = datetime(2026, 11, 20, 5)
    mock_statistics.return_value.retrieve_statistics.return_value = [make_stored_stat('CRPS_3hr', unmatched_time, 3.0)]

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4
    assert results[script.STORED_STATS].isna().all(axis=None)
    assert 'there is no row for it' in capsys.readouterr().out


def test_second_stored_stat_for_the_same_row_is_skipped_with_warning(mock_statistics, capsys):
    time_generated = datetime(2026, 11, 20, 2)
    mock_statistics.return_value.retrieve_statistics.return_value = [
        make_stored_stat('CRPS_6hr', time_generated, 4.0),
        make_stored_stat('CRPS_6hr', time_generated, 5.0),
    ]

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4
    row = results[(results['modelName'] == 'CRPS_6hr') & (results['timeGenerated'] == pd.Timestamp(time_generated, tz='UTC'))]
    # the first stat stays in the row
    assert (row[script.STORED_STATS] == 4.0).all(axis=None)
    assert 'its row already has stored statistics' in capsys.readouterr().out


def test_statistics_are_rounded_to_2_decimals(mock_statistics):
    mock_statistics.return_value.retrieve_statistics.return_value = [make_stored_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.23456)]

    results = script.get_family_output_stats(FAMILY, START, END)

    statistics_columns = script.STORED_PREDICTIONS_STATISTICS_COLUMNS + script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    assert (results[statistics_columns].dtypes == float).all()
    row = results[(results['modelName'] == 'CRPS_3hr') & (results['timeGenerated'] == pd.Timestamp('2026-11-20 01:00', tz='UTC'))]
    assert (row[script.STORED_STATS] == 1.23).all(axis=None)


def test_no_family_models_exits(monkeypatch):
    monkeypatch.setattr(script, 'find_family_models', lambda family: {})
    statistics_class = MagicMock()
    monkeypatch.setattr(script, 'Statistics', statistics_class)

    with pytest.raises(SystemExit):
        script.get_family_output_stats(FAMILY, START, END)
    statistics_class.assert_not_called()


#----------------------------------
# update_results_with_stored_stats, called directly
#----------------------------------
def test_update_does_not_change_the_results_it_is_given():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    original = results.copy()
    stored_stats = [make_stored_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0)]

    updated = script.update_results_with_stored_stats(results, stored_stats)

    pd.testing.assert_frame_equal(results, original)
    assert updated[script.STORED_STATS].notna().any(axis=None)


def test_update_with_missing_results_columns_raises():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC).drop(columns=['p50', 'modelName'])

    with pytest.raises(ValueError, match='missing the columns'):
        script.update_results_with_stored_stats(results, [])


def test_update_does_not_need_the_other_results_columns():
    needed = ['modelName', 'timeGenerated'] + script.STORED_PREDICTIONS_STATISTICS_COLUMNS
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)[needed]
    stored_stats = [make_stored_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0)]

    updated = script.update_results_with_stored_stats(results, stored_stats)

    assert list(updated.columns) == needed
    assert updated[script.STORED_STATS].notna().all(axis=1).sum() == 1


@pytest.mark.parametrize('time_zone', [None, 'US/Central'])
def test_update_with_time_generated_not_in_utc_raises(time_zone):
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    if time_zone is None:
        results['timeGenerated'] = results['timeGenerated'].dt.tz_localize(None)
    else:
        results['timeGenerated'] = results['timeGenerated'].dt.tz_convert(time_zone)

    with pytest.raises(ValueError, match='timeGenerated'):
        script.update_results_with_stored_stats(results, [])


def test_update_with_missing_stored_stat_keys_raises():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    stat = make_stored_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0)
    del stat['std_dev']

    with pytest.raises(ValueError, match='missing the keys'):
        script.update_results_with_stored_stats(results, [stat])
