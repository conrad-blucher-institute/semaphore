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
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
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
def mock_statistics(monkeypatch, mock_storage):
    ''' Replaces the script's models lookup with MODELS, Statistics.retrieve_statistics with a mock, and the storage
        with mock_storage. Only retrieve_statistics is replaced: compute_tail_means still uses the real
        Statistics.compute_statistics. Set mock_statistics.return_value to choose the stored stats.
    '''
    monkeypatch.setattr(script, 'find_family_models', lambda family: dict(MODELS))
    retrieve_statistics = MagicMock(return_value=[])
    monkeypatch.setattr(script.Statistics, 'retrieve_statistics', retrieve_statistics)
    return retrieve_statistics


@pytest.fixture
def mock_storage(monkeypatch):
    ''' Replaces the script's series_storage_factory with one that returns a mock storage, whose select_output
        returns None (no outputs) unless set_outputs is called.
    '''
    storage = MagicMock()
    storage.select_output.return_value = None
    monkeypatch.setattr(script, 'series_storage_factory', lambda: storage)
    return storage


def set_outputs(storage: MagicMock, outputs: dict[tuple[str, datetime], np.ndarray | None]) -> None:
    ''' Makes storage.select_output return, for each (model name, time generated) in outputs, a series with that
        single output. It returns None for the other calls.
    '''
    def select_output(model_name, from_time, to_time):
        time_generated = pd.Timestamp(from_time) - MODELS[model_name]
        key = (model_name, time_generated.tz_convert(None).to_pydatetime())
        if key not in outputs:
            return None
        frame = pd.DataFrame([{'dataValue': outputs[key], 'dataUnit': 'celsius',
                               'timeGenerated': time_generated, 'leadTime': MODELS[model_name]}])
        return MagicMock(dataFrame=frame)
    storage.select_output.side_effect = select_output


def test_retrieves_stats_for_the_family_models_and_range(mock_statistics):
    mock_statistics.return_value = []

    script.get_family_output_stats(FAMILY, START, END)

    mock_statistics.assert_called_once_with(
        list(MODELS), fromDateTime='2026112000', toDateTime='2026112003')


def test_stored_stats_fill_their_matching_rows_only(mock_statistics):
    mock_statistics.return_value = [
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
    mock_statistics.return_value = returned

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4
    assert results[script.STORED_STATS].isna().all(axis=None)


def test_unmatched_stored_stat_is_skipped_with_warning(mock_statistics, capsys):
    # generated after END, so there is no row for it
    unmatched_time = datetime(2026, 11, 20, 5)
    mock_statistics.return_value = [make_stored_stat('CRPS_3hr', unmatched_time, 3.0)]

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4
    assert results[script.STORED_STATS].isna().all(axis=None)
    assert 'WARNING' in capsys.readouterr().out


def test_second_stored_stat_for_the_same_row_is_skipped_with_warning(mock_statistics, capsys):
    time_generated = datetime(2026, 11, 20, 2)
    mock_statistics.return_value = [
        make_stored_stat('CRPS_6hr', time_generated, 4.0),
        make_stored_stat('CRPS_6hr', time_generated, 5.0),
    ]

    results = script.get_family_output_stats(FAMILY, START, END)

    assert len(results) == len(MODELS) * 4
    row = results[(results['modelName'] == 'CRPS_6hr') & (results['timeGenerated'] == pd.Timestamp(time_generated, tz='UTC'))]
    # the first stat stays in the row
    assert (row[script.STORED_STATS] == 4.0).all(axis=None)
    assert 'WARNING' in capsys.readouterr().out


def test_statistics_are_rounded_to_2_decimals(mock_statistics):
    mock_statistics.return_value = [make_stored_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.23456)]

    results = script.get_family_output_stats(FAMILY, START, END)

    statistics_columns = script.STORED_PREDICTIONS_STATISTICS_COLUMNS + script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    assert (results[statistics_columns].dtypes == float).all()
    row = results[(results['modelName'] == 'CRPS_3hr') & (results['timeGenerated'] == pd.Timestamp('2026-11-20 01:00', tz='UTC'))]
    assert (row[script.STORED_STATS] == 1.23).all(axis=None)


def test_no_family_models_exits(monkeypatch):
    monkeypatch.setattr(script, 'find_family_models', lambda family: {})
    statistics_class = MagicMock()
    monkeypatch.setattr(script, 'Statistics', statistics_class)
    storage_factory = MagicMock()
    monkeypatch.setattr(script, 'series_storage_factory', storage_factory)

    with pytest.raises(SystemExit):
        script.get_family_output_stats(FAMILY, START, END)
    statistics_class.assert_not_called()
    storage_factory.assert_not_called()


def test_loads_the_output_of_each_model_and_hour(mock_statistics, mock_storage):
    script.get_family_output_stats(FAMILY, START, END)

    # one call per row, each for a single verified time
    calls = mock_storage.select_output.call_args_list
    assert len(calls) == len(MODELS) * 4
    assert all(call.kwargs['from_time'] == call.kwargs['to_time'] for call in calls)
    assert {(call.kwargs['model_name'], call.kwargs['from_time']) for call in calls} == {
        (name, (pd.Timestamp(time_generated) + lead_time).to_pydatetime())
        for name, lead_time in MODELS.items() for time_generated in pd.date_range(START_UTC, END_UTC, freq='h')}


def test_computed_stats_fill_the_rows_that_have_an_output(mock_statistics, mock_storage):
    # 0 ... 100: the lower tail is 0 and 1, the upper tail is 99 and 100
    set_outputs(mock_storage, {('CRPS_6hr', datetime(2026, 11, 20, 2)): np.arange(101.0).reshape(1, 1, 101)})

    results = script.get_family_output_stats(FAMILY, START, END)

    computed = script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    row = get_row(results, 'CRPS_6hr', datetime(2026, 11, 20, 2))
    assert list(row[computed].iloc[0]) == [0.5, 99.5]
    filled = results[computed].notna().all(axis=1)
    assert filled.sum() == 1
    assert results.loc[~filled, computed].isna().all(axis=None)


def test_rows_without_usable_values_keep_empty_computed_stats(mock_statistics, mock_storage, capsys):
    set_outputs(mock_storage, {('CRPS_3hr', datetime(2026, 11, 20, 0)): None,                          # failed run
                               ('CRPS_3hr', datetime(2026, 11, 20, 1)): np.array([1.0, np.nan]),       # values with NaN
                               ('CRPS_3hr', datetime(2026, 11, 20, 2)): np.arange(101.0)})

    results = script.get_family_output_stats(FAMILY, START, END)

    computed = script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    assert results[computed].notna().all(axis=1).sum() == 1
    assert get_row(results, 'CRPS_3hr', datetime(2026, 11, 20, 2))[computed].notna().all(axis=None)
    assert 'WARNING' in capsys.readouterr().out


def test_computed_stats_are_rounded_to_2_decimals(mock_statistics, mock_storage):
    # 0, 1/3, ... 100/3: the tail means are 1/6 and 199/6
    set_outputs(mock_storage, {('CRPS_3hr', datetime(2026, 11, 20, 1)): np.arange(101.0) / 3})

    results = script.get_family_output_stats(FAMILY, START, END)

    row = get_row(results, 'CRPS_3hr', datetime(2026, 11, 20, 1))
    assert list(row[script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS].iloc[0]) == [0.17, 33.17]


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


#----------------------------------
# compute_tail_means
#----------------------------------
def test_tail_means_of_distinct_values():
    # 0 ... 99,999, shaped like a CRPS output (members, inputs, outputs). p1 is 999.99 and p99 is 98,999.01,
    # so each tail holds exactly 1,000 values: 0 ... 999 and 99,000 ... 99,999
    values = np.arange(100_000, dtype=float).reshape(10, 100, 100)

    means = script.compute_tail_means(values)

    assert means == {'lower_1pct_mean': 499.5, 'upper_1pct_mean': 99_499.5}


def test_tail_means_do_not_depend_on_the_shape():
    values = np.random.default_rng(0).normal(20, 5, 100_000)

    assert script.compute_tail_means(values.reshape(10, 100, 100)) == script.compute_tail_means(values)


def test_tail_means_include_every_value_tied_with_the_percentile():
    # 101 values: p1 is at sorted position 1 and p99 at sorted position 99. Without the ties each tail would
    # hold 2 values; the two extra 1s are also <= p1 (which is 1), so the lower tail holds 4 values
    values = np.array([0.0, 1.0, 1.0, 1.0] + list(range(4, 101)), dtype=float)

    means = script.compute_tail_means(values)

    assert means == {'lower_1pct_mean': 0.75, 'upper_1pct_mean': 99.5}


def test_tail_means_of_identical_values_are_that_value():
    means = script.compute_tail_means(np.full((10, 100, 100), 12.5))

    assert means == {'lower_1pct_mean': 12.5, 'upper_1pct_mean': 12.5}


def test_tail_means_accept_a_list():
    assert script.compute_tail_means(list(range(101))) == {'lower_1pct_mean': 0.5, 'upper_1pct_mean': 99.5}


@pytest.mark.parametrize('values', [None, np.array([]), np.array([1.0, np.nan, 3.0])])
def test_tail_means_of_invalid_values_raise(values):
    with pytest.raises(ValueError):
        script.compute_tail_means(values)


#----------------------------------
# get_output_values, with the storage replaced by a mock
#----------------------------------
TIME_GENERATED = pd.Timestamp('2026-11-20 02:00', tz='UTC')
LEAD_TIME = timedelta(hours=6)


def make_storage(outputs: list[tuple] | None) -> MagicMock:
    ''' Builds a mock storage whose select_output returns a series with one row per (timeGenerated, leadTime, dataValue)
        in outputs, shaped as select_output returns them (timeGenerated in UTC with a time zone). None returns None.
    '''
    storage = MagicMock()
    if outputs is None:
        storage.select_output.return_value = None
    else:
        frame = pd.DataFrame([{'dataValue': value, 'dataUnit': 'celsius', 'timeGenerated': time_generated, 'leadTime': lead_time}
                              for time_generated, lead_time, value in outputs],
                             columns=['dataValue', 'dataUnit', 'timeGenerated', 'leadTime'])
        storage.select_output.return_value = MagicMock(dataFrame=frame)
    return storage


def test_get_output_values_selects_the_verified_time():
    storage = make_storage([])

    script.get_output_values(storage, 'CRPS_6hr', LEAD_TIME, TIME_GENERATED)

    verified_time = datetime(2026, 11, 20, 8, tzinfo=timezone.utc)
    storage.select_output.assert_called_once_with(model_name='CRPS_6hr', from_time=verified_time, to_time=verified_time)


def test_get_output_values_keeps_only_the_matching_time_generated_and_lead_time(capsys):
    values = np.arange(6.0).reshape(1, 2, 3)
    storage = make_storage([
        (TIME_GENERATED - timedelta(hours=1), LEAD_TIME, np.zeros(3)),     # another time generated
        (TIME_GENERATED, timedelta(hours=7), np.ones(3)),                  # another lead time
        (TIME_GENERATED, LEAD_TIME, values),
    ])

    found = script.get_output_values(storage, 'CRPS_6hr', LEAD_TIME, TIME_GENERATED)

    np.testing.assert_array_equal(found, values)
    assert 'WARNING' not in capsys.readouterr().out


def test_get_output_values_with_more_than_one_match_uses_the_first_with_warning(capsys):
    storage = make_storage([(TIME_GENERATED, LEAD_TIME, np.zeros(3)), (TIME_GENERATED, LEAD_TIME, np.ones(3))])

    found = script.get_output_values(storage, 'CRPS_6hr', LEAD_TIME, TIME_GENERATED)

    np.testing.assert_array_equal(found, np.zeros(3))
    assert 'WARNING' in capsys.readouterr().out


def test_get_output_values_skips_a_failed_run_for_a_later_output_with_values(capsys):
    storage = make_storage([(TIME_GENERATED, LEAD_TIME, None), (TIME_GENERATED, LEAD_TIME, np.ones(3))])

    found = script.get_output_values(storage, 'CRPS_6hr', LEAD_TIME, TIME_GENERATED)

    np.testing.assert_array_equal(found, np.ones(3))
    assert 'WARNING' in capsys.readouterr().out


@pytest.mark.parametrize('outputs', [
    [(TIME_GENERATED, LEAD_TIME, None)],                                       # one failed run
    [(TIME_GENERATED, LEAD_TIME, None), (TIME_GENERATED, LEAD_TIME, None)],    # two failed runs
])
def test_get_output_values_of_failed_runs_only_is_none_with_warning(outputs, capsys):
    storage = make_storage(outputs)

    assert script.get_output_values(storage, 'CRPS_6hr', LEAD_TIME, TIME_GENERATED) is None
    # None is also returned when there is no output: the warning tells the two apart
    output = capsys.readouterr().out
    assert 'WARNING' in output and 'failed run' in output


# None is returned on several paths: a short fragment of the warning tells them apart
@pytest.mark.parametrize('outputs, warning', [
    (None, 'there is no output'),                                                  # no series at all
    ([], 'no output found'),                                                       # a series without rows
    ([(TIME_GENERATED, timedelta(hours=7), np.ones(3))], 'no output found'),       # no matching row
])
def test_get_output_values_without_a_matching_output_is_none_with_warning(outputs, warning, capsys):
    storage = make_storage(outputs)

    assert script.get_output_values(storage, 'CRPS_6hr', LEAD_TIME, TIME_GENERATED) is None
    output = capsys.readouterr().out
    assert 'WARNING' in output and warning in output


@pytest.mark.parametrize('model_name, lead_time, time_generated', [
    ('', LEAD_TIME, TIME_GENERATED),                                    # empty model name
    ('CRPS_6hr', 6, TIME_GENERATED),                                    # lead time not a timedelta
    ('CRPS_6hr', LEAD_TIME, TIME_GENERATED.tz_localize(None)),          # time generated without a time zone
    ('CRPS_6hr', LEAD_TIME, TIME_GENERATED.tz_convert('US/Central')),   # time generated not in UTC
])
def test_get_output_values_with_invalid_arguments_raises(model_name, lead_time, time_generated):
    storage = make_storage([])

    with pytest.raises(ValueError):
        script.get_output_values(storage, model_name, lead_time, time_generated)
    storage.select_output.assert_not_called()


#----------------------------------
# update_results_with_computed_stats
#----------------------------------
def make_computed_stat(model_name: str, time_generated: datetime, value: float) -> dict:
    ''' Builds one computed statistics entry with every computed statistic set to value. '''
    stat = {'modelName': model_name, 'timeGenerated': time_generated}
    stat.update({name: value for name in script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS})
    return stat


def get_row(results: pd.DataFrame, model_name: str, time_generated: datetime) -> pd.DataFrame:
    return results[(results['modelName'] == model_name) & (results['timeGenerated'] == pd.Timestamp(time_generated, tz='UTC'))]


def test_computed_stats_fill_their_matching_rows_only():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    computed_stats = [make_computed_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0),
                      # time generated with a time zone is accepted too
                      make_computed_stat('CRPS_6hr', pd.Timestamp('2026-11-20 03:00', tz='UTC'), 2.0)]

    updated = script.update_results_with_computed_stats(results, computed_stats)

    computed = script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    assert len(updated) == len(results)
    filled = updated[computed].notna().all(axis=1)
    assert filled.sum() == 2
    assert (get_row(updated, 'CRPS_3hr', datetime(2026, 11, 20, 1))[computed] == 1.0).all(axis=None)
    assert (get_row(updated, 'CRPS_6hr', datetime(2026, 11, 20, 3))[computed] == 2.0).all(axis=None)
    assert updated.loc[~filled, computed].isna().all(axis=None)
    # the other statistics are not touched
    assert updated[script.STORED_STATS].isna().all(axis=None)


def test_computed_stats_update_does_not_change_the_results_it_is_given():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    original = results.copy()

    script.update_results_with_computed_stats(results, [make_computed_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0)])

    pd.testing.assert_frame_equal(results, original)


def test_unmatched_computed_stat_is_skipped_with_warning(capsys):
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)

    updated = script.update_results_with_computed_stats(results, [make_computed_stat('CRPS_3hr', datetime(2026, 11, 20, 5), 1.0)])

    assert len(updated) == len(results)
    assert updated[script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS].isna().all(axis=None)
    assert 'WARNING' in capsys.readouterr().out


def test_second_computed_stat_for_the_same_row_is_skipped_with_warning(capsys):
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    time_generated = datetime(2026, 11, 20, 2)

    updated = script.update_results_with_computed_stats(results, [make_computed_stat('CRPS_6hr', time_generated, 4.0),
                                                                  make_computed_stat('CRPS_6hr', time_generated, 5.0)])

    # the first stat stays in the row
    assert (get_row(updated, 'CRPS_6hr', time_generated)[script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS] == 4.0).all(axis=None)
    assert 'WARNING' in capsys.readouterr().out


def test_computed_stats_update_does_not_need_the_other_results_columns():
    needed = ['modelName', 'timeGenerated'] + script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)[needed]

    updated = script.update_results_with_computed_stats(results, [make_computed_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0)])

    assert list(updated.columns) == needed
    assert updated[script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS].notna().all(axis=1).sum() == 1


def test_computed_stats_update_with_missing_results_columns_raises():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC).drop(columns=script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS[-1:])

    with pytest.raises(ValueError, match='missing the columns'):
        script.update_results_with_computed_stats(results, [])


@pytest.mark.parametrize('time_zone', [None, 'US/Central'])
def test_computed_stats_update_with_time_generated_not_in_utc_raises(time_zone):
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    if time_zone is None:
        results['timeGenerated'] = results['timeGenerated'].dt.tz_localize(None)
    else:
        results['timeGenerated'] = results['timeGenerated'].dt.tz_convert(time_zone)

    with pytest.raises(ValueError, match='timeGenerated'):
        script.update_results_with_computed_stats(results, [])


def test_computed_stats_update_with_missing_entry_keys_raises():
    results = script.create_results_dataframe(EVENT_ID, MODELS, START_UTC, END_UTC)
    stat = make_computed_stat('CRPS_3hr', datetime(2026, 11, 20, 1), 1.0)
    del stat[script.COMPUTED_PREDICTIONS_STATISTICS_COLUMNS[0]]

    with pytest.raises(ValueError, match='missing the keys'):
        script.update_results_with_computed_stats(results, [stat])
