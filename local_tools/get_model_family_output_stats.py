#!/usr/bin/env python
#get_model_family_stats.py
#-------------------------------
# Created By : Florence Tissot
# Created Date: 12/09/2026
#-------------------------------

''' This script provides functionality for retrieving output statistics for families of models.

    A model family is every model named <family>_<lead time>hr (e.g. CRPS_6hr, CRPS_12hr, ... for
    the CRPS family). The family's models are found from the names of the dspec files in data/dspec/ and its subfolders.

    The date range is inclusive and applies to the time generated of the outputs (UTC). A date without
    an hour (YYYYMMDD) means midnight for --start-date and 23:00 for --end-date, so a single day
    covers every hourly run of that day.

    The stored statistics (p1 ... p99, min, max, mean, std_dev) are read from the output_statistics
    table, the same way the API's /select_output_statistics_range/ endpoint does.

    Results are written to a CSV file with one row per model and time generated.

    Run from the repo root (needs DB_LOCATION_STRING in .env):
        python local_tools/get_model_family_output_stats.py --family CRPS --start-date 20261120 --end-date 20261125
        python local_tools/get_model_family_output_stats.py --family CRPS --start-date 2026112006 --end-date 2026112018 -o crps.csv
'''

### Requirements - to be deleted
## THe script should take the following inputs:
## 1. Model family name - this should not contain the lead time. since we use the convention of family-name _leadtimehr per model, the script can find the relevant models based on the family name.
## 2. Reference date range - inclusive.  if only a date is passed (without time), we should retrieve outputs for each hour starting at midnight and ending at 2300. This corresponds to time generated in the DB
## 3. Stats to be retrieved for the specified model family and date range. this can be a list and should specify one of the following: either 'all' or a subset of the following available statistics: p1, p5, p10, p25, p50, p75, p90, p95, p99, min, max, mean, std_dev, avg_p1, avg_p99.
## CLI command should look something like: `get_model_family_stats --family "CRPS" --start-date 20261120 --end-date 20261125 --stats p1 avg_p1 p99 avg_p99`
## uses the existing DB access layer (SeriesStorage) to retrieve data.
## avg_p1 and avg_p99 are special statistics that represent the average of the p1 and p99 values, respectively: meaning, for p1, for a given verified time, take all of the predictions for that time that are equal or less than 1% and average them out. For p99, take all of the predictions that are equal or greater than 99% and average them out.
## The local_tools folder should not be copied to the containers
#-------------------------------
#
#
import argparse
import re
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from dotenv import load_dotenv

from semaphore.ModelExecution.statistics import Statistics
from semaphore.SeriesStorage.ISeriesStorage import ISeriesStorage, series_storage_factory

DSPEC_FOLDER = Path('data/dspec')

# The statistics stored in the output_statistics table, in the order the table lists them
STORED_STATS = [f'p{p}' for p in Statistics.PERCENTILES] + ['min', 'max', 'mean', 'std_dev']

# The columns of the results DataFrame, grouped by the type of data they contain
EVENT_METADATA_COLUMNS = [
    'eventId',
    'fromDateTime',
    'toDateTime'
]

STATS_METADATA_COLUMNS = [
    'modelName',
    'timeGenerated',
    'verifiedTime',
    'leadTime'
]

STORED_PREDICTIONS_STATISTICS_COLUMNS = STORED_STATS

OBSERVATION_COLUMNS = [
    'waterTemp'
]

COMPUTED_PREDICTIONS_STATISTICS_COLUMNS = [
    'water_lower_1pct_mean',
    'water_upper_1pct_mean'
]

# All the columns of the results DataFrame, in order
RESULTS_COLUMNS = (EVENT_METADATA_COLUMNS + STATS_METADATA_COLUMNS + STORED_PREDICTIONS_STATISTICS_COLUMNS
                   + OBSERVATION_COLUMNS + COMPUTED_PREDICTIONS_STATISTICS_COLUMNS)


def parse_date(value: str, is_end: bool) -> datetime:
    ''' Parses YYYYMMDD or YYYYMMDDHH into a naive UTC datetime. A date without an hour
        is midnight for the start of the range and 23:00 for the end of the range.
    '''
    try:
        if len(value) == 8:
            date = datetime.strptime(value, '%Y%m%d')
            return date.replace(hour=23) if is_end else date
        if len(value) == 10:
            return datetime.strptime(value, '%Y%m%d%H')
    except ValueError:
        pass
    raise argparse.ArgumentTypeError(f'{value!r} is not a date in the format YYYYMMDD or YYYYMMDDHH')


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Retrieve output statistics for every model in a model family.')
    parser.add_argument('-f', '--family', required=True,
                        help='Model family name without the lead time (e.g. CRPS for CRPS_6hr, CRPS_12hr, ...)')
    parser.add_argument('-s', '--start-date', required=True,
                        help='Start of the time generated range, inclusive, UTC. YYYYMMDD (from 00:00) or YYYYMMDDHH.')
    parser.add_argument('-e', '--end-date', required=True,
                        help='End of the time generated range, inclusive, UTC. YYYYMMDD (through 23:00) or YYYYMMDDHH.')
    parser.add_argument('-o', '--output',
                        help='CSV file to write. Defaults to <family>_output_stats_<start>_<end>.csv in the current folder.')
    args = parser.parse_args()

    try:
        args.start_date = parse_date(args.start_date, is_end=False)
        args.end_date = parse_date(args.end_date, is_end=True)
    except argparse.ArgumentTypeError as e:
        parser.error(str(e))
    if args.start_date > args.end_date:
        parser.error(f'--start-date {args.start_date} is after --end-date {args.end_date}')

    if args.output is None:
        args.output = f'{args.family}_output_stats_{args.start_date:%Y%m%d%H}_{args.end_date:%Y%m%d%H}.csv'
    return args


def find_family_models(family: str) -> dict[str, timedelta]:
    ''' Finds the dspec files named <family>_<N>hr.json in DSPEC_FOLDER and its subfolders. The files are not opened:
        by convention, the file name without .json is the model name and N is the model's lead time in hours.
        
        :param family: str - the family name, without the lead time. Must not be empty.
        :returns dict[str, timedelta] - model name -> lead time, sorted by lead time. Empty if no file name matches.
    '''
    if not family:
        raise ValueError('family is empty')

    name_pattern = re.compile(rf'{re.escape(family)}_(\d+)hr')
    models = {}
    for dspec_path in DSPEC_FOLDER.rglob('*.json'):
        match = name_pattern.fullmatch(dspec_path.stem)
        if match is not None:
            models[dspec_path.stem] = timedelta(hours=int(match.group(1)))

    return dict(sorted(models.items(), key=lambda item: item[1]))


def create_results_dataframe(event_id: str, models_leadtime_dict: dict[str, timedelta], start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    ''' 
        Creates a DataFrame with the expected columns as defined in RESULTS_COLUMNS and one row per model and per 
        hour from start to end, both ends included. Each row has eventId (event_id), fromDateTime (start), toDateTime (end), modelName,
        timeGenerated (the hour), leadTime (the model's lead time, in hours) and verifiedTime (timeGenerated + the lead time)
        filled in. All the other columns are empty (NaN).

        :param event_id: str - the value for the eventId column. Must not be empty.
        :param models_leadtime_dict: dict[str, timedelta] - model name -> lead time. Must not be empty.
        :param start: pd.Timestamp - the first hour. Must have the UTC time zone and be on the hour.
        :param end: pd.Timestamp - the last hour. Must have the UTC time zone, be on the hour and not be before start.
        :returns DataFrame - the rows sorted by model in the order of models_leadtime_dict, then by timeGenerated
    '''
    if not event_id:
        raise ValueError('event_id is empty')
    if not models_leadtime_dict:
        raise ValueError('models_leadtime_dict is empty: there are no models to create rows for')
    for name, value in (('start', start), ('end', end)):
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError(f'{name} {value} is not in UTC with a time zone')
        if value.minute or value.second or value.microsecond:
            raise ValueError(f'{name} {value} is not on the hour')
    if start > end:
        raise ValueError(f'start {start} is after end {end}')

    #create a row for each model and each hour in the time range
    times_generated = pd.date_range(start, end, freq='h')
    rows = []
    for model_name, lead_time in models_leadtime_dict.items():
        for time_generated in times_generated:
            rows.append({'eventId': event_id,
                         'fromDateTime': start,
                         'toDateTime': end,
                         'modelName': model_name,
                         'timeGenerated': time_generated,
                         'verifiedTime': time_generated + lead_time,
                         'leadTime': lead_time.total_seconds() / 3600})

    # create the initial DataFrame with the specified columns and rows; the values not set in columns for the given rows are left empty (NaN)
    return pd.DataFrame(rows, columns=RESULTS_COLUMNS)


def validate_stats_update_arguments(results: pd.DataFrame, stats_entries: list[dict], stats_columns: list[str], stats_label: str) -> None:
    '''
        Checks that results and stats_entries have what is needed to copy each entry's statistics into the results row
        with the same modelName and timeGenerated. Raises a ValueError, naming what is missing or wrong, when:
        - results does not have the columns modelName, timeGenerated and stats_columns
        - the timeGenerated column of results is not a datetime column in UTC with a time zone
        - an entry of stats_entries does not have the keys modelName, timeGenerated and stats_columns

        :param results: DataFrame - the results to check
        :param stats_entries: list[dict] - the entries to check
        :param stats_columns: list[str] - the statistics columns that results and every entry must have
        :param stats_label: str - what the entries hold (e.g. 'stored statistics'), used in the error messages
    '''
    required_columns = ['modelName', 'timeGenerated'] + stats_columns
    missing_columns = [column for column in required_columns if column not in results.columns]
    if missing_columns:
        raise ValueError(f'results is missing the columns {missing_columns}')

    time_generated_type = results['timeGenerated'].dtype
    if not isinstance(time_generated_type, pd.DatetimeTZDtype) or str(time_generated_type.tz) != 'UTC':
        raise ValueError(f'the timeGenerated column of results must be a datetime column in UTC with a time zone, not {time_generated_type}')

    required_keys = ['modelName', 'timeGenerated'] + stats_columns
    for entry in stats_entries:
        missing_keys = [key for key in required_keys if key not in entry]
        if missing_keys:
            raise ValueError(f'a {stats_label} entry is missing the keys {missing_keys}: {entry}')


def update_results_with_stored_stats(results: pd.DataFrame, stored_stats: list[dict]) -> pd.DataFrame:
    ''' 
        Returns a copy of the results DF with the stored statistics added. The passed in DF itself is not changed.

        Each entry of stored_stats is copied into the STORED_PREDICTIONS_STATISTICS_COLUMNS of the row with the same
        modelName and timeGenerated. An entry is skipped, with a warning, when there is no such row or when that row
        already has stored statistics (from an earlier entry). No rows are added or removed.

        :param results: DataFrame - must have the columns modelName, timeGenerated and STORED_PREDICTIONS_STATISTICS_COLUMNS.
            timeGenerated must be a datetime column in UTC with a time zone.
        :param stored_stats: list[dict] - entries as the function Statistics.retrieve_statistics returns them. Each must
            have the keys modelName, timeGenerated (in UTC, with or without a time zone) and STORED_STATS.
        :returns DataFrame - the copy of results with the stored statistics added
    '''
    validate_stats_update_arguments(results, stored_stats, STORED_PREDICTIONS_STATISTICS_COLUMNS, 'stored statistics')

    results = results.copy()
    for stat in stored_stats:
        # the DB stores time generated in UTC without a time zone; the results rows are in UTC with a time zone
        time_generated = pd.to_datetime(stat['timeGenerated'], utc=True)
        row_match = (results['modelName'] == stat['modelName']) & (results['timeGenerated'] == time_generated)

        if not row_match.any():
            print(f'..... WARNING: skipped the stored statistics for {stat["modelName"]} generated at {time_generated}: there is no row for it')
            continue
        if results.loc[row_match, STORED_STATS].notna().any(axis=None):
            print(f'..... WARNING: skipped the stored statistics for {stat["modelName"]} generated at {time_generated}: its row already has stored statistics')
            continue

        results.loc[row_match, STORED_STATS] = [stat[name] for name in STORED_STATS]

    return results


def compute_tail_means(values: np.ndarray) -> dict[str, float]:
    '''
        Computes the means of the lowest and the highest 1 percent of the values.

        The values are flattened to one dimension, whatever their shape. Their 1st and 99th percentiles are computed
        with Statistics.compute_statistics. lower_1pct_mean is the mean of every value <= the 1st percentile, and
        upper_1pct_mean is the mean of every value >= the 99th percentile. Values equal to a percentile are all
        included, so a tail can hold more values than 1 percent of them when there are ties at the percentile.

        :param values: np.ndarray - the values, of any shape. Must not be None or empty, and must not contain NaN.
        :returns dict[str, float] - {'lower_1pct_mean': ..., 'upper_1pct_mean': ...}
    '''
    if values is None:
        raise ValueError('values is None')

    # compute_statistics checks that the values are not empty and do not contain NaN
    percentiles = Statistics().compute_statistics(values)
    flattened = np.asarray(values, dtype=float).flatten()

    return {'lower_1pct_mean': float(np.mean(flattened[flattened <= percentiles['p1']])),
            'upper_1pct_mean': float(np.mean(flattened[flattened >= percentiles['p99']]))}


def get_output_values(storage: ISeriesStorage, model_name: str, lead_time: timedelta, time_generated: pd.Timestamp) -> np.ndarray | None:
    '''
        Loads from storage the values of the output of model_name that was generated at time_generated with lead_time.

        storage.select_output selects by verified time, using the lead time of the model's most recent run, so it is
        called with time_generated + lead_time as both ends of its range. The outputs it returns with another time
        generated or lead time are left out. When the most recent run has a different lead time, no output is found.

        Returns the values of the first matching output that has values. When more than one output matches, prints a
        warning. Returns None, with a warning, when no output matches or when no matching output has values (a failed
        run). The outputs are in the order storage.select_output returns them.

        :param storage: ISeriesStorage - the storage to load the output from, e.g. from series_storage_factory()
        :param model_name: str - the model name. Must not be empty.
        :param lead_time: timedelta - the lead time of the output
        :param time_generated: pd.Timestamp - the time generated of the output. Must have the UTC time zone.
        :returns np.ndarray | None - the values of the output, or None
    '''
    if not model_name:
        raise ValueError('model_name is empty')
    if not isinstance(lead_time, timedelta):
        raise ValueError(f'lead_time {lead_time!r} is not a timedelta')
    if time_generated.tzinfo is None or time_generated.utcoffset() != timedelta(0):
        raise ValueError(f'time_generated {time_generated} is not in UTC with a time zone')

    output_description = f'{model_name} run executed at {time_generated} with lead time {lead_time}'

    verified_time = (time_generated + lead_time).to_pydatetime()
    series = storage.select_output(model_name=model_name, from_time=verified_time, to_time=verified_time)
    if series is None or series.dataFrame is None:
        print(f'..... WARNING: there is no output for {output_description}')
        return None

    # keep only the output rows with the requested time generated and lead time
    outputs = series.dataFrame
    output_match = ((pd.to_datetime(outputs['timeGenerated'], utc=True) == time_generated)
                    & (pd.to_timedelta(outputs['leadTime']) == lead_time))
    matching_outputs = outputs[output_match]

    if matching_outputs.empty:
        print(f'..... WARNING: no output found for {output_description}')
        return None
    if len(matching_outputs) > 1:
        print(f'..... WARNING: there are {len(matching_outputs)} outputs for {output_description}: using the first one with values')

    # a failed run is stored as an output row without values
    values_found = [values for values in matching_outputs['dataValue'] if values is not None]
    if not values_found:
        print(f'..... WARNING: no output for {output_description} has values (failed run)')
        return None
    return values_found[0]


def update_results_with_computed_stats(results: pd.DataFrame, computed_stats: list[dict]) -> pd.DataFrame:
    '''
        Returns a copy of the results DF with the computed statistics added. The passed in DF itself is not changed.

        Each entry of computed_stats is copied into the COMPUTED_PREDICTIONS_STATISTICS_COLUMNS of the row with the same
        modelName and timeGenerated. An entry is skipped, with a warning, when there is no such row or when that row
        already has computed statistics (from an earlier entry). No rows are added or removed.

        :param results: DataFrame - must have the columns modelName, timeGenerated and COMPUTED_PREDICTIONS_STATISTICS_COLUMNS.
            timeGenerated must be a datetime column in UTC with a time zone.
        :param computed_stats: list[dict] - each entry must have the keys modelName, timeGenerated (in UTC, with or
            without a time zone) and COMPUTED_PREDICTIONS_STATISTICS_COLUMNS.
        :returns DataFrame - the copy of results with the computed statistics added
    '''
    validate_stats_update_arguments(results, computed_stats, COMPUTED_PREDICTIONS_STATISTICS_COLUMNS, 'computed statistics')

    results = results.copy()
    for stat in computed_stats:
        time_generated = pd.to_datetime(stat['timeGenerated'], utc=True)
        row_match = (results['modelName'] == stat['modelName']) & (results['timeGenerated'] == time_generated)

        if not row_match.any():
            print(f'..... WARNING: skipped the computed statistics for {stat["modelName"]} generated at {time_generated}: unexpected time generated found')
            continue
        if results.loc[row_match, COMPUTED_PREDICTIONS_STATISTICS_COLUMNS].notna().any(axis=None):
            print(f'..... WARNING: skipped the computed statistics for {stat["modelName"]} generated at {time_generated}: its row already has computed statistics')
            continue

        results.loc[row_match, COMPUTED_PREDICTIONS_STATISTICS_COLUMNS] = [stat[name] for name in COMPUTED_PREDICTIONS_STATISTICS_COLUMNS]

    return results


def get_family_output_stats(family: str, start: datetime, end: datetime) -> pd.DataFrame:
    ''' For a family of models and a given time range, gathers statistics for each model in the family.
       arguments:
           family: the name of the model family - this is typically the prefix of the model names before the lead time (e.g., 'my_model' for models named 'my_model_1hr', 'my_model_2hr', etc.)
           start: the start of period (UTC)
           end: the end of the time period (UTC)

       returns:
           a DataFrame with one row per model in the family and per hour in the time range, holding the statistics
           found for it
    '''

    # get the list of the full names for all  models for that family with their lead times
    models_leadtime_dict = find_family_models(family)
    if not models_leadtime_dict:
        raise SystemExit(f'Could not find any models in {DSPEC_FOLDER} with a model named {family}_<N>hr')

    print(f'.. Found {len(models_leadtime_dict)} models in family {family}: {", ".join(models_leadtime_dict)}')
    model_names = list(models_leadtime_dict)

    print(f'.. Gathering stats for family {family} for time range (UTC): {start} to {end}')

    #assign an id to the event for now just used the time range and family name
    event_id = f'{family}_{start.strftime("%Y%m%d%H%M")}_{end.strftime("%Y%m%d%H%M")}'

    # all dates are assumed to be in UTC
    start_utc = pd.to_datetime(start, utc=True)
    end_utc = pd.to_datetime(end, utc=True)

    #create our result DF, with one row per model and hourly time generated - we will keep adding data to it
    results = create_results_dataframe(event_id, models_leadtime_dict, start_utc, end_utc)

    # get the stored stats for all models in the family for the specified time range
    print('... retrieving stored statistics ......')
    stored_stats = Statistics().retrieve_statistics(model_names, fromDateTime=f'{start:%Y%m%d%H}', toDateTime=f'{end:%Y%m%d%H}')
    if not stored_stats:
        print(f'WARNING: No stored statistics found for family {family} in this time range')
        stored_stats = []
    else:
        print(f'..... retrieved {len(stored_stats)} stored statistics entries')

    # add the fetch stored statistics to the results DataFrame
    print('... parsing stored statistics ......')
    results = update_results_with_stored_stats(results, stored_stats)

    # compute the tail means from the output of each row. CRPS outputs are large (100,000 values each), so the outputs
    # are loaded one at a time and each is dropped once its tail means are computed
    print('... computing statistics from the outputs ......')
    storage = series_storage_factory()
    computed_stats = []
    for model_name, time_generated in results[['modelName', 'timeGenerated']].itertuples(index=False):
        values = get_output_values(storage, model_name, models_leadtime_dict[model_name], time_generated)
        if values is None:
            continue
        try:
            tail_means = compute_tail_means(values)
        except ValueError as e:
            print(f'..... WARNING: skipped the computed statistics for {model_name} generated at {time_generated}: {e}')
            continue
        computed_stats.append({'modelName': model_name,
                               'timeGenerated': time_generated,
                               'water_lower_1pct_mean': tail_means['lower_1pct_mean'],
                               'water_upper_1pct_mean': tail_means['upper_1pct_mean']})
    print(f'..... computed statistics for {len(computed_stats)} of {len(results)} rows')

    # add the computed statistics to the results DataFrame
    results = update_results_with_computed_stats(results, computed_stats)

    # round the statistics to 2 decimal places. The columns are converted to float first: a column created empty
    # has the object type, which round() leaves unchanged
    statistics_columns = STORED_PREDICTIONS_STATISTICS_COLUMNS + COMPUTED_PREDICTIONS_STATISTICS_COLUMNS
    results[statistics_columns] = results[statistics_columns].astype(float).round(2)

    return results


def main():
    args = parse_arguments()
    load_dotenv()
    results = get_family_output_stats(args.family, args.start_date, args.end_date)
    results.to_csv(args.output, index=False, date_format='%Y-%m-%d %H:%M')
    print(f'--> Wrote {len(results)} rows to {args.output}')


if __name__ == '__main__':
    main()
