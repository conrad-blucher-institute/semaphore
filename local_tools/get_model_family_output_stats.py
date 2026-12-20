#!/usr/bin/env python
#get_model_family_stats.py
#-------------------------------
# Created By : Florence Tissot
# Created Date: 12/09/2026
#-------------------------------

''' This script provides functionality for retrieving output statistics for families of models.

    A model family is every model named <family>_<lead time>hr (e.g. CRPS_6hr, CRPS_12hr, ... for
    the CRPS family). The family's models are found by searching the dspecs in data/dspec/ recursively.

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
import json
import re
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

from semaphore.ModelExecution.statistics import Statistics

DSPEC_FOLDER = Path('data/dspec')

# The statistics stored in the output_statistics table, in the order the table lists them
STORED_STATS = [f'p{p}' for p in Statistics.PERCENTILES] + ['min', 'max', 'mean', 'std_dev']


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
    ''' Searches the dspecs for the models named <family>_<N>hr.
        :returns dict[str, timedelta] - model name -> lead time from the dspec's outputInfo, sorted by lead time
    '''
    name_pattern = re.compile(rf'{re.escape(family)}_\d+hr')
    models = {}
    for dspec_path in DSPEC_FOLDER.rglob('*.json'):
        try:
            dspec = json.loads(dspec_path.read_text())
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
        model_name = dspec.get('modelName') if isinstance(dspec, dict) else None
        if model_name is None or not name_pattern.fullmatch(model_name):
            continue

        lead_time = timedelta(seconds=dspec['outputInfo']['leadTime'])
        if model_name in models and models[model_name] != lead_time:
            raise ValueError(f'Two dspecs for {model_name} have different lead times: {models[model_name]} and {lead_time}')
        models[model_name] = lead_time

    return dict(sorted(models.items(), key=lambda item: item[1]))


def create_results_dataframe(event_id: str, models_leadtime_dict: dict[str, timedelta], start: datetime, end: datetime) -> pd.DataFrame:
    ''' Creates a DataFrame with one row per model and per hour from start to end, both included.
        Each row has eventId (event_id), fromDateTime (start, in UTC), toDateTime (end, in UTC), modelName,
        timeGenerated (the hour, in UTC), leadTime (the model's lead time) and verifiedTime (timeGenerated + leadTime)
        filled in. All the other columns are empty (NaN).
        :param event_id: str - the value for the eventId column. Must not be empty.
        :param models_leadtime_dict: dict[str, timedelta] - model name -> lead time. Must not be empty.
        :param start: datetime - the first hour, in UTC. Must be on the hour.
        :param end: datetime - the last hour, in UTC. Must be on the hour and not before start.
        :returns DataFrame - the rows sorted by model in the order of models_leadtime_dict, then by timeGenerated
    '''
    if not event_id:
        raise ValueError('event_id is empty')
    if not models_leadtime_dict:
        raise ValueError('models_leadtime_dict is empty: there are no models to create rows for')
    for name, value in (('start', start), ('end', end)):
        if value.minute or value.second or value.microsecond:
            raise ValueError(f'{name} {value} is not on the hour')
    if start > end:
        raise ValueError(f'start {start} is after end {end}')

    # For readibility, we group the columns by type of data they will contain
    event_metadata_columns = [
        'eventId',
        'fromDateTime',
        'toDateTime'
    ]

    stats_metadata_columns = [
        'modelName', 
        'timeGenerated', 
        'verifiedTime',
        'leadTime'
    ]

    stored_predictions_statistics_columns = STORED_STATS

    observation_columns = [
        'waterTemp'
    ]

    computed_predictions_statistics_columns = [
        'water_lower_1pct_mean_c',
        'water_upper_1pct_mean_c'
    ]

    # add all columns to our final DataFrame columns list
    columns = event_metadata_columns + stats_metadata_columns + stored_predictions_statistics_columns + observation_columns + computed_predictions_statistics_columns

    #create a row for each model and each hour in the time range
    from_date_time = pd.to_datetime(start, utc=True)
    to_date_time = pd.to_datetime(end, utc=True)
    times_generated = pd.date_range(start, end, freq='h', tz='UTC')
    rows = []
    for model_name, lead_time in models_leadtime_dict.items():
        for time_generated in times_generated:
            rows.append({'eventId': event_id,
                         'fromDateTime': from_date_time,
                         'toDateTime': to_date_time,
                         'modelName': model_name,
                         'timeGenerated': time_generated,
                         'verifiedTime': time_generated + lead_time,
                         'leadTime': lead_time})

    # create the initial DataFrame with the specified columns and rows; the values not set in columns for the given rows are left empty (NaN)
    return pd.DataFrame(rows, columns=columns)


def get_family_output_stats(family: str, start: datetime, end: datetime) -> pd.DataFrame:
    ''' For a family of models and a given time range, gathers statistics for each model in the family.
       arguments:
           family: the name of the model family - this is typically the prefix of the model names before the lead time (e.g., 'my_model' for models named 'my_model_1hr', 'my_model_2hr', etc.)
           start: the start of period (UTC)
           end: the end of the time period (UTC)

       returns:
           a DataFrame with one row per model in the family and per hour in the time range, holding the statistics
           found for it, plus one extra row for each stored statistic that could not be put in one of those rows
    '''

    # get the list of the full names for all  models for that family with their lead times
    models_leadtime_dict = find_family_models(family)
    if not models_leadtime_dict:
        raise SystemExit(f'Could not find any models in {DSPEC_FOLDER} with a model named {family}_<N>hr')

    print(f'Found {len(models_leadtime_dict)} models in family {family}: {", ".join(models_leadtime_dict)}')
    model_names = list(models_leadtime_dict)

    print(f'Gathering stats for family {family} for time range (UTC): {start} to {end}')

    #assign an id to the event represented by the time range
    event_id = f'{family}_{start.strftime("%Y%m%d%H%M")}_{end.strftime("%Y%m%d%H%M")}'

    #create our result DF, with one row per model and hourly time generated - we will keep adding data to it
    results = create_results_dataframe(event_id, models_leadtime_dict, start, end)

    # get the stored stats for all models in the family for the specified time range
    print('... retrieving stored statistics ......')
    stored_stats = Statistics().retrieve_statistics(model_names, fromDateTime=f'{start:%Y%m%d%H}', toDateTime=f'{end:%Y%m%d%H}')
    if not stored_stats:
        print(f'WARNING: No stored statistics found for family {family} in this time range')
        stored_stats = []
    else:
        print(f'..... retrieved {len(stored_stats)} stored statistics entries')

    # copy each stored stat into the row with the same model name and time generated. A stat that has no
    # such row, or whose row was already filled by another stat, is added as an extra row instead
    print('... parsing stored statistics ......')
    for stat in stored_stats:
        # the DB stores time generated in UTC without a time zone; the results rows are in UTC with a time zone
        time_generated = pd.to_datetime(stat['timeGenerated'], utc=True)
        row_match = (results['modelName'] == stat['modelName']) & (results['timeGenerated'] == time_generated)

        # add values in the results DF if there is a matching row and it has no stored statistics yet
        if row_match.any() and results.loc[row_match, STORED_STATS].isna().all(axis=None):
            results.loc[row_match, STORED_STATS] = [stat[name] for name in STORED_STATS]
            continue

        # else warn that we found a duplicate or unmatched stored statistic and add the row 
        reason = 'its row already has stored statistics' if row_match.any() else 'there is no row for it'
        print(f'..... WARNING: stored statistics for {stat["modelName"]} generated at {time_generated} added as an extra row: {reason}')
        extra_row = {'modelName': stat['modelName'],
                     'timeGenerated': time_generated,
                     'leadTime': stat['leadTime'],
                     'verifiedTime': time_generated + stat['leadTime']}
        extra_row.update({name: stat[name] for name in STORED_STATS})
        results.loc[len(results)] = pd.Series(extra_row)

    # For each model in the family, get the output of the model and compute additional statistics

    return results


def main():
    args = parse_arguments()
    load_dotenv()
    results = get_family_output_stats(args.family, args.start_date, args.end_date)
    results.to_csv(args.output, index=False, date_format='%Y-%m-%d %H:%M')
    print(f'Wrote {len(results)} rows to {args.output}')


if __name__ == '__main__':
    main()
