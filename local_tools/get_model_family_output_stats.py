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
    table, the same way the API's /select_output_statistics_range/ endpoint does. avg_p1 and avg_p99
    are not stored: they are computed here from the outputs themselves.
        avg_p1  - the mean of the output values that are <= the output's p1
        avg_p99 - the mean of the output values that are >= the output's p99
    Each output row (one model, one time generated) has a single verified time, so the values of one
    output row are the predictions for that verified time.

    Results are written to a CSV file with one row per model and time generated.

    Run from the repo root (needs DB_LOCATION_STRING in .env):
        python local_tools/get_model_family_output_stats.py --family CRPS --start-date 20261120 --end-date 20261125 --stats p1 avg_p1 p99 avg_p99
        python local_tools/get_model_family_output_stats.py --family CRPS --start-date 2026112006 --end-date 2026112018 --stats all -o crps.csv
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
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from dotenv import load_dotenv

from semaphore.ModelExecution.statistics import Statistics
from semaphore.SeriesProvider.SeriesProvider import SeriesProvider

DSPEC_FOLDER = Path('data/dspec')

# The statistics stored in the output_statistics table, in the order the table lists them
STORED_STATS = [f'p{p}' for p in Statistics.PERCENTILES] + ['min', 'max', 'mean', 'std_dev']

# The statistics computed here from the outputs, each mapped to the stored percentile that bounds its tail
COMPUTED_STATS = {'avg_p1': 'p1', 'avg_p99': 'p99'}

AVAILABLE_STATS = STORED_STATS + list(COMPUTED_STATS)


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
    parser.add_argument('--stats', nargs='+', required=True, metavar='STAT',
                        help=f"'all' or one or more of: {', '.join(AVAILABLE_STATS)}")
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

    if 'all' in args.stats:
        if len(args.stats) > 1:
            ignored = [s for s in args.stats if s != 'all']
            print(f"--stats 'all' takes precedence: retrieving every statistic and ignoring {ignored}")
        args.stats = list(AVAILABLE_STATS)
    unknown = [s for s in args.stats if s not in AVAILABLE_STATS]
    if unknown:
        parser.error(f"unknown statistics {unknown}; choose 'all' or from {AVAILABLE_STATS}")
    # keep the order of AVAILABLE_STATS and drop duplicates
    args.stats = [s for s in AVAILABLE_STATS if s in args.stats]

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


def normalize_keys(table: pd.DataFrame) -> pd.DataFrame:
    ''' Gives the key columns the same types in every table so that they can be merged. '''
    table['timeGenerated'] = pd.to_datetime(table['timeGenerated'], utc=True)
    table['leadTime'] = pd.to_timedelta(table['leadTime'])
    return table


def get_stored_statistics(model_names: list[str], start: datetime, end: datetime, stats: list[str]) -> pd.DataFrame:
    ''' Reads the stored statistics with the same call the API uses.
        :returns DataFrame - columns modelName, timeGenerated, leadTime and the requested stats
    '''
    columns = ['modelName', 'timeGenerated', 'leadTime'] + stats
    results = Statistics().retrieve_statistics(model_names, fromDateTime=f'{start:%Y%m%d%H}', toDateTime=f'{end:%Y%m%d%H}')
    if not results:
        return normalize_keys(pd.DataFrame(columns=columns))
    return normalize_keys(pd.DataFrame(results)[columns])


def compute_tail_averages(values: np.ndarray, stats: list[str]) -> dict[str, float]:
    ''' Computes avg_p1 / avg_p99 for the values of one output row. The percentiles come from
        Statistics.compute_statistics, so they match the stored p1 / p99 for the same row.
    '''
    percentiles = Statistics().compute_statistics(values)
    flattened = np.asarray(values, dtype=float).flatten()
    averages = {}
    if 'avg_p1' in stats:
        averages['avg_p1'] = float(np.mean(flattened[flattened <= percentiles['p1']]))
    if 'avg_p99' in stats:
        averages['avg_p99'] = float(np.mean(flattened[flattened >= percentiles['p99']]))
    return averages


def get_computed_statistics(models: dict[str, timedelta], start: datetime, end: datetime, stats: list[str]) -> pd.DataFrame:
    ''' Loads the outputs of each model and computes the requested avg_p* statistics for each output row.
        :returns DataFrame - columns modelName, timeGenerated, leadTime and the requested avg_p* stats
    '''
    provider = SeriesProvider()
    rows = []
    for model_name, lead_time in models.items():
        # TIME_SPAN selects by verified time, so shift the time generated range by the lead time
        series = provider.request_output('TIME_SPAN', model_name=model_name,
                                         from_time=(start + lead_time).replace(tzinfo=timezone.utc),
                                         to_time=(end + lead_time).replace(tzinfo=timezone.utc))
        if series is None or series.dataFrame is None:
            print(f'{model_name}: no outputs in range')
            continue

        output_count = 0
        for _, output in series.dataFrame.iterrows():
            # TIME_SPAN takes the lead time from the model's latest run, so guard against a lead time
            # that differs from the dspec's by keeping only the rows in the requested range
            time_generated = output['timeGenerated'].tz_convert(None).to_pydatetime()
            if not start <= time_generated <= end:
                continue
            output_count += 1

            row = {'modelName': model_name, 'timeGenerated': output['timeGenerated'], 'leadTime': output['leadTime']}
            if output['dataValue'] is None:
                # a failed run stores no values
                row.update({stat: np.nan for stat in stats})
            else:
                try:
                    row.update(compute_tail_averages(output['dataValue'], stats))
                except ValueError as e:
                    print(f'{model_name} {time_generated}: cannot compute {stats}: {e}')
                    row.update({stat: np.nan for stat in stats})
            rows.append(row)
        print(f'{model_name}: computed {stats} for {output_count} outputs')

    return normalize_keys(pd.DataFrame(rows, columns=['modelName', 'timeGenerated', 'leadTime'] + stats))


def build_results(models: dict[str, timedelta], start: datetime, end: datetime, stats: list[str]) -> pd.DataFrame:
    ''' Gathers the stored and the computed statistics into one table, one row per model and time generated. '''
    keys = ['modelName', 'timeGenerated', 'leadTime']
    stored = [s for s in stats if s in STORED_STATS]
    computed = [s for s in stats if s in COMPUTED_STATS]

    tables = []
    if stored:
        tables.append(get_stored_statistics(list(models), start, end, stored))
    if computed:
        tables.append(get_computed_statistics(models, start, end, computed))

    results = tables[0]
    for table in tables[1:]:
        # outer join: keep the outputs that have no stored statistics and the statistics whose output could not be loaded
        results = results.merge(table, on=keys, how='outer')

    results['timeVerified'] = results['timeGenerated'] + results['leadTime']
    results['leadTimeHours'] = results['leadTime'].dt.total_seconds() / 3600

    # sort by the family's lead time order, then by time generated
    results['_order'] = results['modelName'].map({name: i for i, name in enumerate(models)})
    results = results.sort_values(['_order', 'timeGenerated'])

    return results[['modelName', 'leadTimeHours', 'timeGenerated', 'timeVerified'] + stats]


def get_family_output_stats(family: str, start: datetime, end: datetime, stats: list[str], output: str) -> None:
    ''' Finds the family's models, gathers the requested statistics for the time generated range
        and writes them to the output CSV file.
    '''
    models = find_family_models(family)
    if not models:
        raise SystemExit(f'No dspec in {DSPEC_FOLDER} has a model named {family}_<N>hr')
    print(f'Found {len(models)} models in family {family}: {", ".join(models)}')
    print(f'Time generated range (UTC): {start} to {end}, statistics: {", ".join(stats)}')

    results = build_results(models, start, end, stats)
    if results.empty:
        print('No statistics found for this family and date range; no file written')
        return

    missing = [name for name in models if name not in set(results['modelName'])]
    if missing:
        print(f'No statistics found for: {", ".join(missing)}')

    results.to_csv(output, index=False, date_format='%Y-%m-%d %H:%M')
    print(f'Wrote {len(results)} rows to {output}')


def main():
    args = parse_arguments()
    load_dotenv()
    get_family_output_stats(args.family, args.start_date, args.end_date, args.stats, args.output)


if __name__ == '__main__':
    main()
