#!/usr/bin/env python
#group_runner.PY
#-------------------------------
# Created By : Matthew Kastl
# # Created Date: 1/30/2025
# version 1.0
#-------------------------------
"""
This file is used to run a group of models from an
intermediate file assisting the scheduling process.

NOTE: The maintenance window check is set to Friday at 1 AM UTC.
This will need to be adjusted if the maintenance window is changed in the future.
""" 
#-------------------------------
# 
#
import argparse
import json
import os
import subprocess
from datetime import datetime, timezone

def parse_arguments():
    parser = argparse.ArgumentParser(description='Run a group of models from an intermediate file.')
    parser.add_argument('-i', '--intermediate_file', type=str, required=True, help='Path to the JSON intermediate file')
    return parser.parse_args()

def load_intermediate_file(file_path):
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"The file {file_path} does not exist.")
    with open(file_path, 'r') as file:
        data = json.load(file)
    return data

def build_semaphore_command(dspec_paths):
    return f'docker exec semaphore-core python3 -m semaphore.semaphoreRunner -d {" ".join(dspec_paths)}'

def is_maintenance_window(now: datetime) -> bool:
    """
    Check if the current time is within the maintenance window (Friday at 1 AM UTC).
    
    Friday 1 AM UTC is Thursday 7 PM CST (standard time, UTC-6, roughly Nov-Mar)
    and Thursday 8 PM CDT (daylight saving time, UTC-5, roughly Mar-Nov).
    
    Args:
        now (datetime): The current datetime in UTC.
    
    Returns:
        bool: True if it's Friday 1 AM UTC, False otherwise.
    """
    
    return now.weekday() == 4 and now.hour == 1

def main():
    args = parse_arguments()
    intermediate_data = load_intermediate_file(args.intermediate_file)
    command = build_semaphore_command(intermediate_data)
    
    now = datetime.now(timezone.utc)
    if is_maintenance_window(now):
        # do not run models during the maintenance window
        return
    
    subprocess.run(command, shell=True)

if __name__ == "__main__":
    main()
