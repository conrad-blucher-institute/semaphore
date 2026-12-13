"""
Unit tests for the group_runner.py module.

NOTE: These tests assume the maintenance window is set to Friday at 1 AM UTC.
These must be adjusted if the maintenance window is changed in the future.

Created By: CJ Quintero
Created On: 12/12/2026

Usage:
    docker exec semaphore-core python3 -m pytest -s  tests/UnitTests/test_group_runner.py
    python -m pytest -s tests/UnitTests/test_group_runner.py
"""
import pytest

from datetime import datetime, timezone
from unittest.mock import patch
from tools.group_runner import is_maintenance_window, main

class TestGroupRunner:
    """Testing suite for group_runner.py"""
    
    @pytest.mark.parametrize("test_time, expected", [
        # Friday edge cases
        (datetime(2026, 12, 11, 0, 0, 0, tzinfo=timezone.utc), False),  # Friday 12 AM UTC
        (datetime(2026, 12, 11, 1, 0, 0, tzinfo=timezone.utc), True),   # Friday 1 AM UTC
        (datetime(2026, 12, 11, 2, 0, 0, tzinfo=timezone.utc), False),  # Friday 2 AM UTC
        (datetime(2026, 12, 11, 0, 59, 0, tzinfo=timezone.utc), False), # Friday 12:59 AM UTC
        (datetime(2026, 12, 11, 1, 59, 0, tzinfo=timezone.utc), True),  # Friday 1:59 AM UTC
        (datetime(2026, 12, 11, 1, 20, 0, tzinfo=timezone.utc), True),  # Friday 1:20 AM UTC
        
        # every other day of the week at 1 AM UTC
        (datetime(2026, 12, 7, 1, 0, 0,  tzinfo=timezone.utc), False),   # Monday
        (datetime(2026, 12, 8, 1, 0, 0,  tzinfo=timezone.utc), False),   # Tuesday
        (datetime(2026, 12, 9, 1, 0, 0,  tzinfo=timezone.utc), False),   # Wednesday
        (datetime(2026, 12, 10, 1, 0, 0, tzinfo=timezone.utc), False),   # Thursday
        (datetime(2026, 12, 12, 1, 0, 0, tzinfo=timezone.utc), False),   # Saturday
        (datetime(2026, 12, 13, 1, 0, 0, tzinfo=timezone.utc), False),   # Sunday
    ])
    def test_maintenance_window(self, test_time, expected):
        """
        Tests the is_maintenance_window function with various times.
        
        All times are in UTC. All times within 1 AM - 1:59 AM UTC on Fridays should
        return True, while all other times should return False.
        """
        assert is_maintenance_window(test_time) == expected
    
    
    def test_main_skips_during_maintenance_window(self):
        """
        Tests that main() skips execution during the maintenance window.
        
        NOTE: The actual cron file lines look like
            20 */1 * * * cd semaphore && python3 ./tools/group_runner.py -i ./schedule/job_1200_3600_0.json
        """
        
        dspecs = ["./data/dspec/CRPS/CRPS_120hr.json"]
        fixed_now_time = datetime(2026, 12, 11, 1, 0, 0, tzinfo=timezone.utc)  # Friday 1 AM UTC
        assert is_maintenance_window(fixed_now_time)
        
        # run main with a patched intermediate file and a patched datetime.now() to simulate the maintenance window
        with patch("sys.argv", ["group_runner.py", "-i", "dummy_file.json"]), \
             patch("tools.group_runner.load_intermediate_file") as mock_load, \
             patch("tools.group_runner.datetime") as mock_datetime, \
             patch("tools.group_runner.subprocess.run") as mock_run:

            mock_load.return_value = dspecs                 # return the test dspecs
            mock_datetime.now.return_value = fixed_now_time # return the fixed time
            
            # run group_runner.main() which should skip execution due to the maintenance window
            main()
            
            # check datetime.now was called with timezone.utc
            mock_datetime.now.assert_called_once_with(timezone.utc)
            
            # check the intermediate file was loaded
            mock_load.assert_called_once_with("dummy_file.json")
            
            # check subprocess.run was not called during the maintenance window
            mock_run.assert_not_called()
    
    
    def test_main_executes_outside_maintenance_window(self):
        """
        Tests that main() executes the command normally outside the maintenance window.
        """
        
        dspecs = ["./data/dspec/CRPS/CRPS_120hr.json"]
        fixed_now_time = datetime(2026, 12, 11, 2, 0, 0, tzinfo=timezone.utc)  # Friday 2 AM UTC
        assert not is_maintenance_window(fixed_now_time)
        
        # run main with a patched datetime.now() to simulate outside the maintenance window
        with patch("sys.argv", ["group_runner.py", "-i", "dummy_file.json"]), \
             patch("tools.group_runner.load_intermediate_file") as mock_load, \
             patch("tools.group_runner.datetime") as mock_datetime, \
             patch("tools.group_runner.subprocess.run") as mock_run:
            
            mock_load.return_value = dspecs                 # return the test dspecs
            mock_datetime.now.return_value = fixed_now_time # return the fixed time
            
            # run group_runner.main() which should execute normally outside the maintenance window
            main()
            
            # check datetime.now was called with timezone.utc
            mock_datetime.now.assert_called_once_with(timezone.utc)
            
            # check subprocess.run was called during the non-maintenance window
            mock_run.assert_called_once()
            
            # check that the command passed to subprocess.run contains the expected command
            expected_command = 'semaphore.semaphoreRunner -d ./data/dspec/CRPS/CRPS_120hr.json'
            assert expected_command in mock_run.call_args[0][0]
