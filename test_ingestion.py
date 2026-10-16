import pytest

from ingest import csv_count, select_locations


def test_firms_error_response_is_rejected():
    with pytest.raises(ValueError):
        csv_count(b'Invalid MAP_KEY')


def test_firms_header_only_is_valid_empty_batch():
    assert csv_count(b'latitude,longitude,acq_date,acq_time\n') == 0
    assert csv_count(b'latitude,longitude,acq_date,acq_time\n18,99,2026-01-01,1200\n') == 1


def location(number, country, date, parameter=2):
    return {'id': number, 'country': {'code': country}, 'datetimeLast': {'utc': date},
            'coordinates': {'latitude': 18, 'longitude': 99},
            'sensors': [{'parameter': {'id': parameter}}]}


def test_sampling_excludes_other_countries_and_parameters():
    values = [location(1, 'TH', '2026-01-01'), location(2, 'VN', '2026-02-01'),
              location(3, 'CN', '2026-03-01'), location(4, 'TH', '2026-04-01', 1)]
    assert [row['id'] for row in select_locations(values, 1)] == [2]
