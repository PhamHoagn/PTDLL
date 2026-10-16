import pandas as pd
import json
import pytest

from silver import coordinate, pm25, transform, utc


def test_units_and_negative_pm25():
    assert pm25(0.01, 'mg/m³') == 10
    assert pm25(1000, 'µg/m³') == 1000
    with pytest.raises(ValueError):
        pm25(-1, 'ug/m3')
    with pytest.raises(ValueError):
        pm25(10, 'ppm')


def test_time_and_coordinates():
    assert utc('2026-10-14T10:00:00+07:00') == pd.Timestamp('2026-10-14T03:00:00Z')
    with pytest.raises(ValueError):
        utc('2026-10-14T10:00:00')
    with pytest.raises(ValueError):
        coordinate(91, 100)
    with pytest.raises(ValueError):
        coordinate(float('nan'), 100)


def test_empty_fire_keeps_utc_schema():
    frames, rejects, summary = transform([])
    assert str(frames['fire']['observed_at'].dtype) == 'datetime64[ns, UTC]'
    assert rejects == []
    assert summary['datasets']['fire']['output_rows'] == 0


def test_duplicate_precedence_and_quarantine():
    manifest = {'source': 'OpenAQ', 'batch_id': 'fixture', 'is_synthetic': False}
    def payload(name, records, ingested='2026-10-14T00:00:00Z'):
        return manifest, {'name': name, 'ingested_at': ingested}, json.dumps({'results': records}).encode()
    station = {'id': 1, 'name': 'fixture', 'country': {'code': 'TH'},
               'coordinates': {'latitude': 18, 'longitude': 99},
               'sensors': [{'id': 10, 'parameter': {'id': 2}}]}
    def reading(value):
        return {'value': value, 'parameter': {'id': 2, 'units': 'ug/m3'},
                'period': {'datetimeFrom': {'utc': '2026-10-13T00:00:00Z'},
                           'datetimeTo': {'utc': '2026-10-13T01:00:00Z'}},
                'flagInfo': {'hasFlags': False}, 'coverage': {'percentCoverage': 2400}}
    inputs = [payload('locations-page-1.json', [station]),
              payload('sensor-10-hours-page-1.json', [reading(10), reading(-1)]),
              payload('sensor-10-hours-page-2.json', [reading(20)], '2026-10-14T01:00:00Z')]
    frames, rejected, summary = transform(inputs)
    assert frames['air_quality'].pm25_ugm3.tolist() == [20]
    assert summary['datasets']['air_quality']['duplicates_removed'] == 1
    assert summary['datasets']['air_quality']['coverage_outside_0_100'] == 1
    assert rejected[0]['reason'] == 'negative_pm25'
