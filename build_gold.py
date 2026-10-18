"""Build a retrospective, audited station-hour feature sample (not a trained model)."""
import hashlib
import argparse
import json
import uuid
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
from pyproj import Geod
from shapely.geometry import Point

from storage_admin import client

ROOT = Path(__file__).resolve().parent
PRODUCTS = ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT')
GEOD = Geod(ellps='WGS84')
DAY_NS = 86_400_000_000_000


def required_days(cutoff):
    """UTC days intersecting [cutoff - 24h, cutoff), including midnight correctly."""
    start = pd.Timestamp(cutoff.value - DAY_NS, tz='UTC')
    end = pd.Timestamp(cutoff.value - 1, tz='UTC')
    return {str(day.date()) for day in pd.date_range(start.normalize(), end.normalize(), freq='D')}


def coverage_ok(cutoff, coverage):
    return all((product, day) in coverage for day in required_days(cutoff) for product in PRODUCTS)


def spatial_features(fire, latitude, longitude, cutoff, complete):
    result = {'fire_api_window_complete': bool(complete)}
    names = [f'fire_detections_{radius}km_24h' for radius in (25, 50, 100)]
    names += ['frp_sum_100km_24h', 'nearest_detection_km_within_100km_24h']
    if not complete:
        return {**result, **dict.fromkeys(names, np.nan)}
    start = pd.Timestamp(cutoff.value - DAY_NS, tz='UTC')
    selected = fire.loc[(fire.observed_at >= start) & (fire.observed_at < cutoff)]
    if selected.empty:
        distances = np.array([], dtype=float)
    else:
        _, _, meters = GEOD.inv(np.full(len(selected), longitude), np.full(len(selected), latitude),
                                selected.longitude.to_numpy(), selected.latitude.to_numpy())
        distances = np.asarray(meters) / 1000
    for radius in (25, 50, 100):
        result[f'fire_detections_{radius}km_24h'] = int((distances <= radius).sum())
    near = distances <= 100
    result['frp_sum_100km_24h'] = float(selected.loc[near, 'frp'].sum())
    result['nearest_detection_km_within_100km_24h'] = float(distances[near].min()) if near.any() else np.nan
    return result


def bbox_covers_buffer(latitude, longitude, bbox):
    # Conservative enclosing rectangle: 2 degrees in each direction for these tropical stations.
    west, south, east, north = map(float, bbox.split(','))
    return abs(latitude) <= 30 and west <= longitude-2 and east >= longitude+2 and south <= latitude-2 and north >= latitude+2


def add_pm25_history(frame):
    """Past completed hours only; reindex prevents shifting across absent hours."""
    groups = []
    for _, group in frame.groupby('sensor_id', sort=False):
        group = group.sort_values('observed_at').copy()
        series = group.set_index('observed_at').pm25_ugm3
        hourly = series.reindex(pd.date_range(series.index.min(), series.index.max(), freq='h'))
        for hours in (1, 3):
            group[f'pm25_lag_{hours}h'] = hourly.shift(hours).reindex(series.index).to_numpy()
        group['pm25_valid_hours_24h'] = hourly.rolling(24, min_periods=1).count().reindex(series.index).to_numpy().astype(int)
        group['pm25_mean_24h'] = hourly.rolling(24, min_periods=24).mean().reindex(series.index).to_numpy()
        groups.append(group)
    return pd.concat(groups, ignore_index=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--quality-run', type=uuid.UUID)
    parser.add_argument('--fire-batch', type=uuid.UUID)
    args = parser.parse_args()
    quality_path = (ROOT / 'data/quality' / str(args.quality_run) / 'report.json') if args.quality_run else max((ROOT / 'data/quality').glob('*/report.json'), key=lambda p: p.stat().st_mtime)
    quality = json.loads(quality_path.read_text(encoding='utf-8'))
    candidates = pd.read_parquet(quality_path.parent / 'strict_quality_candidates.parquet')
    silver_path = (ROOT / 'data/silver' / str(uuid.UUID(quality['silver_run'])) / 'quality_report.json') if quality.get('silver_run') else max((ROOT / 'data/silver').glob('*/quality_report.json'), key=lambda p: p.stat().st_mtime)
    silver = json.loads(silver_path.read_text(encoding='utf-8'))
    manifests = []
    for path in (ROOT / 'data/bronze/NASA_FIRMS').rglob('manifest.json'):
        manifest = json.loads(path.read_text(encoding='utf-8'))
        if manifest['status'] == 'succeeded' and manifest['options'].get('purpose') == 'historical_gold':
            if args.fire_batch and manifest['batch_id'] != str(args.fire_batch):
                continue
            manifests.append((path, manifest))
    if not manifests or candidates.empty:
        raise ValueError('missing_historical_fire_or_quality_candidates')
    manifest_path, manifest = max(manifests, key=lambda pair: pair[1]['finished_at'])
    if manifest['batch_id'] not in silver['bronze_batches'] or manifest.get('is_synthetic'):
        raise ValueError('historical_fire_not_in_verified_silver')
    for item in manifest['files']:
        if hashlib.sha256((manifest_path.parent / item['name']).read_bytes()).hexdigest() != item['sha256']:
            raise ValueError('historical_fire_checksum_mismatch')
    rejects = pd.read_parquet(silver_path.parent / 'quarantine.parquet')
    if ((rejects.dataset == 'fire') & (rejects.source_batch_id == manifest['batch_id'])).any():
        raise ValueError('historical_fire_has_rejected_records')
    fire = pd.read_parquet(silver_path.parent / 'fire.parquet')
    fire = fire.loc[fire.source_batch_id.eq(manifest['batch_id']) & ~fire.is_synthetic].copy()
    if not set(fire.satellite).issubset(PRODUCTS):
        raise ValueError('unexpected_fire_products')
    coverage = {(entry['sensor'], entry['date']) for entry in manifest['requested_product_days']}
    boundary_path = max((ROOT / 'data/boundaries').glob('*/sea_countries.parquet'), key=lambda p: p.stat().st_mtime)
    countries = gpd.read_parquet(boundary_path)
    boundary_manifests = list((ROOT / 'data/bronze/NaturalEarth').rglob('manifest.json'))
    boundary_batches = {json.loads(p.read_text(encoding='utf-8'))['batch_id']:
                        json.loads(p.read_text(encoding='utf-8'))['status'] for p in boundary_manifests}
    if boundary_batches.get(boundary_path.parent.name) != 'succeeded':
        raise ValueError('boundary_batch_not_successful')
    result = []
    for _, row in candidates.iterrows():
        cutoff = row.period_end
        matches = countries.loc[countries.geometry.covers(Point(row.longitude, row.latitude))]
        if len(matches) != 1:
            raise ValueError('station_country_unresolved')
        complete = coverage_ok(cutoff, coverage) and bbox_covers_buffer(row.latitude, row.longitude, manifest['options']['bbox'])
        features = spatial_features(fire, row.latitude, row.longitude, cutoff, complete)
        result.append({**row.to_dict(), **features, 'feature_cutoff_utc': cutoff,
                       'target_period_end_utc': pd.Timestamp(cutoff.value + 10_800_000_000_000, tz='UTC'),
                       'region_id': matches.iloc[0].region_id, 'country_code': matches.iloc[0].country_code,
                       'fire_batch_id': manifest['batch_id'], 'boundary_batch_id': boundary_path.parent.name,
                       'retrospective_only': True, 'eligible_for_fire_ml': False})
    frame = add_pm25_history(pd.DataFrame(result))
    frame['feature_row_complete'] = frame.fire_api_window_complete
    frame['has_exact_3h_target'] = frame.target_pm25_3h.notna()
    frame['complete_model_row'] = frame[['pm25_lag_1h', 'pm25_lag_3h', 'pm25_mean_24h', 'target_pm25_3h']].notna().all(axis=1) & frame.feature_row_complete
    if not frame.feature_row_complete.all():
        raise ValueError('incomplete_fire_feature_rows')
    run_id = str(uuid.uuid4())
    output = ROOT / 'data/gold' / run_id
    output.mkdir(parents=True, exist_ok=False)
    path = output / 'station_hour_features.parquet'
    frame.to_parquet(path, index=False)
    pd.testing.assert_frame_equal(frame, pd.read_parquet(path))
    body = path.read_bytes()
    report = {'run_id': run_id, 'created_at': pd.Timestamp.now(tz='UTC').isoformat(),
              'status': 'retrospective_integration_sample', 'quality_run': quality['run_id'],
              'fire_silver_run': silver['run_id'], 'fire_batch_id': manifest['batch_id'],
              'boundary_batch_id': boundary_path.parent.name, 'rows': len(frame),
              'stations': int(frame.station_id.nunique()), 'rows_with_target': int(frame.has_exact_3h_target.sum()),
              'rows_with_history_and_target': int(frame.complete_model_row.sum()),
              'station_sources': quality.get('sensors', []),
              'fire_records_in_source_batch': len(fire), 'start_utc': str(frame.observed_at.min()),
              'end_utc': str(frame.observed_at.max()), 'training_ready': False,
              'feature_definition': 'WGS84 geodesic radii; detections in [period_end - 24h, period_end); all confidence levels; both products; no cross-product event clustering',
              'warnings': ['Integration dataset only; time-split model evaluation and seasonal coverage are not yet established',
                           'API completeness is not cloud-free satellite observation coverage',
                           'ERA5 and historical NRT are retrospective, not verified available at prediction time',
                           'Count means satellite detections, not distinct wildfire incidents; zeros mean no returned detections',
                           'Country boundary labels stations; cross-border detections remain in radius features'],
              'files': [{'name': path.name, 'sha256': hashlib.sha256(body).hexdigest()}],
              'feature_ranges': {name: {'min': float(frame[name].min()), 'max': float(frame[name].max())}
                                 for name in frame if name.startswith('fire_detections_')}}
    s3 = client()
    key = f'station_hour/run_id={run_id}/{path.name}'
    s3.put_object(Bucket='gold', Key=key, Body=body)
    if s3.get_object(Bucket='gold', Key=key)['Body'].read() != body:
        raise ValueError('gold_s3_checksum_mismatch')
    report_body = json.dumps(report, indent=2).encode('utf-8')
    s3.put_object(Bucket='gold', Key=f'station_hour/run_id={run_id}/report.json', Body=report_body)
    (output / 'report.json').write_bytes(report_body)
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL Gold: {type(error).__name__}: {error}' if isinstance(error, ValueError)
              else f'FAIL Gold: {type(error).__name__}')
        raise SystemExit(1)
