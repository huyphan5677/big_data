"""Kiểm tra chất lượng bằng Great Expectations cho 5 tầng, lưu Data Docs lên kho S3.

    python -m aiswatch.quality bronze --day 2026-03-31
Tầng bronze/silver lỗi: thoát 1 (dừng DAG). Tầng còn lại lỗi: chỉ cảnh báo, thoát 0.
"""
import argparse, json, os
import numpy as np, pandas as pd
import great_expectations as gx
from great_expectations import expectations as E
from great_expectations.checkpoint import UpdateDataDocsAction
from .config import DATA, MODEL, log
from . import storage

HARD = {'bronze', 'silver'}
GX_ROOT = DATA/'data/gx'
FEATURES = json.loads((MODEL/'meta.json').read_text())['features']
BASE = DATA/'data/psi_baseline.json'


def one(path): return json.loads(path.read_text())


def profile(layer, day):
    if layer == 'bronze':
        storage.pull(f'data/bronze/date={day}/_verification.json')
        p = DATA/f'data/bronze/date={day}/_verification.json'
        if not p.exists(): return None, []
        x = one(p)
        df = pd.DataFrame([dict(rows=x['rows_bronze'], n_mmsi=x['n_mmsi'], rows_missing_mmsi=x['rows_missing_mmsi'])])
        return df, [E.ExpectColumnValuesToBeBetween(column='rows', min_value=12_000_000, max_value=30_000_000),
                    E.ExpectColumnValuesToBeBetween(column='n_mmsi', min_value=1000),
                    E.ExpectColumnValuesToBeBetween(column='rows_missing_mmsi', max_value=0)]
    if layer == 'silver':
        storage.pull(f'data/silver/date={day}/_verification.json')
        p = DATA/f'data/silver/date={day}/_verification.json'
        if not p.exists(): return None, []
        x = one(p)
        n = x['rows_bronze']
        df = pd.DataFrame([dict(dup_rate=1-x['rows_dedup']/n, bad_pos_rate=x['n_flag_bad_pos']/n, missing_ts=x['missing_ts'])])
        return df, [E.ExpectColumnValuesToBeBetween(column='dup_rate', min_value=.30, max_value=.55),
                    E.ExpectColumnValuesToBeBetween(column='bad_pos_rate', max_value=.02),
                    E.ExpectColumnValuesToBeBetween(column='missing_ts', max_value=0)]
    if layer == 'features_day':
        storage.pull(f'data/features_day/date={day}/')
        p = DATA/f'data/features_day/date={day}/vessel'
        if not p.exists(): return None, []
        df = pd.read_parquet(p, columns=['MMSI', 'distance_nm', 'n_msgs'])
        return df, [E.ExpectTableRowCountToBeBetween(min_value=3000, max_value=7000), E.ExpectColumnValuesToNotBeNull(column='MMSI'),
                    E.ExpectColumnValuesToBeUnique(column='MMSI'), E.ExpectColumnValuesToBeBetween(column='distance_nm', min_value=0),
                    E.ExpectColumnValuesToBeBetween(column='n_msgs', min_value=1)]
    if layer == 'features':
        storage.pull(f'data/features_rolling/date={day}/')
        p = DATA/f'data/features_rolling/date={day}/features.parquet'
        if not p.exists(): return None, []
        df = pd.read_parquet(p)
        return df, [E.ExpectColumnToExist(column=f) for f in FEATURES] + [E.ExpectColumnValuesToNotBeNull(column='vessel_id'),
                    E.ExpectColumnValuesToBeUnique(column='vessel_id'), E.ExpectColumnValuesToBeBetween(column='port_l1m', min_value=0, max_value=1, mostly=.99)]
    storage.pull(f'data/predict/date={day}/')
    p = DATA/f'data/predict/date={day}'
    if not p.exists(): return None, []
    df = pd.read_parquet(p)
    return df, [E.ExpectTableRowCountToBeBetween(min_value=300, max_value=1200), E.ExpectColumnValuesToBeBetween(column='score', min_value=0, max_value=1),
                E.ExpectColumnValuesToBeUnique(column='vessel_id'), E.ExpectColumnMinToBeBetween(column='rank_watch', min_value=1, max_value=1)]


def validate(layer, df, rules):
    storage.pull('data/gx/')
    ctx = gx.get_context(mode='file', project_root_dir=str(GX_ROOT))
    source = ctx.data_sources.add_or_update_pandas('aiswatch')
    asset = source.add_dataframe_asset(layer)
    batch = asset.add_batch_definition_whole_dataframe('whole')
    suite = ctx.suites.add_or_update(gx.ExpectationSuite(name=f'{layer}_suite', expectations=rules))
    vd = ctx.validation_definitions.add_or_update(gx.ValidationDefinition(name=f'{layer}_vd', data=batch, suite=suite))
    cp = ctx.checkpoints.add_or_update(gx.Checkpoint(name=f'{layer}_cp', validation_definitions=[vd],
                                                     actions=[UpdateDataDocsAction(name='docs')], result_format='SUMMARY'))
    res = cp.run(batch_parameters={'dataframe': df})
    storage.push('data/gx/')
    stats = [r.statistics for r in res.run_results.values()][0]
    return bool(res.success), int(stats['successful_expectations']), int(stats['evaluated_expectations'])


def bins(x):
    q = np.nanquantile(x, np.linspace(0, 1, 11))
    return np.unique(q)


def share(x, edges):
    x = x[~np.isnan(x)]
    c = np.histogram(np.clip(x, edges[0], edges[-1]), edges)[0]
    return np.clip(c/max(c.sum(), 1), 1e-4, None)


def make_baseline(path, start, end):
    P = pd.read_parquet(path)
    P = P[(P.date.astype(str) >= start) & (P.date.astype(str) <= end)]
    out = {}
    for f in FEATURES:
        x = P[f].astype(float).values
        e = bins(x)
        if len(e) >= 3: out[f] = dict(edges=e.tolist(), share=share(x, e).tolist())
    BASE.write_text(json.dumps(dict(start=start, end=end, features=out)))
    storage.push('data/psi_baseline.json')
    print('đã tạo', BASE, 'với', len(out), 'feature')


def psi(df):
    storage.pull('data/psi_baseline.json')
    if not BASE.exists(): return {}
    out = {}
    for f, b in json.loads(BASE.read_text())['features'].items():
        e, base = np.array(b['edges']), np.array(b['share'])
        now = share(df[f].astype(float).values, e)
        out[f] = round(float(((now-base)*np.log(now/base)).sum()), 4)
    return out


def push_metrics(layer, day, ok, passed, total, drift):
    url = os.environ.get('PUSHGATEWAY_URL')
    if not url: return
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
    r = CollectorRegistry()
    Gauge('aiswatch_gx_success', 'GX đạt (1/0)', ['layer'], registry=r).labels(layer).set(int(ok))
    Gauge('aiswatch_gx_passed', 'Số expectation đạt', ['layer'], registry=r).labels(layer).set(passed)
    Gauge('aiswatch_gx_total', 'Tổng expectation', ['layer'], registry=r).labels(layer).set(total)
    g = Gauge('aiswatch_feature_psi', 'PSI so với baseline', ['feature'], registry=r)
    for f, v in drift.items(): g.labels(f).set(v)
    try: push_to_gateway(url, job='aiswatch_quality', grouping_key={'layer': layer}, registry=r, timeout=5)
    except Exception as exc: log('không đẩy được metric:', exc)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('layer', choices=['bronze', 'silver', 'features_day', 'features', 'predict'])
    ap.add_argument('--day', required=True)
    a = ap.parse_args()
    df, rules = profile(a.layer, a.day)
    if df is None: return log(a.layer, a.day, 'không có dữ liệu tầng này (đã xử lý hoặc chưa đủ ngày), bỏ qua')
    ok, passed, total = validate(a.layer, df, rules)
    drift = psi(df) if a.layer == 'features' else {}
    push_metrics(a.layer, a.day, ok, passed, total, drift)
    log(a.layer, a.day, 'GX', passed, '/', total, 'đạt')
    for f, v in drift.items():
        if v > .25: log('CẢNH BÁO PSI', f, v)
    if not ok and a.layer in HARD: raise SystemExit(1)
    if not ok: log('CẢNH BÁO: tầng', a.layer, 'không đạt, vẫn tiếp tục')


if __name__ == '__main__':
    main()
