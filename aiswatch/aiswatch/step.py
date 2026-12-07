"""Chạy MỘT bước của pipeline cho MỘT ngày, để Airflow điều phối từng pod.

    python -m aiswatch.step <bước> --day YYYY-MM-DD
Mã thoát 99 = chưa đủ dữ liệu, Airflow đánh dấu task là skipped.
"""
import argparse, json, os, shutil, sys
import pandas as pd
from .config import DATA, SPARK_CORES, SPARK_MEM, WINDOW_DAYS, VOYAGE_DAYS, log
from . import storage

SKIP = 99
SHARED = ('data/features_day/', 'data/vessel_day/', 'data/identity/', 'data/labels/')
D = lambda p: DATA/'data'/p


def spark():
    os.environ['PYSPARK_PYTHON'] = sys.executable
    from .silver import session
    s = session(DATA, app_name='aiswatch-step', cores=SPARK_CORES, driver_memory=SPARK_MEM)
    s.conf.set('spark.sql.shuffle.partitions', '64')
    return s


def have_day(day):
    return storage.exists(f'data/features_day/date={day}/_meta.json')


def labels_step(day):
    from . import labels
    storage.pull('data/labels/')
    labels.refresh(fetch=True)
    storage.push('data/labels/')


def download_step(day):
    from .pipeline import download
    if have_day(day) or storage.exists(f'data/silver/date={day}/_verification.json'): return log(day, 'đã có, bỏ qua tải')
    download(day)
    storage.push(f'data/tmp/{day}.zip')


def bronze_step(day):
    from . import bronze
    if have_day(day) or storage.exists(f'data/silver/date={day}/_verification.json'): return log(day, 'đã có, bỏ qua bronze')
    storage.pull(f'data/tmp/{day}.zip')
    s = spark()
    try: bronze.build(s, D('tmp')/f'{day}.zip', day)
    finally: s.stop()
    storage.push(f'data/bronze/date={day}/', f'data/vessel_day/date={day}.parquet')


def silver_step(day):
    from . import silver
    if have_day(day) or storage.exists(f'data/silver/date={day}/_verification.json'): return log(day, 'đã có, bỏ qua silver')
    storage.pull(f'data/bronze/date={day}/')
    info = json.loads((D('bronze')/f'date={day}'/'_verification.json').read_text())
    s = spark()
    try: silver.build(s, day, info)
    finally: s.stop()
    storage.push(f'data/silver/date={day}/')


def features_day_step(day):
    from . import features_day
    if have_day(day): return log(day, 'đã có tầng ngày')
    storage.pull(f'data/silver/date={day}/')
    s = spark()
    try:
        high, ports, _ = features_day.maps(s)
        features_day.build(s, day, high, ports)
    finally: s.stop()
    storage.push(f'data/features_day/date={day}/')


def tracks_step(day):
    from . import identity, labels, tracks
    if storage.exists(f'data/app/tracks/date={day}.parquet'): return log(day, 'đã có quỹ đạo')
    storage.pull(f'data/silver/date={day}/', 'data/vessel_day/', 'data/identity/', 'data/labels/')
    m = identity.month_map(day[:4]+day[5:7], labels.load())
    s = spark()
    try: tracks.extract(s, day, set(m.loc[m.is_tanker, 'MMSI']))
    finally: s.stop()
    storage.push(f'data/app/tracks/date={day}.parquet', 'data/identity/')


def rolling_step(day):
    from . import labels, rolling
    storage.pull(*SHARED)
    L = labels.load()
    have = sorted(p.name[5:] for p in D('features_day').glob('date=*') if (p/'_meta.json').exists())
    need = [str(x.date()) for x in pd.date_range(pd.Timestamp(day)-pd.Timedelta(days=WINDOW_DAYS-1), day)]
    miss = sorted(set(need)-set(have))
    if miss:
        log(day, 'thiếu', len(miss), 'ngày trong cửa sổ 30 ngày, bỏ qua')
        raise SystemExit(SKIP)
    first = have[0]
    start = max(first, str((pd.Timestamp(day)-pd.Timedelta(days=VOYAGE_DAYS-1)).date()))
    V, N = rolling.load_daily(start, day, L)
    rolling.build(day, L, V, N, first)
    storage.push(f'data/features_rolling/date={day}/', 'data/identity/')


def predict_step(day):
    from . import predict
    if not storage.exists(f'data/features_rolling/date={day}/features.parquet'): raise SystemExit(SKIP)
    storage.pull(f'data/features_rolling/date={day}/')
    s = spark()
    try:
        r = predict.score_day(s, day)
        log(day, 'chấm', len(r), 'tàu')
    finally:
        s.stop()
    storage.push(f'data/predict/date={day}/')


def publish_step(day):
    from . import labels, predict, publish, serving
    storage.pull('data/predict/', 'data/app/', 'web/', *SHARED)
    if not (D('predict')/f'date={day}').exists(): raise SystemExit(SKIP)
    P = predict.compact()
    L = labels.load()
    V = publish.app_tables(P, L, sorted(P.date.astype(str).unique()))
    publish.web(P, V, os.environ.get('AISWATCH_MODE', 'live'))
    storage.push('data/predict_all.parquet', 'data/app/', 'web/', 'data/identity/')
    if os.environ.get('MONGO_URI'): log('MongoDB watchlist:', serving.load_web_day(day))


def cleanup_step(day):
    log('đã xoá', storage.rm(f'data/tmp/{day}.zip', f'data/bronze/date={day}/', f'data/silver/date={day}/'), 'file tạm')


STEPS = dict(labels=labels_step, download=download_step, bronze=bronze_step, silver=silver_step, features_day=features_day_step,
             tracks=tracks_step, rolling=rolling_step, predict=predict_step, publish=publish_step, cleanup=cleanup_step)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('step', choices=STEPS)
    ap.add_argument('--day', required=True)
    a = ap.parse_args()
    pd.Timestamp(a.day)
    (DATA/'data/tmp').mkdir(parents=True, exist_ok=True)
    storage.ensure_bucket()
    log('bắt đầu', a.step, a.day)
    STEPS[a.step](a.day)
    log('xong', a.step, a.day)


if __name__ == '__main__':
    main()
