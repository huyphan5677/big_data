"""Lớp speed: đọc ais.positions, phát hiện tàu watchlist qua cửa và mất tín hiệu >= 2 giờ, ghi MongoDB.

Dùng foreachBatch thay vì applyInPandasWithState: tránh đường Arrow của Spark 3.5 với pandas 3.
Mỗi lượt phát lại từ trang web có mã run trong collection control: gặp run mới thì xoá kết quả cũ của ngày đó và dùng
checkpoint riêng (ck/run-<run>), nếu không Spark sẽ bỏ bản tin vì cho là quá trễ so với lượt trước.
State theo tàu nằm ở collection vessel_state. Alert có _id cố định nên xử lý lại một batch không tạo cảnh báo trùng.
"""
import json, os, shutil, threading, time
from datetime import datetime, timedelta, timezone
from confluent_kafka import Consumer, Producer, TopicPartition
from pymongo import InsertOne, UpdateOne
from pymongo.errors import BulkWriteError
from .config import DATA, WATCH_K
from . import serving

GATES = [dict(name='Great Belt', axis='lat', v=55.34, lo=10.85, hi=11.25, out=1),
         dict(name='Øresund', axis='lat', v=55.98, lo=12.55, hi=12.80, out=1),
         dict(name='Skagen', axis='lon', v=10.65, lo=57.75, hi=58.60, out=-1)]
BOX = (54.0, 59.0, 7.0, 15.5)
GAP_S, MAX_SEG_S = 7200, 3600
inside = lambda p: BOX[0] <= p['lat'] <= BOX[1] and BOX[2] <= p['lon'] <= BOX[3]


def detect(prev, cur):
    """Luật thuần tuý trên 2 điểm liên tiếp của một tàu, nên test được không cần Spark."""
    if prev is None or cur['ts'] <= prev['ts']: return []
    dt = cur['ts']-prev['ts']
    found = []
    if dt >= GAP_S and inside(prev) and inside(cur):
        found.append(dict(type='gap', t=cur['ts'], hours=round(dt/3600, 1), lat=cur['lat'], lon=cur['lon']))
    if dt <= MAX_SEG_S:
        for g in GATES:
            k, o = ('lat', 'lon') if g['axis'] == 'lat' else ('lon', 'lat')
            a, b = prev[k]-g['v'], cur[k]-g['v']
            if a*b >= 0: continue
            f = a/(a-b)
            cross = prev[o]+f*(cur[o]-prev[o])
            if g['lo'] <= cross <= g['hi']:
                sign = 1 if b > a else -1
                found.append(dict(type='gate', gate=g['name'], dir='out' if sign == g['out'] else 'in', t=int(prev['ts']+f*dt),
                                  lat=prev['lat']+f*(cur['lat']-prev['lat']), lon=prev['lon']+f*(cur['lon']-prev['lon'])))
    return found


class Watch:
    """Dùng watchlist của ngày TRƯỚC ngày sự kiện: danh sách ngày D chỉ có sau khi D kết thúc."""
    def __init__(self, d): self.d, self.cache = d, {}

    def get(self, day):
        if day not in self.cache:
            top = self.d.watchlist.find_one({'date': {'$lt': day}}, sort=[('date', -1)])
            rows = list(self.d.watchlist.find({'date': top['date'], 'rank': {'$lte': WATCH_K}})) if top else []
            self.cache[day] = {r['vessel_id']: r for r in rows}
        return self.cache[day]


def process_rows(rows, d, watch, now=None):
    now = now or time.time()
    ingested = datetime.fromtimestamp(now, timezone.utc)
    ids = sorted({r['vessel_id'] for r in rows})
    state = {x['_id']: x for x in d.vessel_state.find({'_id': {'$in': ids}})} if ids else {}
    alerts, positions, latest = [], [], {}
    for r in sorted(rows, key=lambda x: (x['vessel_id'], x['ts'])):
        vid = r['vessel_id']
        prev = latest.get(vid) or state.get(vid)
        day = datetime.fromtimestamp(r['ts'], timezone.utc).date().isoformat()
        positions.append(UpdateOne({'_id': f"{vid}|{r['ts']}"}, {'$setOnInsert': dict(vessel_id=vid, t=r['ts'], date=day, draught=r.get('draught'),
                         loc=dict(type='Point', coordinates=[r['lon'], r['lat']]), ingested_at=ingested)}, upsert=True))
        if prev is not None and r['ts'] <= prev['ts']: continue
        w = watch.get(day).get(vid)
        if w:
            for e in detect(prev, r):
                key = f"{e['type']}|{vid}|{e['t']}|{e.get('gate', '')}"
                alerts.append(UpdateOne({'_id': key}, {'$setOnInsert': {**e, 'vessel_id': vid, 'name': w['name'], 'rank': w['rank'], 'date': day,
                              'sent_at': r.get('sent_at'), 'detected_at': now}}, upsert=True))
        latest[vid] = dict(ts=r['ts'], lat=r['lat'], lon=r['lon'])
    if alerts: d.alerts.bulk_write(alerts, ordered=False)            # ghi alert TRƯỚC state để an toàn khi pod chết giữa chừng
    if positions: d.positions.bulk_write(positions, ordered=False)
    if latest:
        d.vessel_state.bulk_write([UpdateOne({'_id': v}, {'$set': p}, upsert=True) for v, p in latest.items()], ordered=False)
    return len(alerts)


def end_offsets(topic='ais.positions'):
    """Vị trí cuối hiện tại của từng partition: {'0': 123, ...}."""
    c = Consumer({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP'], 'group.id': 'aiswatch-offsets', 'enable.auto.commit': False})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return {str(p): c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}
    finally:
        c.close()


def prepare_run(d, ctl, ends):
    """Đặt lại cho lượt mới. Chạy lại nhiều lần vẫn an toàn; đã prepared thì giữ nguyên để pod khởi động lại chạy tiếp."""
    if ctl.get('prepared') == ctl['run']: return ctl['offsets']
    d.vessel_state.delete_many({})
    d.alerts.delete_many({'date': ctl['day']})
    d.positions.delete_many({'date': ctl['day']})
    d.control.update_one({'_id': 'replay'}, {'$set': dict(prepared=ctl['run'], offsets=ends)})
    return ends


def starting_offsets(saved, ends, topic='ais.positions'):
    """Không vượt quá cuối topic: topic có thể đã bị xoá và tạo lại."""
    return json.dumps({topic: {p: min(saved.get(p, 0), n) for p, n in ends.items()}})


def push_progress(p):
    url = os.environ.get('PUSHGATEWAY_URL')
    if not url or not p: return
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
    r = CollectorRegistry()
    src = p['sources'][0]
    m = src.get('metrics') or {}
    Gauge('aiswatch_stream_offsets_behind', 'Số bản tin Spark còn chậm so với Kafka (lag)', registry=r).set(float(m.get('maxOffsetsBehindLatest') or 0))
    Gauge('aiswatch_stream_input_rate', 'Bản tin/giây đi vào', registry=r).set(float(p.get('inputRowsPerSecond') or 0))
    Gauge('aiswatch_stream_processed_rate', 'Bản tin/giây xử lý xong', registry=r).set(float(p.get('processedRowsPerSecond') or 0))
    Gauge('aiswatch_stream_batch_seconds', 'Thời gian một batch', registry=r).set(float(p['durationMs'].get('triggerExecution', 0))/1000)
    try: push_to_gateway(url, job='aiswatch_stream_progress', registry=r, timeout=3)
    except Exception as exc: print('không đẩy được metric:', exc, flush=True)


def push_metrics(n_rows, n_alerts, latency):
    url = os.environ.get('PUSHGATEWAY_URL')
    if not url: return
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
    r = CollectorRegistry()
    Gauge('aiswatch_stream_batch_rows', 'Số bản tin trong batch', registry=r).set(n_rows)
    Gauge('aiswatch_stream_batch_alerts', 'Số cảnh báo trong batch', registry=r).set(n_alerts)
    Gauge('aiswatch_stream_latency_seconds', 'Độ trễ từ lúc gửi tới lúc xử lý', registry=r).set(latency)
    try: push_to_gateway(url, job='aiswatch_stream', registry=r, timeout=3)
    except Exception as exc: print('không đẩy được metric:', exc, flush=True)


def main():
    os.environ['PYSPARK_PYTHON'] = os.sys.executable
    from pyspark.sql import SparkSession, functions as F
    ck = os.environ.get('STREAM_CHECKPOINT', str(DATA/'checkpoints/stream'))
    spark = (SparkSession.builder.appName('aiswatch-stream').master(os.environ.get('SPARK_MASTER', 'local[2]'))
             .config('spark.driver.memory', os.environ.get('SPARK_MEM', '2g')).config('spark.sql.shuffle.partitions', '4')
             .config('spark.sql.session.timeZone', 'UTC').config('spark.ui.enabled', 'false')
             .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1')
             .config('spark.jars.ivy', os.environ.get('IVY_DIR', '/tmp/ivy')).getOrCreate())
    schema = 'vessel_id string, ts long, lat double, lon double, draught double, sent_at double'
    ok = F.col('r.vessel_id').isNotNull() & F.col('r.ts').isNotNull() & F.col('r.lat').between(-90, 90) & F.col('r.lon').between(-180, 180)
    d = serving.db()
    serving.ensure_indexes(d)
    watch = Watch(d)
    lock, active = threading.Lock(), dict(run=None)     # lock: không cho batch của lượt cũ ghi đè sau khi đã đặt lại

    def on_good(run, df, epoch):
        rows = [r.asDict() for r in df.drop('event_time').collect()]
        if not rows: return
        with lock:
            if active['run'] != run: return
            watch.cache.clear()
            n = process_rows(rows, d, watch)
        now = time.time()
        sent = [r['sent_at'] for r in rows if r.get('sent_at')]
        lat = max(0, now-max(sent)) if sent else 0
        push_metrics(len(rows), n, lat)
        print(f'batch {epoch}: {len(rows)} bản tin, {n} cảnh báo, trễ {lat:.1f}s', flush=True)

    def on_bad(df, epoch):
        rows = df.collect()
        if not rows: return
        p = Producer({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP']})
        for r in rows: p.produce('ais.dlq', key=r.k, value=r.v)
        p.flush(10)
        print(f'DLQ {epoch}: {len(rows)} bản tin lỗi', flush=True)

    def start(run, path, offsets):
        raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', os.environ['KAFKA_BOOTSTRAP'])
               .option('subscribe', 'ais.positions').option('startingOffsets', offsets).option('maxOffsetsPerTrigger', 20000)
               .option('failOnDataLoss', 'false').load().selectExpr('CAST(key AS STRING) k', 'CAST(value AS STRING) v'))
        parsed = raw.withColumn('r', F.from_json('v', schema))
        good = (parsed.filter(ok).select('r.*').withColumn('event_time', F.col('ts').cast('timestamp'))
                .withWatermark('event_time', '3 hours').dropDuplicatesWithinWatermark(['vessel_id', 'ts']))
        bad = parsed.filter(~F.coalesce(ok, F.lit(False))).select('k', 'v')
        return [x.writeStream.foreachBatch(f).option('checkpointLocation', f'{path}/{name}').trigger(processingTime='5 seconds').start()
                for x, f, name in ((good, lambda df, epoch: on_good(run, df, epoch), 'good'), (bad, on_bad, 'bad'))]

    control = lambda: d.control.find_one({'_id': 'replay'}) or {}
    queries, last_push = [], 0
    while True:
        ctl = control()
        run = ctl.get('run')
        if not queries or run != active['run']:
            with lock: active['run'] = run
            for q in queries: q.stop()
            if run:
                ends = end_offsets()
                offsets, path = starting_offsets(prepare_run(d, ctl, ends), ends), f'{ck}/run-{run}'
                for old in os.listdir(ck) if os.path.isdir(ck) else []:      # checkpoint của các lượt trước không dùng nữa
                    if old != f'run-{run}': shutil.rmtree(f'{ck}/{old}', ignore_errors=True)
            else:
                offsets, path = 'earliest', ck
            queries = start(run, path, offsets)
            if run: d.control.update_one({'_id': 'replay', 'run': run}, {'$set': dict(ready=run)})
            print('bắt đầu lượt', run or '(mặc định)', offsets, flush=True)
        q = queries[0]
        try: q.awaitTermination(1)
        except Exception as exc: print(exc, flush=True)
        if not q.isActive: raise SystemExit(1)                               # để Kubernetes dựng lại pod
        if time.time()-last_push > 10:
            push_progress(q.lastProgress)
            last_push = time.time()


if __name__ == '__main__':
    main()
