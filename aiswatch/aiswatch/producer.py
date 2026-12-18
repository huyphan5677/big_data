"""Phát lại quỹ đạo một ngày vào Kafka theo đúng nhịp thời gian, có hệ số tăng tốc.

    python -m aiswatch.producer --day 2025-10-29 --speed 50
"""
import argparse, json, os, threading, time
from confluent_kafka import Producer
from .config import DATA


def rows(day):
    x = json.loads((DATA/f'web/data/day/{day}.json').read_text())
    out = []
    for tr in x['tracks']:
        for i, minute in enumerate(tr['t']):
            out.append(dict(vessel_id=tr['id'], ts=x['t0']+60*int(minute), lon=tr['p'][2*i], lat=tr['p'][2*i+1], draught=tr.get('dr')))
    return sorted(out, key=lambda r: (r['ts'], r['vessel_id']))


def replay(day, speed, topic='ais.positions', limit=None, stop=None, on_progress=None):
    """Gửi bản tin theo đúng nhịp. stop: threading.Event để dừng giữa chừng; on_progress(đã gửi, tổng, giờ bản tin)."""
    data = rows(day)[:limit]
    stop = stop or threading.Event()
    p = Producer({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP'], 'acks': 'all', 'enable.idempotence': True, 'linger.ms': 20})
    wall0, ev0, sent = time.time(), data[0]['ts'], 0
    for r in data:
        wait = wall0 + (r['ts']-ev0)/speed - time.time()
        if wait > 0:
            p.flush()
            stop.wait(wait)
        if stop.is_set(): break
        r['sent_at'] = time.time()
        p.produce(topic, key=r['vessel_id'], value=json.dumps(r))
        p.poll(0)
        sent += 1
        if on_progress: on_progress(sent, len(data), r['ts'])
    left = p.flush(30)
    if left: raise RuntimeError(f'còn {left} bản tin chưa gửi được')
    return sent


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--day', required=True)
    ap.add_argument('--speed', type=float, default=50)
    ap.add_argument('--topic', default='ais.positions')
    ap.add_argument('--limit', type=int)
    a = ap.parse_args()
    show = lambda n, total, ts: n % 5000 == 0 and print('đã gửi', n, '/', total, flush=True)
    print('xong', replay(a.day, a.speed, a.topic, a.limit, on_progress=show), 'bản tin')


if __name__ == '__main__':
    main()
