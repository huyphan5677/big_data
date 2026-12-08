"""Phát lại quỹ đạo một ngày vào Kafka theo đúng nhịp thời gian, có hệ số tăng tốc.

    python -m aiswatch.producer --day 2025-10-29 --speed 50
"""
import argparse, json, os, time
from confluent_kafka import Producer
from .config import DATA


def rows(day):
    x = json.loads((DATA/f'web/data/day/{day}.json').read_text())
    out = []
    for tr in x['tracks']:
        for i, minute in enumerate(tr['t']):
            out.append(dict(vessel_id=tr['id'], ts=x['t0']+60*int(minute), lon=tr['p'][2*i], lat=tr['p'][2*i+1], draught=tr.get('dr')))
    return sorted(out, key=lambda r: (r['ts'], r['vessel_id']))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--day', required=True)
    ap.add_argument('--speed', type=float, default=50)
    ap.add_argument('--topic', default='ais.positions')
    ap.add_argument('--limit', type=int)
    a = ap.parse_args()
    data = rows(a.day)[:a.limit]
    p = Producer({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP'], 'acks': 'all', 'enable.idempotence': True, 'linger.ms': 20})
    wall0, ev0 = time.time(), data[0]['ts']
    for n, r in enumerate(data, 1):
        wait = wall0 + (r['ts']-ev0)/a.speed - time.time()
        if wait > 0:
            p.flush()
            time.sleep(wait)
        r['sent_at'] = time.time()
        p.produce(a.topic, key=r['vessel_id'], value=json.dumps(r))
        p.poll(0)
        if n % 5000 == 0: print('đã gửi', n, '/', len(data), flush=True)
    left = p.flush(30)
    if left: raise SystemExit(f'còn {left} bản tin chưa gửi được')
    print('xong', len(data), 'bản tin')


if __name__ == '__main__':
    main()
