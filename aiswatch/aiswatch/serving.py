"""Lớp phục vụ MongoDB: watchlist (batch ghi) + alerts/positions/vessel_state (streaming ghi)."""
import argparse, json, os
from datetime import datetime, timezone
from pathlib import Path
from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from .config import DATA, WATCH_K

WEB = DATA/'web/data'


def db():
    return MongoClient(os.environ['MONGO_URI'], serverSelectionTimeoutMS=10000)[os.environ.get('MONGO_DB', 'aiswatch_live')]


def ensure_indexes(d=None):
    d = d if d is not None else db()
    d.watchlist.create_index([('date', ASCENDING), ('rank', ASCENDING)])
    d.watchlist.create_index([('mmsis', ASCENDING), ('date', DESCENDING)])
    d.alerts.create_index([('date', ASCENDING), ('t', DESCENDING)])
    d.positions.create_index([('loc', '2dsphere')])
    d.positions.create_index('ingested_at', expireAfterSeconds=7*86400)
    d.vessel_state.create_index([('ts', DESCENDING)])     # /api/live tìm bản tin mới nhất


def load_web_day(day, d=None):
    """Nạp top WATCH_K của một ngày từ web/data/day/D.json. _id cố định nên chạy lại không sinh bản trùng."""
    d = d if d is not None else db()
    ensure_indexes(d)
    meta = json.loads((WEB/'meta.json').read_text())
    x = json.loads((WEB/'day'/f'{day}.json').read_text())
    ops = []
    for w in x['watch']:
        if w['rank'] > WATCH_K: continue
        v = meta['vessels'].get(w['id'], {})
        doc = dict(date=day, vessel_id=w['id'], name=v.get('n', w['id']), rank=w['rank'], score=w['score'], why=w['why'])
        ops.append(UpdateOne({'_id': f"{day}|{w['id']}"}, {'$set': doc}, upsert=True))
    if ops: d.watchlist.bulk_write(ops, ordered=False)
    return len(ops)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--day')
    ap.add_argument('--all', action='store_true')
    a = ap.parse_args()
    days = sorted(p.stem for p in (WEB/'day').glob('*.json')) if a.all else [a.day]
    print('đã nạp', sum(load_web_day(x) for x in days), 'dòng watchlist,', len(days), 'ngày')


if __name__ == '__main__':
    main()
