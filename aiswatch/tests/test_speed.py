import json, threading, time
import pytest
from aiswatch import replay as R
from aiswatch.stream import prepare_run, starting_offsets


class Col:
    def __init__(self, *docs): self.docs, self.deleted = list(docs), []
    def find_one(self, q): return next((x for x in self.docs if all(isinstance(v, dict) or x.get(k) == v for k, v in q.items())), None)
    def delete_many(self, q): self.deleted.append(q)
    def update_one(self, q, u, upsert=False):
        x = self.find_one({'_id': q['_id']})
        if x is None: x = {'_id': q['_id']}; self.docs.append(x)
        x.update(u['$set'])


class DB:
    def __init__(self):
        self.watchlist, self.control = Col(dict(date='2026-03-29')), Col()
        self.alerts, self.positions, self.vessel_state = Col(), Col(), Col()


@pytest.fixture
def data(tmp_path, monkeypatch):
    (tmp_path/'web/data/day').mkdir(parents=True)
    (tmp_path/'web/data/day/2026-03-30.json').write_text('{}')
    monkeypatch.setattr(R, 'DATA', tmp_path)


def wait(r, *states):
    end = time.time()+5
    while r.status()['state'] not in states:
        assert time.time() < end, r.status()
        time.sleep(0.01)


def sender(day, speed, stop, on_progress):
    on_progress(1, 2, 100)
    stop.wait(5)


def test_replay_waits_for_stream_and_allows_one_run(data):
    d = DB(); r = R.Replay(d, send=sender, poll=0.01)
    run = r.start('2026-03-30', 100)['run']
    time.sleep(0.05)
    assert r.status()['state'] == 'preparing'                     # stream chưa báo ready thì chưa gửi gì
    with pytest.raises(R.ReplayError): r.start('2026-03-30', 100)
    d.control.update_one({'_id': 'replay'}, {'$set': dict(ready=run)})
    wait(r, 'running')
    r.stop(); wait(r, 'stopped')
    assert r.start('2026-03-30', 100)['run'] != run
    r.stop(); wait(r, 'stopped')


def test_replay_rejects_bad_input(data):
    r = R.Replay(DB(), send=sender)
    for day, speed in [('../../etc/passwd', 100), ('2026-03-31', 100), (None, 100), ('2026-03-30', 3), ('2026-03-30', '100')]:
        with pytest.raises(R.ReplayError): r.start(day, speed)


def test_replay_reports_silent_stream(data):
    r = R.Replay(DB(), send=sender, ready_timeout=0.05, poll=0.01)
    r.start('2026-03-30', 100); wait(r, 'error')


def test_prepare_run_resets_once():
    d = DB(); d.control.update_one({'_id': 'replay'}, {'$set': dict(run='a', day='2026-03-30')})
    assert prepare_run(d, d.control.find_one({'_id': 'replay'}), {'0': 5}) == {'0': 5}
    assert d.alerts.deleted == d.positions.deleted == [{'date': '2026-03-30'}] and d.vessel_state.deleted == [{}]
    # Pod khởi động lại giữa lượt: giữ nguyên vị trí bắt đầu, không xoá lần nữa
    assert prepare_run(d, d.control.find_one({'_id': 'replay'}), {'0': 99}) == {'0': 5}
    assert len(d.alerts.deleted) == 1


def test_starting_offsets_after_topic_recreated():
    assert json.loads(starting_offsets({'0': 10, '1': 3}, {'0': 0, '1': 8})) == {'ais.positions': {'0': 0, '1': 3}}
