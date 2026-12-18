"""Điều khiển phát lại từ trang giám sát: mỗi lúc chỉ một lượt, chạy producer trong một luồng nền của pod viz.

Trình tự một lượt: ghi mã lượt (run) vào collection control -> stream.py đặt lại trạng thái rồi ghi ready = run
-> producer gửi bản tin vào Kafka.
"""
import re, threading, time, uuid
from . import producer
from .config import DATA

SPEEDS = (50, 100, 200, 500)
READY_TIMEOUT_S = 180


class ReplayError(Exception):
    """Yêu cầu không hợp lệ; nội dung được hiện cho người dùng."""


class Replay:
    def __init__(self, db, send=producer.replay, ready_timeout=READY_TIMEOUT_S, poll=0.5):
        self.db, self.send, self.ready_timeout, self.poll = db, send, ready_timeout, poll
        self.lock, self.stop_event, self.thread = threading.Lock(), threading.Event(), None
        self.state = dict(state='idle')

    def status(self):
        return dict(self.state)

    def start(self, day, speed):
        if not isinstance(day, str) or not re.fullmatch(r'\d{4}-\d\d-\d\d', day) or not (DATA/f'web/data/day/{day}.json').is_file():
            raise ReplayError('Không có dữ liệu của ngày này')
        if speed not in SPEEDS: raise ReplayError(f'Tốc độ phải là một trong {list(SPEEDS)}')
        if not self.db.watchlist.find_one({'date': {'$lt': day}}):
            raise ReplayError('Ngày này chưa có danh sách theo dõi của ngày hôm trước nên không phát trực tiếp được')
        with self.lock:
            if self.thread and self.thread.is_alive(): raise ReplayError('Đang có một lượt phát, hãy dừng lượt đó trước')
            run = uuid.uuid4().hex[:12]
            self.stop_event = threading.Event()
            self.state = dict(state='preparing', run=run, day=day, speed=speed, sent=0, total=None, t=None)
            self.thread = threading.Thread(target=self._work, args=(run, day, speed, self.stop_event), daemon=True)
            self.thread.start()
        return self.status()

    def stop(self):
        self.stop_event.set()
        return self.status()

    def _set(self, **kw):
        self.state = {**self.state, **kw}      # thay cả dict để status() không bao giờ đọc trạng thái dở dang

    def _work(self, run, day, speed, stop):
        try:
            self.db.control.update_one({'_id': 'replay'}, {'$set': dict(run=run, day=day)}, upsert=True)
            deadline = time.time()+self.ready_timeout
            while (self.db.control.find_one({'_id': 'replay'}) or {}).get('ready') != run:
                if stop.wait(self.poll): return self._set(state='stopped')
                if time.time() > deadline: raise ReplayError('Spark Streaming không phản hồi, kiểm tra pod stream')
            self._set(state='running')
            self.send(day, speed, stop=stop, on_progress=lambda sent, total, ts: self._set(sent=sent, total=total, t=ts))
            self._set(state='stopped' if stop.is_set() else 'done')
        except Exception as exc:
            print('lỗi phát lại:', type(exc).__name__, exc, flush=True)
            self._set(state='error', error=str(exc) if isinstance(exc, ReplayError) else 'Lỗi khi gửi vào Kafka, xem log pod viz')
