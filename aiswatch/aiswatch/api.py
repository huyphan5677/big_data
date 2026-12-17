"""Phục vụ trang giám sát (web/) và API đọc MongoDB trên cùng một cổng."""
import json, os
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from .config import DATA
from . import serving

LIVE_WINDOW_S = 3600   # /api/live: bỏ tàu im lặng quá 1 giờ (giờ của bản tin)


class Handler(SimpleHTTPRequestHandler):
    def end_headers(self):
        # Không để trình duyệt giữ bản cũ: file dữ liệu đổi nội dung nhưng giữ nguyên tên
        self.send_header('Cache-Control', 'no-store')
        super().end_headers()

    def send_json(self, value, code=200):
        body = json.dumps(value, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        day = q.get('day', [''])[0]
        if u.path == '/healthz': return self.send_json(dict(ok=True))
        if u.path == '/api/watchlist':
            return self.send_json(list(self.server.db.watchlist.find({'date': day}, {'_id': 0}).sort('rank', 1).limit(100)))
        if u.path == '/api/alerts':
            return self.send_json(list(self.server.db.alerts.find({'date': day}, {'_id': 0}).sort('t', -1).limit(200)))
        if u.path == '/api/live':
            return self.send_json(live_positions(self.server.db))
        return super().do_GET()


def live_positions(d, window_s=LIVE_WINDOW_S):
    """Vị trí mới nhất của mỗi tàu do Spark Streaming ghi vào vessel_state.

    Lấy theo giờ của bản tin (ts), không theo giờ máy: khi phát lại ngày cũ, ts là giờ trong quá khứ.
    Chỉ giữ tàu có bản tin trong window_s giây trước bản tin mới nhất, để tàu đã rời vùng không đứng yên trên bản đồ.
    """
    newest = d.vessel_state.find_one({}, {'ts': 1}, sort=[('ts', -1)])
    if not newest: return dict(t=None, vessels=[])
    rows = d.vessel_state.find({'ts': {'$gte': newest['ts']-window_s}}, {'ts': 1, 'lat': 1, 'lon': 1})
    return dict(t=newest['ts'], vessels=[dict(id=r['_id'], t=r['ts'], lat=r['lat'], lon=r['lon']) for r in rows])


def main():
    host, port = os.environ.get('BIND', '0.0.0.0'), int(os.environ.get('PORT_VIZ', '8501'))
    srv = ThreadingHTTPServer((host, port), partial(Handler, directory=str(DATA/'web')))
    srv.db = serving.db()
    print('phục vụ', host, port, flush=True)
    srv.serve_forever()


if __name__ == '__main__':
    main()
