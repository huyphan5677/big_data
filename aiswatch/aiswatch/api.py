"""Phục vụ trang giám sát (web/) và API đọc MongoDB trên cùng một cổng."""
import json, os
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from .config import DATA
from . import serving


class Handler(SimpleHTTPRequestHandler):
    def send_json(self, value, code=200):
        body = json.dumps(value, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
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
        return super().do_GET()


def main():
    host, port = os.environ.get('BIND', '0.0.0.0'), int(os.environ.get('PORT_VIZ', '8501'))
    srv = ThreadingHTTPServer((host, port), partial(Handler, directory=str(DATA/'web')))
    srv.db = serving.db()
    print('phục vụ', host, port, flush=True)
    srv.serve_forever()


if __name__ == '__main__':
    main()
