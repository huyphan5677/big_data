"""Sửa XSS ở tên tàu và thêm khung cảnh báo trực tiếp đọc /api/alerts."""
from pathlib import Path
p = Path('web/index.html')
s = p.read_text(encoding='utf-8')
if 'function esc(' not in s:
    helper = "const esc = s => String(s ?? '').replace(/[&<>\"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','\"':'&quot;',\"'\":'&#39;'}[c]));\n"
    s = s.replace('${v.n}', '${esc(v.n)}').replace('<script>\n', '<script>\n'+helper.replace('const esc = s =>', 'function esc(s) { return').replace("[c]));\n", "[c])); }\n"), 1)
live = """<div id="live-alerts" style="position:fixed;right:396px;top:68px;width:300px;max-height:40vh;overflow:auto;z-index:20;background:rgba(22,29,44,.95);border:1px solid #26304a;border-radius:8px;padding:8px 10px;font-size:12px"><b>Cảnh báo trực tiếp (Kafka → Spark → MongoDB)</b><div id="live-list" class="hint">Đang chờ…</div></div>
<script>
async function pollLive() {
  try {
    if (typeof DAY === 'undefined' || !DAY) return;
    const rows = await (await fetch(`/api/alerts?day=${encodeURIComponent(DAY.date)}`)).json(); const box = document.getElementById('live-list');
    box.replaceChildren(...rows.slice(0, 30).map(a => { const d = document.createElement('div'); d.style.margin = '4px 0';
      const when = new Date(a.t*1000).toISOString().slice(11, 16); const what = a.type === 'gate' ? `qua ${a.gate} (${a.dir === 'out' ? 'ra' : 'vào'})` : `mất tín hiệu ${a.hours} giờ`;
      d.textContent = `${when} · #${a.rank} ${a.name}: ${what}`; return d; }));
    if (!rows.length) box.textContent = 'Chưa có cảnh báo cho ngày này';
  } catch (e) { console.warn('Không đọc được cảnh báo', e); }
}
setInterval(pollLive, 3000); pollLive();
</script>
"""
if 'id="live-alerts"' not in s: s = s.replace('</body>', live+'</body>')
p.write_text(s, encoding='utf-8')
print('đã sửa web/index.html')
