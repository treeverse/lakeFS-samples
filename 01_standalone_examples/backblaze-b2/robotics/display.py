"""HTML and SVG rendering for the notebook. No plotting dependency needed."""

from __future__ import annotations

import base64
import csv
import html
import io
import json

ACCENT = "#e8590c"
GOOD = "#2b8a3e"
BAD = "#c92a2a"
MUTED = "#868e96"

_CSS = """<style>
.rb table{border-collapse:collapse;font-size:13px;margin:6px 0}
.rb th,.rb td{border:1px solid #dee2e6;padding:4px 8px;text-align:left !important;vertical-align:top}
.rb th{background:#f1f3f5}
.rb tr.hl td{background:#fff4e6}
.rb .ok{color:#2b8a3e;font-weight:600}.rb .bad{color:#c92a2a;font-weight:600}
.rb code{font-size:12px}
.rb .row{display:flex;gap:18px;flex-wrap:wrap;align-items:flex-start}
.rb .card{border:1px solid #dee2e6;border-radius:6px;padding:8px 10px}
.rb .big{font-size:28px;font-weight:700}
.rb .q{font-size:26px;color:#adb5bd;font-weight:700}
</style>"""


def show(fragment: str):
    from IPython.display import HTML, display
    display(HTML(_CSS + f'<div class="rb">{fragment}</div>'))


def esc(x) -> str:
    return html.escape(str(x))


def link(text: str, url: str) -> str:
    return f'<a href="{esc(url)}" target="_blank">{esc(text)}</a>'


def ok(flag: bool, yes="yes", no="no") -> str:
    return f'<span class="ok">✔ {yes}</span>' if flag else f'<span class="bad">✘ {no}</span>'


def table(rows: list[dict], columns: list[str] | None = None, highlight=None, raw: set | None = None) -> str:
    if not rows:
        return "<p><em>(none)</em></p>"
    columns = columns or list(rows[0].keys())
    raw = raw or set()
    head = "".join(f"<th>{esc(c)}</th>" for c in columns)
    body = []
    for r in rows:
        cls = ' class="hl"' if highlight and highlight(r) else ""
        cells = "".join(f"<td>{r.get(c, '') if c in raw else esc(r.get(c, ''))}</td>" for c in columns)
        body.append(f"<tr{cls}>{cells}</tr>")
    return f"<table><tr>{head}</tr>{''.join(body)}</table>"


def kv(d: dict, raw: set | None = None) -> str:
    return table([{"": k, "value": v} for k, v in d.items()], ["", "value"], raw={"value"} if raw else None)


def clip(gif: bytes, caption: str, width: int = 384) -> str:
    b64 = base64.b64encode(gif).decode()
    return (f'<div class="card"><img src="data:image/gif;base64,{b64}" width="{width}" '
            f'style="image-rendering:pixelated"/><div><small>{caption}</small></div></div>')


def row(*parts: str) -> str:
    return '<div class="row">' + "".join(parts) + "</div>"


def json_block(obj, changed: set | None = None) -> str:
    changed = changed or set()
    lines = ["{"]
    keys = sorted(obj)
    for i, k in enumerate(keys):
        comma = "," if i < len(keys) - 1 else ""
        text = esc(f'  "{k}": {json.dumps(obj[k])}{comma}')
        lines.append(f'<span style="background:#ffe8cc">{text}</span>' if k in changed else text)
    lines.append("}")
    return '<pre style="font-size:12px;margin:0">' + "\n".join(lines) + "</pre>"


def label_diff(before: dict, after: dict, left="C1 / v1", right="correction branch") -> str:
    changed = {k for k in set(before) | set(after) if before.get(k) != after.get(k)}
    return row(f'<div class="card"><b>{esc(left)}</b>{json_block(before, changed)}</div>',
               f'<div class="card"><b>{esc(right)}</b>{json_block(after, changed)}</div>')


def _rows(telemetry: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(telemetry.decode())))


def timeline(telemetry: bytes, cutoff: float, events: list | None = None, end_s: float = 20.0,
             title: str = "", width: int = 640, height: int = 204) -> str:
    """Speed and obstacle distance over time, the decision cutoff, and (optionally) operator events."""
    rows = _rows(telemetry)
    left, right, top, bottom = 44, 44, 40, 30
    pw, ph = width - left - right, height - top - bottom
    X = lambda t: left + pw * t / end_s  # noqa: E731
    Ys = lambda v: top + ph * (1 - min(v, 2.5) / 2.5)  # noqa: E731
    Yo = lambda v: top + ph * (1 - min(v, 5.0) / 5.0)  # noqa: E731
    parts = [f'<svg width="{width}" height="{height}" xmlns="http://www.w3.org/2000/svg" '
             f'style="font-family:sans-serif;font-size:11px;background:#fff">']
    parts.append(f'<text x="{left}" y="14" font-weight="600">{esc(title)}</text>')
    parts.append(f'<rect x="{left}" y="{top}" width="{pw}" height="{ph}" fill="none" stroke="#ced4da"/>')
    for e in events or []:
        if e["type"] == "takeover":
            end = next((x["t_s"] for x in events if x["type"] == "release"), end_s)
            parts.append(f'<rect x="{X(e["t_s"]):.1f}" y="{top}" width="{X(end) - X(e["t_s"]):.1f}" '
                         f'height="{ph}" fill="{ACCENT}" fill-opacity="0.14"/>')
            parts.append(f'<line x1="{X(e["t_s"]):.1f}" x2="{X(e["t_s"]):.1f}" y1="{top}" y2="{top + ph}" '
                         f'stroke="{ACCENT}" stroke-width="2"/>')
            parts.append(f'<text x="{X(e["t_s"]) + 6:.1f}" y="{top + ph * 0.55:.1f}" fill="{ACCENT}" '
                         f'font-weight="600">operator takeover</text>')
            parts.append(f'<text x="{X(e["t_s"]) + 6:.1f}" y="{top + ph * 0.55 + 13:.1f}" fill="{ACCENT}">'
                         f'{esc(e["event_id"])} · {e["t_s"]} s</text>')
    parts.append(f'<line x1="{X(cutoff):.1f}" x2="{X(cutoff):.1f}" y1="{top - 4}" y2="{top + ph}" '
                 f'stroke="#f08c00" stroke-dasharray="4 3" stroke-width="2"/>')
    parts.append(f'<text x="{X(cutoff) - 4:.1f}" y="{top + ph + 24}" text-anchor="end" fill="#f08c00">'
                 f'prediction cutoff {cutoff} s</text>')
    for key, Y, color in (("obstacle_m", Yo, MUTED), ("speed_mps", Ys, "#1c7ed6")):
        pts = " ".join(f'{X(float(r["t_s"])):.1f},{Y(float(r[key])):.1f}' for r in rows)
        parts.append(f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="1.6"/>')
    for t in range(0, int(end_s) + 1, 2):
        parts.append(f'<text x="{X(t):.1f}" y="{top + ph + 12}" text-anchor="middle" fill="{MUTED}">{t}s</text>')
    parts.append(f'<text x="{left - 4}" y="{top + 8}" text-anchor="end" fill="#1c7ed6">2.5</text>'
                 f'<text x="{left - 4}" y="{top + ph}" text-anchor="end" fill="#1c7ed6">0</text>'
                 f'<text x="{left + pw + 4}" y="{top + 8}" fill="{MUTED}">5 m</text>'
                 f'<text x="{left + pw + 4}" y="{top + ph}" fill="{MUTED}">0</text>')
    parts.append(f'<text x="{left}" y="29"><tspan fill="#1c7ed6">— speed m/s (left axis)</tspan>'
                 f'   <tspan fill="{MUTED}">— obstacle distance (right axis)</tspan></text>')
    parts.append("</svg>")
    return "".join(parts)


def matrix(m: dict | None, partial: dict | None = None) -> str:
    """The 2x2 table. With `partial`, only the two cells first compared are filled."""
    cells = (m or {}).get("cells") or partial or {}

    def cell(key):
        c = cells.get(key)
        if not c:
            return '<td style="text-align:center"><span class="q">?</span></td>'
        return (f'<td style="text-align:center"><div class="big">{round(100 * c["accuracy"])}%</div>'
                f'<small>{c["correct"]}/{c["total"]} · run <code>{esc(c["run_id"])}</code></small></td>')

    return (f'<table><tr><th>Predictor</th><th>Original labels <code>v1</code></th>'
            f'<th>Corrected labels <code>v2</code></th></tr>'
            f'<tr><td><b>A</b> stall time only</td>{cell("A/v1")}{cell("A/v2")}</tr>'
            f'<tr><td><b>B</b> stall time and obstruction</td>{cell("B/v1")}{cell("B/v2")}</tr></table>')


def sparkline(values: list[float], width: int = 360, height: int = 60, color: str = "#1c7ed6") -> str:
    hi = max(values) or 1
    pts = " ".join(f"{width * i / (len(values) - 1):.1f},{height - 4 - (height - 8) * v / hi:.1f}"
                   for i, v in enumerate(values))
    return (f'<svg width="{width}" height="{height}"><polyline points="{pts}" fill="none" '
            f'stroke="{color}" stroke-width="1.6"/></svg>')
