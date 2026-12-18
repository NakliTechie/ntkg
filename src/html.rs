//! Single-file, zero-server, zero-CDN offline HTML Explorer export (`ntkg export-html`).
//!
//! Embeds a bounded JSON snapshot of facts, edges, conflicts, and stats into a standalone HTML
//! document with strict `<`/`>`/`&`/U+2028/U+2029 script-context escaping and `textContent`-only
//! DOM rendering (no `innerHTML` on store data).

use std::io::Write;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{Ntkg, ITEM_COLS};

const MAX_HTML_ROWS: usize = 5_000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HtmlExportReport {
    pub items_exported: usize,
    pub edges_exported: usize,
    pub conflicts_exported: usize,
    pub truncated: bool,
}

/// Escape JSON for safe embedding inside `<script type="application/json">...</script>`.
fn escape_json_for_html_script(raw_json: &str) -> String {
    let mut out = String::with_capacity(raw_json.len() + 32);
    for ch in raw_json.chars() {
        match ch {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out
}

impl Ntkg {
    /// Export a self-contained offline HTML Explorer (provenance quotes, conflict review queue,
    /// lineage links, and bi-temporal filter controls) with zero server and zero external assets.
    pub fn export_html<W: Write>(&self, mut writer: W) -> Result<HtmlExportReport> {
        let stats = self.stats()?;
        let conflicts = self.conflicts(None, 200)?;

        let sql = format!(
            "SELECT {ITEM_COLS} FROM memory_items ORDER BY recorded_at DESC, id ASC LIMIT ?1"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut items = Vec::new();
        for row in stmt.query_map([MAX_HTML_ROWS as i64 + 1], crate::row_to_item)? {
            items.push(row?);
        }
        let truncated = items.len() > MAX_HTML_ROWS;
        items.truncate(MAX_HTML_ROWS);

        let mut estmt = self.conn.prepare(
            "SELECT from_id, rel_type, to_id, effective_from, retired_at,
                    recorded_at, retired_recorded_at, source_doc_id, source_quote, qualifiers
               FROM memory_edges ORDER BY id ASC LIMIT ?1",
        )?;
        let mut edges = Vec::new();
        for row in estmt.query_map([MAX_HTML_ROWS as i64], crate::row_to_edge)? {
            edges.push(row?);
        }

        let payload = json!({
            "version": env!("CARGO_PKG_VERSION"),
            "stats": stats,
            "items": items,
            "edges": edges,
            "conflicts": conflicts.groups,
            "truncated": truncated,
        });
        let safe_json = escape_json_for_html_script(&serde_json::to_string(&payload)?);

        write!(
            writer,
            r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>ntkg Explorer</title>
<style>
:root{{--bg:#0b0f17;--card:#111827;--border:#1f2937;--fg:#e5e7eb;--muted:#9ca3af;--accent:#38bdf8;--warn:#f59e0b;--ok:#22c55e;--bad:#ef4444;}}
*{{box-sizing:border-box;}}
body{{margin:0;background:var(--bg);color:var(--fg);font:14px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;}}
header{{padding:16px 24px;border-bottom:1px solid var(--border);display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;}}
h1{{margin:0;font-size:18px;letter-spacing:-0.01em;}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:10px;padding:16px 24px;}}
.kpi{{background:var(--card);border:1px solid var(--border);border-radius:8px;padding:10px 12px;}}
.kpi .v{{font-size:20px;font-weight:700;}}
.kpi .k{{font-size:11px;color:var(--muted);text-transform:uppercase;}}
.controls{{display:flex;gap:8px;flex-wrap:wrap;padding:0 24px 16px;}}
input,select,button{{background:var(--card);color:var(--fg);border:1px solid var(--border);border-radius:6px;padding:7px 10px;font-size:13px;}}
button{{cursor:pointer;}}
button.active{{border-color:var(--accent);color:var(--accent);}}
main{{padding:0 24px 32px;display:grid;gap:10px;}}
.card{{background:var(--card);border:1px solid var(--border);border-radius:8px;padding:14px;}}
.meta{{display:flex;gap:8px;flex-wrap:wrap;font-size:12px;color:var(--muted);margin-bottom:6px;}}
.pill{{padding:2px 7px;border-radius:999px;border:1px solid var(--border);font-size:11px;}}
.pill.active{{border-color:var(--ok);color:var(--ok);}}
.pill.pending{{border-color:var(--warn);color:var(--warn);}}
.pill.rejected{{border-color:var(--bad);color:var(--bad);}}
.quote{{margin-top:8px;padding:8px 10px;border-left:3px solid var(--accent);background:#0f172a;font-size:12px;color:#cbd5e1;white-space:pre-wrap;}}
.body{{white-space:pre-wrap;margin:6px 0;}}
</style>
</head>
<body>
<header>
  <h1>ntkg Explorer (offline)</h1>
  <div id="ver" style="color:var(--muted);font-size:12px;"></div>
</header>
<section class="kpis" id="kpis"></section>
<section class="controls">
  <button id="tab-facts" class="active">Facts</button>
  <button id="tab-conflicts">Conflicts</button>
  <button id="tab-edges">Edges</button>
  <input id="q" placeholder="Search title, body, id, quote..." style="min-width:220px;flex:1;"/>
  <select id="scope"><option value="">All scopes</option></select>
  <select id="status">
    <option value="">All statuses</option>
    <option value="active">active</option>
    <option value="pending">pending</option>
    <option value="rejected">rejected</option>
  </select>
  <label style="font-size:12px;color:var(--muted);display:flex;align-items:center;gap:4px;">Valid as of <input id="asof" type="date"/></label>
  <label style="font-size:12px;color:var(--muted);display:flex;align-items:center;gap:4px;">Known as of <input id="known" type="date"/></label>
</section>
<main id="list"></main>
<script id="ntkg-data" type="application/json">{safe_json}</script>
<script>
const DATA = JSON.parse(document.getElementById('ntkg-data').textContent);
document.getElementById('ver').textContent = 'ntkg v' + DATA.version + (DATA.truncated ? ' (truncated to 5,000 rows)' : '');
const kpis = [
  ['Active', DATA.stats.active_items],
  ['Pending', DATA.stats.pending_items],
  ['Retired', DATA.stats.retired_items],
  ['Conflicts', DATA.stats.open_conflicts],
  ['Edges', DATA.stats.edges],
  ['Sources', DATA.stats.sources],
  ['Compaction', (DATA.stats.compaction_ratio * 100).toFixed(1) + '%'],
];
const kpiEl = document.getElementById('kpis');
kpis.forEach(([k, v]) => {{
  const d = document.createElement('div'); d.className = 'kpi';
  const ve = document.createElement('div'); ve.className = 'v'; ve.textContent = String(v);
  const ke = document.createElement('div'); ke.className = 'k'; ke.textContent = k;
  d.append(ve, ke); kpiEl.append(d);
}});
const scopes = Array.from(new Set(DATA.items.map(i => i.scope))).sort();
const scopeSel = document.getElementById('scope');
scopes.forEach(sc => {{ const o = document.createElement('option'); o.value = sc; o.textContent = sc; scopeSel.append(o); }});
let tab = 'facts';
const setTab = (t) => {{
  tab = t;
  ['facts','conflicts','edges'].forEach(n => document.getElementById('tab-'+n).classList.toggle('active', n === t));
  render();
}};
document.getElementById('tab-facts').onclick = () => setTab('facts');
document.getElementById('tab-conflicts').onclick = () => setTab('conflicts');
document.getElementById('tab-edges').onclick = () => setTab('edges');
['q','scope','status','asof','known'].forEach(id => document.getElementById(id).oninput = render);

function render() {{
  const root = document.getElementById('list');
  root.replaceChildren();
  const q = document.getElementById('q').value.trim().toLowerCase();
  const sc = scopeSel.value;
  const st = document.getElementById('status').value;
  const asof = document.getElementById('asof').value;
  const known = document.getElementById('known').value ? document.getElementById('known').value + 'T23:59:59Z' : '';

  const itemScope = new Map(DATA.items.map(i => [i.id, i.scope]));
  const bitemporalVisible = (eff, ret, rec, retRec) => {{
    if (asof && eff > asof) return false;
    if (known && rec > known) return false;
    if (ret) {{
      if (asof && known) {{
        const aliveValid = ret > asof;
        const aliveKnown = Boolean(retRec && retRec > known);
        if (!aliveValid && !aliveKnown) return false;
      }} else if (asof) {{
        if (ret <= asof) return false;
      }} else if (known) {{
        if (!retRec || retRec <= known) return false;
      }}
    }}
    return true;
  }};

  if (tab === 'conflicts') {{
    const filtered = DATA.conflicts.filter(g => {{
      if (sc && g.scope !== sc) return false;
      if (q) {{
        const hay = (g.scope + ' ' + g.category + ' ' + g.subject_key + ' ' + g.items.map(i => i.id + ' ' + i.title + ' ' + i.body).join(' ')).toLowerCase();
        if (!hay.includes(q)) return false;
      }}
      return true;
    }});
    if (!filtered.length) {{ const p = document.createElement('div'); p.className='card'; p.textContent='No matching open conflicts.'; root.append(p); return; }}
    filtered.forEach(g => {{
      const c = document.createElement('div'); c.className='card';
      const h = document.createElement('strong'); h.textContent = g.scope + ' / ' + g.category + ' / ' + g.subject_key + ' (' + g.items.length + ' active)';
      c.append(h);
      g.items.forEach(it => {{
        const p = document.createElement('div'); p.style.marginTop='6px'; p.textContent = '[' + it.id + '] ' + it.title + ' — ' + it.body;
        c.append(p);
      }});
      root.append(c);
    }});
    return;
  }}

  if (tab === 'edges') {{
    const filtered = DATA.edges.filter(e => {{
      if (sc && itemScope.get(e.from_id) !== sc && itemScope.get(e.to_id) !== sc) return false;
      if (!bitemporalVisible(e.effective_from, e.retired_at, e.recorded_at || e.effective_from, e.retired_recorded_at)) return false;
      if (q && !(e.from_id + ' ' + e.rel_type + ' ' + e.to_id).toLowerCase().includes(q)) return false;
      return true;
    }});
    if (!filtered.length) {{ const p = document.createElement('div'); p.className='card'; p.textContent='No matching edges.'; root.append(p); return; }}
    filtered.forEach(e => {{
      const c = document.createElement('div'); c.className='card';
      c.textContent = e.from_id + '  --[' + e.rel_type + ']-->  ' + e.to_id + '  (effective ' + e.effective_from + (e.retired_at ? ' .. ' + e.retired_at : '') + ')';
      root.append(c);
    }});
    return;
  }}

  const filtered = DATA.items.filter(it => {{
    if (sc && it.scope !== sc) return false;
    if (st && it.status !== st) return false;
    if (!bitemporalVisible(it.effective_from, it.retired_at, it.approved_at || it.recorded_at, it.retired_recorded_at)) return false;
    if (q) {{
      const hay = (it.id + ' ' + it.title + ' ' + it.body + ' ' + (it.source_quote || '') + ' ' + (it.subject_key || '')).toLowerCase();
      if (!hay.includes(q)) return false;
    }}
    return true;
  }});

  if (!filtered.length) {{
    const p = document.createElement('div'); p.className='card'; p.textContent='No matching facts.'; root.append(p); return;
  }}

  filtered.forEach(it => {{
    const c = document.createElement('div'); c.className='card';
    const m = document.createElement('div'); m.className='meta';
    const sp = document.createElement('span'); sp.className='pill ' + it.status; sp.textContent = it.status;
    m.append(sp);
    [it.id, it.scope, it.category, it.source_trust, 'eff:' + it.effective_from, 'rec:' + it.recorded_at]
      .concat(it.retired_at ? ['ret:' + it.retired_at] : [])
      .concat(it.replaced_by ? ['replaced_by:' + it.replaced_by] : [])
      .concat(it.decided_by ? ['decided_by:' + it.decided_by] : [])
      .forEach(txt => {{ const s = document.createElement('span'); s.className='pill'; s.textContent = txt; m.append(s); }});
    const t = document.createElement('strong'); t.textContent = it.title;
    const b = document.createElement('div'); b.className='body'; b.textContent = it.body;
    c.append(m, t, b);
    if (it.source_quote || it.source_doc_id) {{
      const qd = document.createElement('div'); qd.className='quote';
      qd.textContent = (it.source_doc_id ? '[' + it.source_doc_id + '] ' : '') + (it.source_quote || '');
      c.append(qd);
    }}
    root.append(c);
  }});
}}
render();
</script>
</body>
</html>
"#
        )?;

        Ok(HtmlExportReport {
            items_exported: items.len(),
            edges_exported: edges.len(),
            conflicts_exported: conflicts.groups.len(),
            truncated,
        })
    }
}
