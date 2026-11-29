// Buys Per Minute Volume Scanner dashboard — refreshes every 10 s, no build step.
const $ = (s) => document.querySelector(s);
const LEVEL = { 1: ["🟡", "Wake"], 2: ["🟢", "Confirmed"], 3: ["🔥", "Acceleration"] };
let selected = null;
let chart, priceSeries, volSeries, baseSeries;

const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
function usd(v) {
  if (v == null) return "–";
  const a = Math.abs(v);
  if (a >= 1e6) return "$" + (v / 1e6).toFixed(2) + "M";
  if (a >= 1e3) return "$" + (v / 1e3).toFixed(1) + "k";
  return "$" + Math.round(v);
}
const pct = (v) => (v == null ? "–" : (v > 0 ? "+" : "") + v.toFixed(0) + "%");
const cls = (v) => (v == null ? "muted" : v >= 0 ? "up" : "down");
function ago(ts) {
  const m = Math.max(0, Math.floor((Date.now() / 1000 - ts) / 60));
  return m < 60 ? `${m} min ago` : `${Math.floor(m / 60)}h${String(m % 60).padStart(2, "0")} ago`;
}
function age(h) {
  if (h == null) return "–";
  return h < 1 ? `${Math.round(h * 60)} min` : `${Math.floor(h)}h${String(Math.round((h % 1) * 60)).padStart(2, "0")}`;
}
async function api(path, opts) {
  const r = await fetch(path, opts);
  if (!r.ok) throw new Error((await r.json().catch(() => ({}))).detail || r.statusText);
  return r.json();
}
const img = (src) => (src ? `<img src="${esc(src)}" alt="" loading="lazy">` : `<span class="noimg" aria-hidden="true"></span>`);

// ---------- state / top bar ----------
async function loadState() {
  const s = await api("/api/state");
  $("#m-tokens").textContent = s.tokens;
  $("#m-corrected").textContent = s.corrected;
  $("#m-mig").textContent = s.migrations_1h;
  const a = s.alerts_24h;
  $("#m-alerts").textContent = `${a["1"] || 0} · ${a["2"] || 0} · ${a["3"] || 0}`;
  const now = Date.now() / 1000;
  $("#sources").innerHTML = Object.entries(s.sources).map(([name, x]) => {
    if (name === "Telegram" && !s.telegram.configured) return "";
    const fresh = x.ok && now - x.ok < 180;
    const recentErr = x.err && (!x.ok || x.err[0] > x.ok);
    const state = recentErr ? "err" : fresh ? "ok" : "idle";
    const tip = recentErr ? x.err[1] : x.ok ? `last OK ${Math.round(now - x.ok)} s ago` : "waiting";
    const label = name === "RPC" ? s.rpc
      : name === "Telegram" ? `Telegram → ${s.telegram.group ? s.telegram.group + (s.telegram.topic ? " (topic)" : "") : "private chat"}`
      : name;
    return `<span class="src ${state}" title="${esc(tip)}"><span class="dot"></span>${esc(label)}</span>`;
  }).join("");
  const pb = $("#pause-btn");
  pb.textContent = s.paused ? "Paused · resume" : "Pause alerts";
  pb.classList.toggle("paused", s.paused);
  if (document.activeElement !== $("#level")) $("#level").value = String(s.min_level);
  const b = $("#tg-banner");
  if (!s.telegram.configured) {
    b.hidden = false;
    b.innerHTML = "Telegram not set: paste the BotFather token in <code>.env</code> (TELEGRAM_BOT_TOKEN=…) and restart the bot.";
  } else if (!s.telegram.linked) {
    b.hidden = false;
    b.innerHTML = `Telegram almost ready: open <b>@${esc(s.telegram.username || "your bot")}</b> in Telegram and send <code>/start</code>.`;
  } else if (s.telegram.error && now - (s.sources.Telegram.ok || 0) > 120) {
    // A single dropped connection is normal: only warn when Telegram is silent for 2 min.
    b.hidden = false;
    b.textContent = "Telegram error: " + s.telegram.error;
  } else b.hidden = true;
}

// ---------- alerts ----------
async function loadAlerts() {
  const rows = await api("/api/alerts?limit=100");
  if (!rows.length) return;
  $("#alerts").innerHTML = rows.map((a) => {
    const m = a.metrics;
    const [icon, name] = LEVEL[a.level];
    return `<article class="alert ${a.mint === selected ? "sel" : ""}" data-mint="${esc(a.mint)}">
      <div class="alert-top">${img(a.image)}<span class="alert-sym">$${esc(a.symbol)}</span>
        <span class="badge l${a.level}">${icon} ${name}</span>
        <span class="alert-time">${ago(a.ts)}${a.sent_telegram ? " · sent" : ""}</span></div>
      <div class="alert-body">
        <div class="kv"><span class="k">MC</span><span class="v">${usd(a.mcap)}</span></div>
        <div class="kv"><span class="k">Correction</span><span class="v">−${Math.round(m.correction_pct)}%</span></div>
        <div class="kv"><span class="k">From low</span><span class="v">${pct(m.bounce_pct)}</span></div>
        <div class="kv"><span class="k">Vol 5 min</span><span class="v">${usd(m.w?.[0])} · ${m.mult?.[0]}x</span></div>
        <div class="kv"><span class="k">Vol 15 min</span><span class="v">${usd(m.vol15)} · ${m.mult15}x</span></div>
        ${m.since_call_pct != null
          ? `<div class="kv"><span class="k">Since the 🟡 call</span><span class="v ${cls(m.since_call_pct)}">${pct(m.since_call_pct)} (${m.call_ago_min} min)</span></div>`
          : `<div class="kv"><span class="k">Buys / sells</span><span class="v">${m.buys5 ?? "–"} / ${m.sells5 ?? "–"}</span></div>`}
      </div>
      <div class="result">Result:
        <span>15 min <b class="${cls(a.ret_15m)}">${pct(a.ret_15m)}</b></span>
        <span>max 1 h <b class="${cls(a.max_ret_1h)}">${pct(a.max_ret_1h)}</b></span>
        <span>1 h <b class="${cls(a.ret_1h)}">${pct(a.ret_1h)}</b></span>
        <span>4 h <b class="${cls(a.ret_4h)}">${pct(a.ret_4h)}</b></span>
        ${a.ret_now != null ? `<span>now <b class="${cls(a.ret_now)}">${pct(a.ret_now)}</b></span>` : ""}
        ${a.milestone ? `<span>🚀 <b class="up">+${a.milestone}%</b> reached</span>` : ""}
      </div></article>`;
  }).join("");
  if (!selected) select(rows[0].mint);
}

// ---------- watch list / filtered ----------
async function loadWatch() {
  const rows = await api("/api/watch");
  $("#watch").innerHTML = rows.length ? rows.map((r) => `<tr data-mint="${esc(r.mint)}">
      <td><span class="tok">${img(r.image)}${esc(r.symbol || r.mint.slice(0, 6))}${r.level ? " " + LEVEL[r.level][0] : ""}</span></td>
      <td class="r num">${usd(r.mcap)}</td>
      <td class="r num">−${Math.round(r.correction_pct)}%</td>
      <td class="r num ${cls(r.bounce_pct)}">${pct(r.bounce_pct)}</td>
      <td class="r"><span class="mults">${(r.mult || []).map((x) => `<span class="mult ${x >= 3 ? "vhot" : x >= 1.5 ? "hot" : ""}">${x}x</span>`).join("")}</span></td>
      <td class="r num">${age(r.age_h)}</td>
      <td class="muted">${esc(r.reason)}</td></tr>`).join("")
    : `<tr><td colspan="7" class="muted">No token past a 50% correction yet. The list fills up after about an hour.</td></tr>`;
  const f = await api("/api/filtered");
  $("#filtered").innerHTML = f.length ? f.map((x) => `<div class="frow" data-mint="${esc(x.mint)}">
      <span>${x.would_be ? LEVEL[x.would_be][0] : ""} $${esc(x.symbol)}</span><span class="why">${esc(x.reason)}</span>
      <span class="muted" style="margin-left:auto">${ago(x.ts)}</span></div>`).join("")
    : `<p class="empty">Nothing filtered yet.</p>`;
}

// ---------- chart ----------
function initChart() {
  const el = $("#chart");
  chart = LightweightCharts.createChart(el, {
    autoSize: true,
    layout: { background: { color: "transparent" }, textColor: "#a8a8a8", fontFamily: "IBM Plex Sans" },
    grid: { vertLines: { color: "#262626" }, horzLines: { color: "#262626" } },
    timeScale: { timeVisible: true, secondsVisible: false, borderColor: "#3a3a3a" },
    rightPriceScale: { borderColor: "#3a3a3a", scaleMargins: { top: 0.08, bottom: 0.35 } },
    localization: { priceFormatter: (p) => (p < 0.001 ? p.toExponential(2) : p.toPrecision(4)) },
  });
  volSeries = chart.addHistogramSeries({ priceScaleId: "vol", color: "#5b6573", priceFormat: { type: "volume" } });
  chart.priceScale("vol").applyOptions({ scaleMargins: { top: 0.7, bottom: 0 } });
  baseSeries = chart.addLineSeries({ priceScaleId: "vol", color: "#d9b64a", lineWidth: 1, lineStyle: 2, lastValueVisible: false, priceLineVisible: false });
  priceSeries = chart.addLineSeries({ color: "#73c3e6", lineWidth: 2 });
}

async function select(mint) {
  selected = mint;
  document.querySelectorAll(".alert").forEach((e) => e.classList.toggle("sel", e.dataset.mint === mint));
  let d;
  try { d = await api(`/api/token/${mint}`); } catch (e) {
    $("#chart-title").textContent = "Token no longer tracked";
    $("#chart-links").innerHTML = ""; $("#chart-metrics").innerHTML = "";
    priceSeries.setData([]); volSeries.setData([]); baseSeries.setData([]);
    return;
  }
  $("#chart-title").textContent = "$" + (d.symbol || mint.slice(0, 6));
  $("#chart-links").innerHTML = `<a href="${esc(d.url || "https://dexscreener.com/solana/" + mint)}" target="_blank" rel="noopener">DexScreener</a>
    <a href="https://solscan.io/token/${esc(mint)}" target="_blank" rel="noopener">Solscan</a>
    <a href="#" id="copy-ca">Copy CA</a>`;
  $("#copy-ca").onclick = (e) => { e.preventDefault(); navigator.clipboard.writeText(mint); e.target.textContent = "Copied"; };
  priceSeries.setData(d.price);
  const base = d.eval?.m?.baseline;
  volSeries.setData(d.volume.map((v) => ({ ...v, color: base && v.value >= 3 * base ? "#d98a3a" : base && v.value >= 2 * base ? "#b8a24a" : "#4f5865" })));
  baseSeries.setData(base && d.volume.length ? [{ time: d.volume[0].time, value: base }, { time: d.volume.at(-1).time, value: base }] : []);
  priceSeries.setMarkers(d.alerts.map((a) => ({
    time: Math.floor(a.ts / 300) * 300, position: "belowBar", shape: "arrowUp",
    color: a.level === 3 ? "#e8743b" : a.level === 2 ? "#5fd08a" : "#e8c94e", text: LEVEL[a.level][1],
  })));
  chart.timeScale().fitContent();
  const m = d.eval?.m || {};
  const cells = [
    ["Status", d.eval?.reason || "–"], ["Market cap", usd(m.mcap)], ["Liquidity", usd(m.liq)],
    ["High (MC)", usd(m.ath_mcap)], ["Correction", m.correction_pct != null ? `−${Math.round(m.correction_pct)}%` : "–"],
    ["From low", pct(m.bounce_pct)], ["Normal 5 min", usd(m.baseline)], ["Last 5 min", m.w ? `${usd(m.w[0])} · ${m.mult[0]}x` : "–"],
    ["Last 15 min", m.vol15 != null ? `${usd(m.vol15)} · ${m.mult15}x` : "–"], ["Last hour", m.vol60 != null ? `${usd(m.vol60)} · ${m.mult60}x` : "–"],
    ["Avg trade", usd(m.avg_trade)], ["Unique buyers 15m", m.buyers15 ?? "–"],
    ["Mint / Freeze", m.mint_auth == null ? "not checked" : `${m.mint_auth ? "❌" : "✅"} / ${m.freeze_auth ? "❌" : "✅"}`],
    ["Top 10", m.top10 != null ? m.top10 + "%" : "–"], ["Pair age", age(m.age_h)],
  ];
  $("#chart-metrics").innerHTML = cells.map(([k, v]) => `<div class="metric"><div class="k">${k}</div><div class="v">${esc(v)}</div></div>`).join("");
}

// ---------- events ----------
document.addEventListener("click", (e) => {
  const row = e.target.closest("[data-mint]");
  if (row && !e.target.closest("a")) select(row.dataset.mint);
});
$("#pause-btn").onclick = async () => { await api("/api/pause", { method: "POST" }); loadState(); };
$("#level").onchange = async (e) => {
  await api("/api/level", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ level: Number(e.target.value) }) });
};
$("#tg-test").onclick = async (e) => {
  const b = e.target;
  try { await api("/api/telegram/test", { method: "POST" }); b.textContent = "Sent ✓"; }
  catch (err) { b.textContent = "Failed"; alert(err.message); }
  setTimeout(() => (b.textContent = "Test Telegram"), 3000);
};

async function refresh() {
  try { await Promise.all([loadState(), loadAlerts(), loadWatch()]); } catch (e) { console.error(e); }
}
initChart();
refresh();
setInterval(refresh, 10000);
setInterval(() => selected && select(selected), 30000);
