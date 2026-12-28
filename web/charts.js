// Hand-written SVG charts (no dependencies). Colors come from CSS classes
// c0..c8 so light/dark palettes swap in CSS; text always uses ink tokens.
import { h, svg, fmtDay, fmtInt } from "./dom.js";

const niceStep = (raw) => {
  const p = Math.pow(10, Math.floor(Math.log10(raw)));
  const f = raw / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p;
};

function topRounded(x, y, w, hgt, r) {
  r = Math.min(r, w / 2, hgt);
  return `M${x},${y + hgt}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + hgt}Z`;
}

// stackedBars renders one column per day with a segment per series.
// series: [{name, cls, values[]}], all values aligned to days.
export function stackedBars({ days, series, fmt, fmtFull = fmtInt, unit = "", height = 240, emptyText = "No data in this range" }) {
  const root = h("div", { class: "chart" });
  const top = h("div", { class: "chart-top" });
  const legend = h("div", { class: "legend" });
  const tableBtn = h("button", { class: "btn ghost sm", type: "button" }, "View as table");
  top.append(legend, tableBtn);
  const plot = h("div", { class: "plot" });
  const tip = h("div", { class: "tip", hidden: true });
  const table = h("div", { class: "table-wrap", hidden: true });
  plot.append(tip);
  root.append(top, plot, table);

  const totals = days.map((_, i) => series.reduce((a, s) => a + (s.values[i] || 0), 0));
  const hasData = totals.some((t) => t > 0);

  if (series.length >= 2) {
    for (const s of series) legend.append(h("span", {}, h("i", { class: "sw " + s.cls }), s.name));
  } else if (series.length === 1) {
    legend.append(h("span", { class: "muted" }, series[0].name));
  }

  // table view: same numbers without hovering
  const t = h("table", { class: "table" });
  t.append(h("thead", {}, h("tr", {}, h("th", {}, "Day"), ...series.map((s) => h("th", { class: "num" }, s.name)), h("th", { class: "num" }, "Total"))));
  const tb = h("tbody");
  days.forEach((d, i) => {
    if (!totals[i]) return;
    tb.append(h("tr", {}, h("td", {}, fmtDay(d)), ...series.map((s) => h("td", { class: "num" }, fmtFull(s.values[i] || 0))), h("td", { class: "num" }, fmtFull(totals[i]))));
  });
  if (!tb.children.length) tb.append(h("tr", {}, h("td", { class: "muted", colspan: series.length + 2 }, emptyText)));
  t.append(tb);
  table.append(t);
  tableBtn.addEventListener("click", () => {
    const showTable = table.hidden;
    table.hidden = !showTable;
    plot.hidden = showTable;
    tableBtn.textContent = showTable ? "View as chart" : "View as table";
  });

  if (!hasData) {
    plot.append(h("div", { class: "mini-empty" }, emptyText));
    tableBtn.hidden = true;
    return root;
  }

  let lastW = 0;
  const draw = () => {
    const W = Math.round(plot.clientWidth);
    if (!W || W === lastW) return;
    lastW = W;
    plot.querySelector("svg")?.remove();

    const max = Math.max(...totals);
    const step = niceStep(max / 4);
    const yMax = Math.ceil(max / step) * step;
    const ticks = [];
    for (let v = 0; v <= yMax + step / 2; v += step) ticks.push(v);
    const labelW = Math.max(...ticks.map((v) => fmt(v).length)) * 7 + 10;
    const m = { l: labelW, r: 4, t: 10, b: 26 };
    const iw = W - m.l - m.r, ih = height - m.t - m.b;
    const y = (v) => m.t + ih - (v / yMax) * ih;
    const band = iw / days.length;
    const bw = Math.max(3, Math.min(band * 0.64, 42));

    const root = svg("svg", { viewBox: `0 0 ${W} ${height}`, height, role: "img", "aria-label": `Stacked bars, ${series.length} series over ${days.length} days` });
    for (const v of ticks) {
      root.append(svg("line", { class: v === 0 ? "baseline" : "gridline", x1: m.l, x2: W - m.r, y1: y(v) + 0.5, y2: y(v) + 0.5 }));
      root.append(svg("text", { class: "tick", x: m.l - 8, y: y(v) + 4, "text-anchor": "end" }, fmt(v)));
    }
    const every = Math.max(1, Math.ceil(days.length / Math.max(1, Math.floor(iw / 58))));
    days.forEach((d, i) => {
      if ((days.length - 1 - i) % every === 0) {
        root.append(svg("text", { class: "tick", x: m.l + i * band + band / 2, y: height - 7, "text-anchor": "middle" }, fmtDay(d)));
      }
    });

    const cols = [];
    days.forEach((d, i) => {
      const g = svg("g", { class: "col" });
      const x = m.l + i * band + (band - bw) / 2;
      let acc = 0;
      const segs = series.map((s) => ({ s, v: s.values[i] || 0 })).filter((o) => o.v > 0);
      segs.forEach((o, k) => {
        const y0 = y(acc), y1 = y(acc + o.v);
        acc += o.v;
        const gap = k === 0 ? 0 : 2;
        const hgt = Math.max(1, y0 - y1 - gap);
        const isTop = k === segs.length - 1;
        const cls = "bar-seg " + o.s.cls;
        g.append(isTop ? svg("path", { class: cls, d: topRounded(x, y0 - gap - hgt, bw, hgt, 4) }) : svg("rect", { class: cls, x, y: y0 - gap - hgt, width: bw, height: hgt }));
      });
      const hit = svg("rect", { class: "hit", x: m.l + i * band, y: m.t, width: band, height: ih });
      g.append(hit);
      hit.addEventListener("pointerenter", () => show(i, g));
      hit.addEventListener("pointerleave", hide);
      cols.push(g);
      root.append(g);
    });
    plot.prepend(root);

    function show(i, g) {
      cols.forEach((c) => c.classList.toggle("dim", c !== g));
      tip.replaceChildren(h("div", { class: "tip-title" }, fmtDay(days[i], true)));
      for (const s of series) {
        const v = s.values[i] || 0;
        if (!v) continue;
        tip.append(h("div", { class: "tip-row " + s.cls }, h("i", { class: "key" }), h("span", { class: "v" }, fmtFull(v)), h("span", { class: "n" }, s.name)));
      }
      if (series.length > 1) tip.append(h("div", { class: "tip-total" }, h("span", {}, "Total"), h("b", {}, fmtFull(totals[i]) + (unit ? " " + unit : ""))));
      tip.hidden = false;
      const cx = m.l + i * band + band / 2;
      const tw = tip.offsetWidth;
      let left = cx + bw / 2 + 10;
      if (left + tw > W) left = cx - bw / 2 - 10 - tw;
      tip.style.left = Math.max(0, left) + "px";
      tip.style.top = "4px";
    }
    function hide() {
      cols.forEach((c) => c.classList.remove("dim"));
      tip.hidden = true;
    }
  };

  // Redrawn on resize, at most once a frame; disconnected when the page is
  // replaced (disposeCharts), so a long session doesn't keep old charts.
  let frame = 0;
  const ro = new ResizeObserver(() => {
    if (!frame) frame = requestAnimationFrame(() => { frame = 0; draw(); });
  });
  ro.observe(plot);
  live.add(() => { ro.disconnect(); if (frame) cancelAnimationFrame(frame); });
  return root;
}

// live holds the cleanup of every chart on the page.
const live = new Set();

// disposeCharts stops every chart's observer and pending redraw: call it
// before replacing the page they're on.
export function disposeCharts() {
  for (const stop of live) stop();
  live.clear();
}

// hbars: single-series ranked bars (one hue, so no legend).
export function hbars(items, fmt, emptyText = "No data yet") {
  if (!items.length || !items.some((i) => i.value > 0)) return h("div", { class: "mini-empty" }, emptyText);
  const max = Math.max(...items.map((i) => i.value));
  const ul = h("ul", { class: "bars" });
  for (const it of items) {
    const fill = h("i", { class: "fill" });
    fill.style.width = (max ? (it.value / max) * 100 : 0) + "%";
    ul.append(h("li", { title: `${it.name}: ${fmtInt(it.value)}` }, h("span", { class: "name" }, it.name), h("span", { class: "val" }, fmt(it.value)), h("span", { class: "track" }, fill)));
  }
  return ul;
}

// sparkline: a 2px trend line with a soft area. fixedMax pins the scale
// (e.g. 1 for a 0-100% gauge); nulls are drawn as 0.
export function sparkline(values, label, fixedMax) {
  const wrap = h("div", { class: "plot spark", title: label || "" });
  values = values.map((v) => (v == null || isNaN(v) ? 0 : v));
  if (values.length < 2 || (!fixedMax && !values.some((v) => v > 0))) return wrap;
  const W = 200, H = 30, max = fixedMax || Math.max(...values) || 1;
  const pts = values.map((v, i) => [(i / (values.length - 1)) * W, H - 3 - (v / max) * (H - 6)]);
  const line = pts.map((p, i) => (i ? "L" : "M") + p[0].toFixed(1) + "," + p[1].toFixed(1)).join("");
  const s = svg("svg", { viewBox: `0 0 ${W} ${H}`, preserveAspectRatio: "none", height: H, "aria-hidden": "true" });
  s.append(svg("path", { class: "spark-area", d: `${line}L${W},${H}L0,${H}Z` }));
  s.append(svg("path", { class: "spark-line", d: line, "vector-effect": "non-scaling-stroke" }));
  wrap.append(s);
  return wrap;
}

// meter: a horizontal fill for a 0..1 value with ok/warn/crit states.
export function meter(frac, warnAt = 0.8, critAt = 0.95) {
  const v = Math.max(0, Math.min(1, frac || 0));
  const level = v >= critAt ? "crit" : v >= warnAt ? "warn" : "";
  const fill = h("i");
  fill.style.width = (v * 100).toFixed(1) + "%";
  return h("div", { class: "meter " + level, role: "meter", "aria-valuemin": "0", "aria-valuemax": "100", "aria-valuenow": String(Math.round(v * 100)) }, fill);
}

// splitBar: one horizontal bar split into categorical segments with a legend.
export function splitBar(parts) {
  const total = parts.reduce((a, p) => a + p.value, 0);
  const bar = h("div", { class: "splitbar" });
  const legend = h("div", { class: "legend" });
  for (const p of parts) {
    if (!p.value) continue;
    const seg = h("i", { class: p.cls, title: `${p.name}: ${fmtInt(p.value)}` });
    seg.style.width = ((p.value / total) * 100).toFixed(2) + "%";
    bar.append(seg);
  }
  for (const p of parts) {
    legend.append(h("span", {}, h("i", { class: "sw " + p.cls }), `${p.name} `, h("b", {}, fmtInt(p.value)), total ? h("span", { class: "muted" }, ` · ${Math.round((p.value / total) * 100)}%`) : null));
  }
  return h("div", { class: "split" }, bar, legend);
}
