"use strict";
/* Mesaj kaydı: her paket bir satır; ayrıntıda bayt bayt çözüm. */

const SRC = { broker: "Broker", client: "İstemci", sim: "Saha", ui: "Arayüz" };
const KIND = { pub: ["PUBLISH"], ack: ["PUBACK", "PUBREC", "PUBREL", "PUBCOMP"], conn: ["CONNECT", "CONNACK", "DISCONNECT", "AUTH"], sub: ["SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK"] };

const Frames = {
  all: [], MAX: 20000, DOM_MAX: 3000, paused: false, seq: 0, byId: new Map(),

  matches(ev) {
    const src = $("#fr-source").value, dir = $("#fr-dir").value, svc = $("#fr-svc").value;
    if (src && (src === "dev" ? SRC[ev.source] : ev.source !== src)) return false;
    if (ev.kind === "log") {
      if (!$("#fr-log").checked || dir || (svc && !(svc === "neg" && ev.level !== "info"))) return false;
    } else {
      if (dir && ev.dir !== dir) return false;
      if (svc === "neg" ? !ev.neg : svc && !KIND[svc].includes(ev.type)) return false;
      if (!$("#fr-ping").checked && ev.type.startsWith("PING") && !ev.neg) return false;
    }
    const q = $("#fr-search").value.trim().toLowerCase();
    return !q || (ev.kind === "log" ? `${ev.source} ${ev.msg}` : `${ev.peer} ${ev.type} ${ev.tr} ${ev.topic} ${App.pointName(ev.topic)} ${ev.value} ${ev.note} ${ev.fault} ${ev.pid ?? ""} ${ev.hex}`).toLowerCase().includes(q);
  },

  rowsHtml(ev) {
    const t = fmtTime(ev.ts), src = esc(SRC[ev.source] || ev.source);
    if (ev.kind === "log") {
      return `<tr class="log ${ev.level}" data-id="${ev.id}"><td class="num">${ev.n}</td><td class="mono">${t}</td><td>${src}</td><td></td><td></td>` +
        `<td><span class="tag ${ev.level === "error" ? "bad" : ev.level === "warn" ? "warn" : "info"}">OLAY</span></td><td colspan="9" class="wrap">${esc(ev.msg)}</td><td class="hx"></td></tr>`;
    }
    return `<tr class="${ev.neg ? "neg" : ""}" data-id="${ev.id}"><td class="num">${ev.n}</td><td class="mono">${t}</td><td>${src}</td><td class="d ${ev.dir}">${ev.dir === "tx" ? "→" : "←"}</td><td class="mono">${esc(ev.peer)}</td>` +
      `<td class="tp">${ev.type}</td><td>${esc(ev.tr)}</td><td class="num">${ev.qos ?? ""}</td><td>${ev.dup ? '<span class="tag warn" title="Tekrar gönderilen mesaj">DUP</span> ' : ""}${ev.retain ? '<span class="tag info" title="Saklanan mesaj">RETAIN</span>' : ""}</td>` +
      `<td class="num">${ev.pid ?? ""}</td><td class="rf" title="${esc(ev.topic)}">${esc(ev.topic)}</td><td class="v" title="${esc(ev.value)}">${ev.fault ? `<small class="vBAD">${esc(ev.fault)}</small> ` : ""}${esc(ev.value)}</td><td class="pr" title="${esc(ev.note)}">${esc(ev.note)}</td>` +
      `<td class="num">${ev.rtt == null ? "" : fmtMs(ev.rtt)}</td><td class="num">${ev.size}</td><td class="hx">${esc(ev.hex.slice(0, 300))}</td></tr>`;
  },

  add(events) {
    for (const ev of events) {
      ev.n = ++this.seq;
      this.all.push(ev);
      this.byId.set(ev.id, ev);
    }
    if (this.all.length > this.MAX) {
      for (const ev of this.all.splice(0, this.all.length - this.MAX)) this.byId.delete(ev.id);
    }
    $("#fr-count").textContent = this.all.length;
    if (!this.paused && App.current === "kayit") this.append(events);
    else this.dirty = true;
  },

  append(events) {
    const wrap = $("#fr-wrap"), tb = $("#fr-table tbody");
    const atBottom = wrap.scrollHeight - wrap.scrollTop - wrap.clientHeight < 60;
    const html = events.filter((e) => this.matches(e)).map((e) => this.rowsHtml(e)).join("");
    if (!html) return;
    tb.insertAdjacentHTML("beforeend", html);
    let extra = tb.rows.length - this.DOM_MAX;
    while (extra-- > 0) tb.deleteRow(0);
    if (atBottom) wrap.scrollTop = wrap.scrollHeight;
  },

  render() {
    this.dirty = false;
    const tb = $("#fr-table tbody");
    const out = [];
    let rows = 0;
    for (let i = this.all.length - 1; i >= 0 && rows < this.DOM_MAX; i--) {
      const ev = this.all[i];
      if (!this.matches(ev)) continue;
      out.push(ev);
      rows++;
    }
    tb.innerHTML = out.reverse().map((e) => this.rowsHtml(e)).join("");
    const wrap = $("#fr-wrap");
    wrap.scrollTop = wrap.scrollHeight;
  },

  detail(id) {
    const ev = this.byId.get(id);
    const box = $("#fr-detail");
    $$("#fr-table tr.sel").forEach((r) => r.classList.remove("sel"));
    if (!ev) { box.classList.add("hidden"); return; }
    $$(`#fr-table tr[data-id="${id}"]`).forEach((r) => r.classList.add("sel"));
    const kv = (k, v) => (v === "" || v == null ? "" : `<span>${k}</span><div>${v}</div>`);
    if (ev.kind === "log") {
      box.innerHTML = `<button class="icon x" data-close>✕</button><h3>Olay #${ev.n}</h3><div class="kv">${kv("Zaman", fmtDateTime(ev.ts))}${kv("Kaynak", esc(ev.source))}${kv("Mesaj", esc(ev.msg))}</div>`;
    } else {
      box.innerHTML = `<button class="icon x" data-close>✕</button><h3>Paket #${ev.n} — ${ev.dir === "tx" ? "giden" : "gelen"} ${ev.type}</h3>` +
        `<div class="kv">${kv("Zaman", fmtDateTime(ev.ts))}${kv("Kaynak", esc(SRC[ev.source] || ev.source))}${kv("İstemci", esc(ev.peer))}${kv("Anlamı", esc(ev.tr))}${kv("Konu", esc(ev.topic))}${kv("Değer", esc(ev.value))}${kv("Hata enjeksiyonu", esc(ev.fault))}${kv("Uzunluk", `${ev.size} bayt${ev.cut ? " (ilk 3000 bayt saklandı)" : ""}`)}</div>` +
        `<div id="fr-dec"><p class="muted">Çözülüyor…</p></div>`;
      api("POST", "/api/decode", { hex: ev.hex, v: ev.v }, { quiet: true }).then((r) => { const d = $("#fr-dec"); if (d && this.open === id) d.innerHTML = decodeHtml(r, ev.hex, ev.cut); }).catch(() => {});
    }
    this.open = id;
    box.classList.remove("hidden");
  },

  exportCsv() {
    const rows = [["no", "zaman", "kaynak", "yon", "istemci", "paket", "qos", "dup", "retain", "paket_no", "konu", "deger", "ozellikler", "hata", "sure_ms", "boyut", "hex"]];
    for (const ev of this.all.filter((e) => this.matches(e))) {
      const base = [ev.n, fmtDateTime(ev.ts), SRC[ev.source] || ev.source];
      rows.push(ev.kind === "log" ? [...base, "", "", "OLAY", "", "", "", "", "", ev.msg] : [...base, ev.dir, ev.peer, ev.type, ev.qos, ev.dup ? 1 : 0, ev.retain ? 1 : 0, ev.pid, ev.topic, ev.value, ev.note, ev.fault, ev.rtt, ev.size, ev.hex]);
    }
    csvDownload("mqtt-mesajlar", rows);
  },
};

/** Sunucudaki çözücünün alan listesini renkli baytlar + tablo olarak çizer (rehber de kullanır) */
function decodeHtml(r, hex, cut = false) {
  const bytes = hex.trim().split(/\s+/), own = new Array(bytes.length).fill(null);
  r.fields.forEach((f, i) => { for (let k = f.off; k < f.off + f.len && k < own.length; k++) own[k] = i; });
  const shown = Math.min(bytes.length, 600);
  return (r.summary ? `<p><b>${esc(r.summary)}</b></p>` : "") + (r.error ? `<p class="tag ${cut ? "warn" : "bad"}">${cut ? "Mesaj uzun olduğu için sonu saklanmadı" : esc(r.error)}</p>` : "") +
    `<div class="bytesview">${bytes.slice(0, shown).map((b, k) => { const f = r.fields[own[k]]; return `<span data-l="${esc(f?.group || "")}" data-f="${own[k] ?? ""}" title="${esc(f ? `${f.group} · ${f.name}: ${f.value}` : "")}">${b}</span>`; }).join("")}${bytes.length > shown ? "…" : ""}</div>` +
    `<table class="data dectable"><thead><tr><th>Alan</th><th>Bölüm</th><th>Bayt</th><th>Anlamı</th></tr></thead><tbody>` +
    r.fields.slice(0, 500).map((f, i) => `<tr data-f="${i}"><td>${"\u2003".repeat(f.depth)}${esc(f.name)}</td><td class="gr" data-l="${esc(f.group)}">${esc(f.group)}</td><td class="mono">${esc(f.hex.length > 47 ? f.hex.slice(0, 47) + "…" : f.hex)}</td><td class="wrap">${esc(f.value)}</td></tr>`).join("") + `</tbody></table>`;
}
/** Alan satırı ↔ bayt vurgusu */
document.addEventListener("mouseover", (e) => {
  const x = e.target.closest?.(".bytesview span[data-f], .dectable tr[data-f]");
  if (!x) return;
  const root = x.closest(".bytesview")?.parentElement || x.closest("table").parentElement;
  $$(".bytesview .hl", root).forEach((b) => b.classList.remove("hl"));
  $$(`.bytesview span[data-f="${x.dataset.f}"]`, root).forEach((b) => b.classList.add("hl"));
});

App.register("kayit", {
  init() {
    ["#fr-source", "#fr-dir", "#fr-svc", "#fr-log", "#fr-ping"].forEach((s) => $(s).addEventListener("change", () => Frames.render()));
    $("#fr-search").addEventListener("input", debounce(() => Frames.render(), 200));
    $("#fr-hex").addEventListener("change", (e) => $("#fr-table").classList.toggle("showhex", e.target.checked));
    $("#fr-pause").addEventListener("click", (e) => {
      Frames.paused = !Frames.paused;
      e.target.classList.toggle("active", Frames.paused);
      e.target.textContent = Frames.paused ? "Devam et" : "Duraklat";
      if (!Frames.paused) Frames.render();
    });
    $("#fr-clear").addEventListener("click", () => api("POST", "/api/log/clear"));
    $("#fr-export").addEventListener("click", () => Frames.exportCsv());
    $("#fr-table tbody").addEventListener("click", (e) => {
      const tr = e.target.closest("tr[data-id]");
      if (tr) Frames.detail(Number(tr.dataset.id));
    });
    $("#fr-detail").addEventListener("click", (e) => { if (e.target.hasAttribute("data-close")) Frames.detail(-1); });
    App.on("history", (evs) => { Frames.all = []; Frames.byId.clear(); Frames.seq = 0; Frames.add(evs); Frames.render(); });
    App.on("frames", (evs) => Frames.add(evs));
    App.on("log_cleared", () => { Frames.all = []; Frames.byId.clear(); Frames.seq = 0; $("#fr-count").textContent = 0; Frames.render(); $("#fr-detail").classList.add("hidden"); });
    App.on("names", () => { if (App.current === "kayit") Frames.render(); else Frames.dirty = true; });
  },
  show() { if (Frames.dirty || !$("#fr-table tbody").rows.length) Frames.render(); },
});
