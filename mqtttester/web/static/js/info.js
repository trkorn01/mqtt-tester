"use strict";
/* MQTT rehberi: static/info.html içeriğini yükler; sıra diyagramları ve etkileşimli araçlar. */

const EXAMPLES = {
  connect: ["Bağlanma + vasiyet", 5, "10 35 00 04 4D 51 54 54 05 2E 00 0A 00 00 08 67 65 73 2D 69 6E 76 31 00 00 14 74 65 73 69 73 2F 67 65 73 2F 69 6E 76 31 2F 64 75 72 75 6D 00 07 6F 66 66 6C 69 6E 65"],
  connack: ["Kabul", 5, "20 03 00 00 00"],
  sub: ["Abone ol", 5, "82 13 00 01 00 00 0D 74 65 73 69 73 2F 2B 2F 6F 6C 63 75 6D 01"],
  pub0: ["Yayın QoS 0", 4, "30 1C 00 10 74 65 73 69 73 2F 62 65 73 73 2F 6F 6C 63 75 6D 7B 22 73 6F 63 22 3A 35 35 7D"],
  pub1: ["Yayın QoS 1, MQTT 5", 5, "33 37 00 10 74 65 73 69 73 2F 62 65 73 73 2F 6F 6C 63 75 6D 00 0A 18 02 00 00 00 3C 03 00 10 61 70 70 6C 69 63 61 74 69 6F 6E 2F 6A 73 6F 6E 7B 22 73 6F 63 22 3A 35 35 7D"],
  puback: ["Onay", 5, "40 03 00 0A 10"],
  ping: ["Ses ver", 5, "C0 00"],
  disc: ["Oturum devralındı", 5, "E0 01 8E"],
};

/** Sıra diyagramı: m = [kimden, kime, metin, renk?, kayıp?] ya da ["not", kulvar, metin] */
function seqSvg(lanes, msgs) {
  const W = 860, x = (i) => 140 + (i * (W - 280)) / (lanes.length - 1), H = 60 + msgs.length * 42;
  return `<figure><svg viewBox="0 0 ${W} ${H}">` + lanes.map((l, i) => `<rect x="${x(i) - 90}" y="6" width="180" height="30" rx="8" fill="var(--surface3)" stroke="var(--line2)"/><text x="${x(i)}" y="26" text-anchor="middle" font-weight="700">${l}</text><path d="M${x(i)} 36 V${H}" stroke="var(--line2)" stroke-dasharray="4 4"/>`).join("") +
    msgs.map((m, k) => {
      const y = 70 + k * 42;
      if (m[0] === "not") return `<rect x="${x(m[1]) - 135}" y="${y - 16}" width="270" height="26" rx="6" fill="color-mix(in srgb, var(--s4) 18%, var(--surface))" stroke="var(--s4)"/><text x="${x(m[1])}" y="${y + 2}" text-anchor="middle" font-size="12.5">${m[2]}</text>`;
      const [a, b, t, c = "s1", lost] = m, d = b > a ? 1 : -1, mid = (x(a) + x(b)) / 2;
      const txt = `<text x="${mid}" y="${y - 7}" text-anchor="middle" font-size="13">${t}</text>`;
      if (lost) return txt + `<path d="M${x(a)} ${y} H${mid}" stroke="var(--bad)" stroke-width="2.5" stroke-dasharray="6 5"/><path d="M${mid - 6} ${y - 6}l12 12m0 -12l-12 12" stroke="var(--bad)" stroke-width="3"/>`;
      return txt + `<path class="flow" d="M${x(a)} ${y} H${x(b) - d * 8}" stroke="var(--${c})" stroke-width="2.5"/><path d="M${x(b) - d * 10} ${y - 6} L${x(b)} ${y} L${x(b) - d * 10} ${y + 6}z" fill="var(--${c})"/>`;
    }).join("") + `</svg></figure>`;
}
const L2 = ["İstemci", "Broker"], L3 = ["Yayıncı", "Broker", "Abone"];
const SEQ = {
  connect: [L2, [[0, 1, "TCP bağlantısı (1883)"], [0, 1, "CONNECT: kimlik, canlı tutma, vasiyet, parola"], [1, 0, "CONNACK: kabul · önceki oturum yok", "s3"], [0, 1, "SUBSCRIBE: tesis/#, QoS 1"], [1, 0, "SUBACK: QoS 1 verildi", "s3"], ["not", 0, "Artık yayınlar akar"], [0, 1, "DISCONNECT: hoşça kal", "s2"]]],
  retain: [L3, [[0, 1, "kesici/konum = KAPALI, RETAIN"], ["not", 1, "Rafa koy: son sayı"], ["not", 2, "Bir saat sonra bağlanır"], [2, 1, "SUBSCRIBE kesici/konum", "s3"], [1, 2, "KAPALI, RETAIN = 1: hemen", "s5"]]],
  will: [["İnvertör", "Broker", "Kumanda merkezi"], [[0, 1, "CONNECT + vasiyet: durum = offline"], [0, 1, "PUBLISH durum = online"], [1, 2, "online", "s3"], ["not", 0, "Enerji kesildi, veda yok"], ["not", 1, "Süre doldu, zarfı aç"], [1, 2, "durum = offline (invertör adına)", "s8"]]],
  cmd: [["Kumanda", "Broker", "Kesici"], [[2, 1, "SUBSCRIBE kesici/komut", "s3"], [0, 1, "PUBLISH kesici/komut = AC"], [1, 0, "PUBACK: broker aldı", "s4"], [1, 2, "kesici/komut = AC"], ["not", 2, "Kesici açılır"], [2, 1, "PUBLISH kesici/konum = ACIK", "s3"], [1, 0, "konum = ACIK: şimdi emin olduk", "s3"]]],
};
const QOS = {
  0: ["QoS 0", "Tek paket. Onay yok, tekrar yok.", [[0, 1, "PUBLISH"], [1, 2, "PUBLISH"]]],
  "0x": ["QoS 0, hat koptu", "Mesaj kayboldu; kimsenin haberi olmaz.", [[0, 1, "PUBLISH", "s1", true], ["not", 0, "Gönderdim sanıyor"]]],
  1: ["QoS 1", "Her yarı kendi onayını alır.", [[0, 1, "PUBLISH #7"], [1, 2, "PUBLISH #3"], [1, 0, "PUBACK #7", "s3"], [2, 1, "PUBACK #3", "s3"]]],
  "1x": ["QoS 1, onay kayboldu", "Yayıncı emin olamaz, yeniden gönderir. Abone mesajı iki kez alır.", [[0, 1, "PUBLISH #7"], [1, 2, "mesaj", "s1"], [1, 0, "PUBACK #7", "s3", true], ["not", 0, "Yeniden bağlandı, onay yok"], [0, 1, "PUBLISH #7, DUP = 1", "s2"], [1, 0, "PUBACK #7", "s3"], [1, 2, "aynı mesaj ikinci kez", "s2"]]],
  2: ["QoS 2", "Dört adım: aldım, artık sil, sildim.", [[0, 1, "PUBLISH #7"], ["not", 1, "#7 numarasını deftere yaz"], [1, 0, "PUBREC #7: aldım", "s3"], [0, 1, "PUBREL #7: tekrar göndermeyeceğim"], [1, 0, "PUBCOMP #7: defterden sildim", "s3"], ["not", 1, "Aboneye de aynı dört adım"]]],
  "2x": ["QoS 2, onay kayboldu", "Broker #7'yi defterinde görür ve ikinci kez dağıtmaz.", [[0, 1, "PUBLISH #7"], ["not", 1, "#7 deftere yazıldı, dağıtıldı"], [1, 0, "PUBREC #7", "s3", true], [0, 1, "PUBLISH #7, DUP = 1", "s2"], ["not", 1, "#7 defterde var: dağıtma"], [1, 0, "PUBREC #7", "s3"], [0, 1, "PUBREL #7"], [1, 0, "PUBCOMP #7", "s3"]]],
};
const WILLS = [
  ["DISCONNECT gönderdi", false, "Düzgün veda: vasiyet çöpe atılır."],
  ["Kablosu çekildi", true, "TCP koptuğu anda ya da canlı tutma süresi dolunca yayınlanır."],
  ["Yazılımı kilitlendi", true, "PINGREQ gelmez; canlı tutmanın 1,5 katı sonunda yayınlanır."],
  ["Aynı kimlikle başkası bağlandı", true, "Broker eski bağlantıyı kapatır; istemci kendisi veda etmediği için vasiyet yayınlanır. MQTT 5'te vasiyet gecikmesi verilmiş ve oturum sürüyorsa yayınlanmaz."],
  ["Vasiyet gecikmesi 30 s, 10 s sonra döndü", false, "MQTT 5: gecikme dolmadan oturumuna döndüyse yayınlanmaz. Kısa kopmalarda boşuna alarm vermez."],
  ["DISCONNECT, neden kodu 0x04", true, "MQTT 5: \"Ayrılıyorum ama vasiyetimi yine de yayınla.\""],
];
const QUIZ = [
  ["Yayıncı, mesajını kaç kişinin aldığını bilir mi?", ["Evet, broker listeler", "Hayır, bilmesi gerekmez", "Yalnız QoS 2'de"], 1, "Yayıncı ile abone birbirini tanımaz. MQTT 5 en fazla \"eşleşen abone yok\" diyebilir."],
  ["tesis/+/olcum filtresi hangisiyle eşleşir?", ["tesis/ges/inv1/olcum", "tesis/bess/olcum", "tesis/olcum"], 1, "+ tam olarak bir düzeyin yerini tutar."],
  ["QoS 1 ile gelen mesajda neye hazır olmalısınız?", ["Kaybolmasına", "İki kez gelmesine", "Şifreli gelmesine"], 1, "En az bir kez demek, bazen birden çok demektir."],
  ["Komut mesajı RETAIN ile yayınlanırsa ne olur?", ["Daha hızlı gider", "Cihaz her bağlandığında komutu yeniden alır", "Hiçbir fark olmaz"], 1, "Saklanan mesaj her yeni aboneliğe verilir. Komutlar saklanmamalıdır."],
  ["Canlı tutma 20 s. Donan cihaz en geç ne zaman fark edilir?", ["20 s", "30 s", "Hemen"], 1, "Sürenin bir buçuk katı."],
  ["Cihaz DISCONNECT gönderip ayrıldı. Vasiyet yayınlanır mı?", ["Evet", "Hayır"], 1, "Düzgün vedada vasiyet silinir; offline bilgisini cihaz kendisi yazmalıdır."],
  ["Yayın QoS 2, abonelik QoS 0. Abone hangi düzeyle alır?", ["0", "1", "2"], 0, "İkisinin küçüğü geçerlidir."],
  ["Kesici komutunun PUBACK'i geldi. Kesici açıldı mı?", ["Evet", "Bilinmez; konum konusunu beklemeliyim"], 1, "PUBACK yalnız broker'ın mesajı aldığını söyler."],
  ["İki cihaz sırayla kopup bağlanıyor. İlk şüphe?", ["Aynı istemci kimliği", "Yavaş işlemci", "Uzun konu adı"], 0, "İkinci bağlantı birincisini düşürür, o da geri gelip ötekini düşürür."],
];

/** Broker'daki eşleştirme kuralının aynısı (protocol/topics.py) */
function filterError(f) {
  if (!f) return "Filtre boş olamaz";
  if (f.startsWith("$share/")) { const p = f.split("/"); if (p.length < 3 || !p[1] || /[+#]/.test(p[1]) || !p.slice(2).join("/")) return "Biçim: $share/grup/filtre"; f = p.slice(2).join("/"); }
  const l = f.split("/");
  for (let i = 0; i < l.length; i++) {
    if (l[i].includes("#") && (l[i] !== "#" || i !== l.length - 1)) return "# yalnız en sonda ve tek başına durabilir";
    if (l[i].includes("+") && l[i] !== "+") return "+ bir düzeyin tamamının yerine geçmeli; harfle birlikte yazılamaz";
  }
  return "";
}
function topicMatches(f, t) {
  if (f.startsWith("$share/")) f = f.split("/").slice(2).join("/");
  const a = f.split("/"), b = t.split("/");
  if (t.startsWith("$") && (a[0] === "#" || a[0] === "+")) return false;
  for (let i = 0; i < a.length; i++) { if (a[i] === "#") return true; if (i >= b.length || (a[i] !== "+" && a[i] !== b[i])) return false; }
  return a.length === b.length;
}
const varint = (n) => { const o = []; do { const b = n % 128; n = Math.floor(n / 128); o.push(n ? b | 128 : b); } while (n); return o; };

const GuideTools = {
  hex: (a) => [...a].map((b) => b.toString(16).toUpperCase().padStart(2, "0")).join(" "),
  chips: (a) => `<div class="bytes">${a.map(([v, t, c]) => `<span style="--bc:var(--${c})">${v}<small>${t}</small></span>`).join("")}</div>`,

  diagrams(root) { $$("[data-seq]", root).forEach((d) => { d.innerHTML = seqSvg(...SEQ[d.dataset.seq]); }); },

  tables(root) {
    const m = App.meta, x = (n) => "0x" + Number(n).toString(16).toUpperCase().padStart(2, "0");
    $("#t-types", root).innerHTML = `<table class="t"><tr><th>No</th><th>Paket</th><th>Anlamı</th></tr>${Object.entries(m.types).map(([n, [i, t]]) => `<tr><td><b>${i}</b></td><td><code>${n}</code></td><td>${esc(t)}</td></tr>`).join("")}</table>`;
    $("#t-reasons", root).innerHTML = `<table class="t"><tr><th>Kod</th><th>Standarttaki ad</th><th>Anlamı</th></tr>${Object.entries(m.reasons).map(([k, r]) => `<tr><td><code>${x(k)}</code></td><td>${esc(r[0])}</td><td>${esc(r[1])}</td></tr>`).join("")}</table>`;
    $("#t-props", root).innerHTML = `<table class="t"><tr><th>No</th><th>Özellik</th><th>Hangi paketlerde</th></tr>${m.props.map((p) => `<tr><td><code>${x(p[0])}</code></td><td>${esc(p[2])}</td><td class="muted">${p[4].map(esc).join(", ")}</td></tr>`).join("")}</table>`;
  },

  matcher(root) {
    const f = $("#tm-f", root), t = $("#tm-t", root), out = $("#tm-out", root);
    $("#tm-ex", root).innerHTML = ["tesis/#", "tesis/+/olcum", "tesis/ges/+/+", "#", "$SYS/#", "tesis/#/olcum"].map((x) => `<button type="button" class="small mono" data-x="${x}">${x}</button>`).join(" ");
    const run = () => {
      const v = f.value.trim(), e = filterError(v);
      if (e) { out.innerHTML = `<b style="color:var(--bad)">Geçersiz filtre:</b> ${esc(e)}`; return; }
      const l = t.value.split("\n").map((x) => x.trim()).filter(Boolean);
      out.innerHTML = l.map((x) => { const bad = /[+#]/.test(x), ok = !bad && topicMatches(v, x); return `<div class="mono" style="color:var(--${ok ? "good" : "text3"})">${ok ? "✓" : "✗"} ${esc(x)}${bad ? " (konu adında + ve # olamaz)" : !ok && x.startsWith("$") && /^[+#]/.test(v) ? " ($ ile başlayanlar jokerle gelmez)" : !ok && topicMatches(v.toLowerCase(), x.toLowerCase()) ? " (büyük küçük harf farkı)" : ""}</div>`; }).join("");
    };
    root.addEventListener("click", (e) => { if (e.target.closest("#tm-ex") && e.target.dataset.x) { f.value = e.target.dataset.x; run(); } });
    f.addEventListener("input", run); t.addEventListener("input", run); run();
  },

  qos(root) {
    const seg = $("#tq-seg", root), out = $("#tq-out", root), order = ["0", "0x", "1", "1x", "2", "2x"];
    const run = (k) => { seg.innerHTML = order.map((i) => `<button type="button" data-k="${i}" class="${i === k ? "on" : ""}">${QOS[i][0]}</button>`).join(""); out.innerHTML = `<div>${QOS[k][1]}</div>${seqSvg(L3, QOS[k][2])}`; };
    seg.addEventListener("click", (e) => { if (e.target.dataset.k) run(e.target.dataset.k); });
    run("1x");
    const p = $("#te-p", root), s = $("#te-s", root);
    const eff = () => { const q = Math.min(p.value, s.value); $("#te-out", root).innerHTML = `Yayıncı → broker: <b>QoS ${p.value}</b>. Broker → abone: <span class="big">QoS ${q}</span>${q < p.value ? " · abonelik düşük olduğu için güvence de düştü" : q < s.value ? " · abone daha fazlasını istese de yayın düşük" : ""}`; };
    p.addEventListener("change", eff); s.addEventListener("change", eff); eff();
  },

  session(root) {
    const g = (n) => $("#ts-" + n, root), run = () => {
      const exp = Number(g("exp").value), off = Number(g("off").value), q = Number(g("q").value), lost = off >= exp;
      const [c, t] = lost ? ["bad", `Oturum ömrü (${exp} s) yokluğunuzdan (${off} s) uzun değil. Abonelik de bekleyen mesajlar da silindi; yeniden abone olmanız gerekir.`]
        : g("clean").checked ? ["bad", "Oturum hâlâ duruyordu ama temiz başlayarak sildirdiniz. Bekleyen mesajlar kayboldu, yeniden abone olmanız gerekir."]
          : q === 0 ? ["warn", "Abonelik sürüyor, ama QoS 0 mesajlar çoğu broker'da çevrimdışıyken biriktirilmez; o arada gelenler kayıp."]
            : ["good", `Oturum sürüyor. ${off} s boyunca gelen QoS ${q} mesajlar kuyruktan sırayla verilir (kuyruk dolmadıysa).`];
      g("out").innerHTML = `<b style="color:var(--${c})">${{ good: "Hiçbir şey kaçmadı", warn: "Abonelik var, mesajlar yok", bad: "Sıfırdan başlıyorsunuz" }[c]}</b><div>${t}</div>`;
    };
    ["clean", "exp", "off", "q"].forEach((n) => g(n).addEventListener("input", run)); run();
  },

  keepalive(root) {
    const i = $("#tk", root), run = () => { const k = Number(i.value), day = Math.round(86400 / k); $("#tk-out", root).innerHTML = `Canlı tutma <span class="big">${k} s</span> → broker en geç <span class="big">${k * 1.5} s</span> sonra fark eder. Hiç veri göndermeyen bir cihaz günde yaklaşık ${day.toLocaleString("tr")} PINGREQ yollar; gidiş dönüş ${(day * 4 / 1024).toFixed(0)} KB (TCP/IP başlıkları hariç).`; };
    i.addEventListener("input", run); run();
  },

  will(root) {
    const b = $("#tw-btns", root), run = (k) => { b.innerHTML = WILLS.map((w, i) => `<button type="button" data-w="${i}" class="${i === k ? "active" : ""}">${w[0]}</button>`).join(""); const w = WILLS[k]; $("#tw-out", root).innerHTML = `<span class="big" style="color:var(--${w[1] ? "bad" : "good"})">${w[1] ? "Yayınlanır" : "Yayınlanmaz"}</span><div>${w[2]}</div>`; };
    b.addEventListener("click", (e) => { if (e.target.dataset.w) run(Number(e.target.dataset.w)); });
    run(1);
  },

  varlen(root) {
    const i = $("#tv-n", root), out = $("#tv-out", root), run = () => {
      const n = Number(i.value);
      if (i.value === "" || !Number.isInteger(n) || n < 0 || n > 268435455) { out.innerHTML = `<span style="color:var(--bad)">0 ile 268.435.455 arasında bir tam sayı girin</span>`; return; }
      const b = varint(n);
      out.innerHTML = this.chips(b.map((x, k) => [this.hex([x]), `${x & 127} × ${128 ** k}${x & 128 ? " · devamı var" : " · son"}`, x & 128 ? "s2" : "s1"])) + `<div>${b.map((x, k) => `${x & 127} × ${(128 ** k).toLocaleString("tr")}`).join(" + ")} = <b>${n.toLocaleString("tr")}</b></div>`;
    };
    i.addEventListener("input", run); run();
  },

  builder(root) {
    const g = (n) => $("#tb-" + n, root), out = g("out"), enc = new TextEncoder(), run = () => {
      const t = g("t").value, q = Number(g("q").value), v5 = g("v").value === "5";
      if (!t || /[+#]/.test(t)) { out.innerHTML = `<span style="color:var(--bad)">${t ? "Yayın konusunda + ve # kullanılamaz" : "Konu yazın"}</span>`; return; }
      const tb = enc.encode(t), pb = enc.encode(g("p").value), first = 0x30 | (q << 1) | (g("r").checked ? 1 : 0);
      if (tb.length > 65535) { out.innerHTML = `<span style="color:var(--bad)">Konu çok uzun</span>`; return; }
      const rem = 2 + tb.length + (q ? 2 : 0) + (v5 ? 1 : 0) + pb.length, short = (a) => (a.length > 24 ? this.hex(a.slice(0, 24)) + " …" : this.hex(a));
      const all = [first, ...varint(rem), tb.length >> 8, tb.length & 255, ...tb, ...(q ? [0, 10] : []), ...(v5 ? [0] : []), ...pb];
      out.innerHTML = this.chips([[this.hex([first]), "PUBLISH + bayraklar", "s8"], [this.hex(varint(rem)), `kalan ${rem} bayt`, "s2"], [this.hex([tb.length >> 8, tb.length & 255]), "konu uzunluğu", "s4"], [short(tb), "konu", "s4"], ...(q ? [["00 0A", "paket no 10", "s3"]] : []), ...(v5 ? [["00", "özellik yok", "s7"]] : []), ...(pb.length ? [[short(pb), "yük", "s1"]] : [])]) +
        `<div>Toplam <span class="big">${all.length}</span> bayt; ${pb.length} baytı yük, ${tb.length} baytı konu adı, <b>${all.length - pb.length - tb.length}</b> baytı protokol.</div><button type="button" class="small" id="tb-send" style="margin-top:8px">Aşağıdaki çözücüde aç</button>`;
      $("#tb-send", root).onclick = () => { $("#td-hex", root).value = this.hex(all); $("#td-v", root).value = g("v").value; $("#td-go", root).click(); };
    };
    ["t", "p", "q", "r", "v"].forEach((n) => g(n).addEventListener("input", run)); run();
  },

  decoder(root) {
    const inp = $("#td-hex", root), out = $("#td-out", root), ex = $("#td-ex", root), v = $("#td-v", root);
    ex.innerHTML = Object.entries(EXAMPLES).map(([k, x]) => `<button type="button" class="small" data-ex="${k}">${x[0]}</button>`).join("");
    const run = async () => {
      const h = inp.value.replace(/[^0-9a-f]/gi, "");
      try { const r = await api("POST", "/api/decode", { hex: h, v: Number(v.value) }, { quiet: true }); out.innerHTML = decodeHtml(r, h.replace(/(..)/g, "$1 ").trim()); }
      catch (e) { out.innerHTML = `<div class="note bad" style="margin:0"><b>Çözülemedi</b>${esc(e.message)}</div>`; }
    };
    const load = (k) => { inp.value = EXAMPLES[k][2]; v.value = EXAMPLES[k][1]; run(); };
    ex.addEventListener("click", (e) => { if (e.target.dataset.ex) load(e.target.dataset.ex); });
    $("#td-go", root).addEventListener("click", run);
    load("pub1");
  },

  quiz(root) {
    const box = $("#t-quiz", root), done = new Map();
    box.innerHTML = QUIZ.map((q, i) => `<div class="tool" data-qi="${i}"><div style="font-weight:700;margin-bottom:8px">${i + 1}. ${q[0]}</div><div class="row wrap">${q[1].map((a, k) => `<button type="button" data-k="${k}">${a}</button>`).join("")}</div><div class="out" style="margin-top:8px"></div></div>`).join("") + `<p id="quiz-score" class="lead"></p>`;
    box.addEventListener("click", (e) => {
      const k = e.target.dataset.k, el = e.target.closest("[data-qi]");
      if (k == null) return;
      const i = Number(el.dataset.qi), ok = Number(k) === QUIZ[i][2];
      if (!done.has(i)) done.set(i, ok);
      $(".out", el).innerHTML = `<div class="note ${ok ? "good" : "bad"}" style="margin:0"><b>${ok ? "Doğru" : "Değil"}</b>${ok ? QUIZ[i][3] : "Bir daha deneyin."}</div>`;
      $("#quiz-score", root).textContent = `İlk denemede doğru: ${[...done.values()].filter(Boolean).length} / ${QUIZ.length}`;
    });
  },
};

App.register("bilgi", {
  loaded: false,
  async show() {
    if (this.loaded) return;
    this.loaded = true;
    const root = $("#info-root");
    root.innerHTML = `<nav class="toc" id="info-toc"></nav><article>${await (await fetch("/static/info.html")).text()}</article>`;
    const secs = $$("article section.g", root);
    $("#info-toc").innerHTML = `<div class="tt">İçindekiler</div>` + secs.map((s) => { const h = $("h2", s), n = $(".n", h).textContent; return `<a href="#bilgi" data-to="${s.id}"><b>${n}</b>${esc(h.textContent.slice(n.length).trim())}</a>`; }).join("");
    root.addEventListener("click", (e) => {
      const to = e.target.closest("[data-to]")?.dataset.to;
      if (to) { e.preventDefault(); document.getElementById(to)?.scrollIntoView({ behavior: "smooth" }); }
    });
    const links = new Map($$("#info-toc a", root).map((a) => [a.dataset.to, a]));
    const io = new IntersectionObserver((ents) => { for (const en of ents) if (en.isIntersecting) { links.forEach((a) => a.classList.remove("on")); links.get(en.target.id)?.classList.add("on"); } }, { rootMargin: "-10% 0px -80% 0px" });
    secs.forEach((s) => io.observe(s));
    for (const k of ["diagrams", "tables", "matcher", "qos", "session", "keepalive", "will", "varlen", "builder", "decoder", "quiz"]) { try { GuideTools[k](root); } catch (e) { console.error("rehber aracı", k, e); } }
  },
});
