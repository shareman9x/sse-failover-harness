/**
 * sse-failover-harness.mjs — đo điểm cam kết (commit point) của chuỗi failover SSE.
 *
 * Câu hỏi: upstream OpenAI-compatible trả HTTP 200 + content-type: text/event-stream
 * ngay khi nhận việc, gửi keepalive comment trong lúc xếp hàng, rồi mới báo lỗi
 * in-band:
 *
 *     data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}
 *     data: [DONE]
 *
 * Kiểm tra res.ok trước khi pipe body đi sẽ thấy 200 lành lặn rồi trao lỗi cho
 * client 50 giây sau đó. Ba chiến lược được đo trên CÙNG một upstream giả:
 *
 *   1. status-only     : chỉ nhìn res.ok, rồi pipe body đi  -> lỗi gốc
 *   2. peek-first-data : cam kết ở event data: đầu tiên     -> sai trên role-only
 *   3. commit-content  : cam kết ở delta.content/tool_calls -> đúng
 *
 * Upstream giả ghi stream theo từng khối 7 byte, nên ranh giới read() của client
 * rơi vào giữa event: một vòng peek coi "JSON.parse lỗi" là "không phải lỗi" sẽ
 * cam kết vào model đáng lẽ phải loại. Mọi số in ra đều đo được.
 *
 * Mỗi dòng báo: model bị đốt (thu), client cuối cùng nhận gì, và tổng ms.
 * Kỳ vọng được khẳng định rõ ràng; lệch bất kỳ dòng nào thì thoát 1.
 *
 * Chạy:  node sse-failover-harness.mjs
 * Thoát: 0 nếu mọi dòng khớp kỳ vọng, 1 nếu có lệch.
 * Không phụ thuộc ngoài, không gọi model thật, chỉ bind 127.0.0.1.
 */

import { createServer } from "node:http";
import { once } from "node:events";

/* ------------------------------------------------------------------ *
 * 1. Upstream giả                                                      *
 * ------------------------------------------------------------------ */

const HINH = {
  // lỗi in-band ngay sau hai keepalive
  "error-first": [
    ": status queued",
    ": status still queued",
    'data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}',
    "data: [DONE]",
  ],
  // delta chỉ có role, rồi mới lỗi — bẫy kinh điển của cổng "peek first data"
  "role-then-error": [
    ": status queued",
    'data: {"choices":[{"delta":{"role":"assistant"}}]}',
    'data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}',
    "data: [DONE]",
  ],
  // khoẻ: role rồi nội dung rồi hết
  healthy: [
    ": status queued",
    'data: {"choices":[{"delta":{"role":"assistant"}}]}',
    'data: {"choices":[{"delta":{"content":"Hello"}}]}',
    'data: {"choices":[{"delta":{"content":" world"}}]}',
    "data: [DONE]",
  ],
  // 400-class: lỗi nội dung, model kế tiếp cũng từ chối yêu cầu y hệt
  "error-400": [
    'data: {"error":{"message":"context length exceeded","code":400}}',
    "data: [DONE]",
  ],
  // 429: lỗi năng lực, đáng thử lại
  "error-429": [
    ": status throttled",
    'data: {"error":{"message":"rate limited","code":429}}',
    "data: [DONE]",
  ],
  // cắt giữa chừng rồi đóng kết nối: frame cuối không bao giờ có ký tự kết thúc
  truncated: [
    'data: {"choices":[{"delta":{"role":"assistant"}}]}',
    'data: {"choices":[{"delta":{"content":"Half a sen',
  ],
  // im lặng sau keepalive: socket sống, việc thì chưa chắc chạy
  silent: [": status queued", ": status still queued"],
};

const KHUNG = Object.fromEntries(
  Object.entries(HINH).map(([ten, cacDong]) => [
    ten,
    cacDong.map((d) => `${d}\n\n`).join(""),
  ]),
);

const TTFT_MS = 1500;

/** Chạy upstream giả trên một cổng tình cờ. */
async function may_upstream() {
  const srv = createServer((req, res) => {
    const ten = decodeURIComponent(req.url.slice(1).split("?")[0]);
    const body = KHUNG[ten];
    if (body === undefined) {
      res.writeHead(404).end("unknown shape");
      return;
    }
    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });
    const buf = Buffer.from(body, "utf8");
    let i = 0;
    let tre = 4; // nhịp 4 ms cho chunk đầu, rồi ghi liền
    const buoc = () => {
      if (i >= buf.length) {
        if (!res.writableEnded) res.end();
        return;
      }
      res.write(buf.subarray(i, i + 7)); // 7 byte: buộc read() cắt giữa event
      i += 7;
      if (ten === "silent") return; // hai keepalive rồi im, chờ client tự abort
      setTimeout(buoc, tre);
      tre = 0;
    };
    buoc();
  });
  srv.listen(0, "127.0.0.1");
  await once(srv, "listening");
  return {
    port: srv.address().port,
    close: () => new Promise((r) => {
      srv.closeAllConnections?.();
      srv.close(() => r());
      setTimeout(r, 1000).unref?.();
    }),
  };
}

/* ------------------------------------------------------------------ *
 * 2. Phân loại event nguyên vẹn                                        *
 * ------------------------------------------------------------------ */

const CO_NOIDUNG = (json) =>
  json.choices?.some(
    (c) => (c.delta?.content ?? "") !== "" || (c.delta?.tool_calls ?? []).length > 0,
  ) ?? false;

const khong_thu_lai = (code) => [400, 401, 403, 404, 422].includes(code);

/** Client cuối cùng nhận được gì từ một thân stream (dùng cho status-only). */
function nhan_gi(van) {
  if (/data:\s*\[DONE\]/.test(van) && !/"error"/.test(van)) return "content";
  if (/"error"/.test(van)) return "error";
  if (!/"error"/.test(van) && van.length > 0) return "partial";
  return "empty";
}

/* ------------------------------------------------------------------ *
 * 3. Một lần thử                                                       *
 * ------------------------------------------------------------------ */

async function mot_thu(port, hinh, chon_luoc) {
  const bat = performance.now();
  const ms = () => Math.round(performance.now() - bat);
  const ac = new AbortController();
  // hạn cứng đóng vai hạn trên của REQUEST (gateway thật có request timeout);
  // chiến lược status-only không tự phát hiện gì nên chỉ có nó kết thúc được nó
  const han = setTimeout(() => ac.abort(new Error("request-timeout")), TTFT_MS + 2000);

  const ra = (o) => ({ stopMs: ms(), ...o });

  let res;
  try {
    res = await fetch(`http://127.0.0.1:${port}/${hinh}`, {
      headers: { accept: "text/event-stream" },
      signal: ac.signal,
    });
  } catch {
    clearTimeout(han);
    return ra({ committed: false, delivered: "error", bytesToClient: 0,
      firstError: { code: "fetch" } });
  }

  // chiến lược 1: chỉ nhìn res.ok, rồi pipe body đi
  if (chon_luoc === "status-only") {
    const ok = res.status >= 200 && res.status < 300;
    if (hinh === "silent") {
      // không đọc gì trong stream: treo tới hạn request timeout
      try {
        await res.text();
      } catch { /* abort */ }
      clearTimeout(han);
      return ra({ committed: ok, delivered: "timeout", bytesToClient: 0,
        firstError: { code: "request-timeout" } });
    }
    const van = await res.text().catch(() => "");
    clearTimeout(han);
    return ra({ committed: ok, delivered: nhan_gi(van),
      bytesToClient: van.length,
      firstError: (van.match(/"code":(\d+)/) ?? [])[1]
        ? { code: Number(van.match(/"code":(\d+)/)[1]) } : null });
  }

  // chiến lược 2 & 3: đọc stream, phân loại trên event nguyên vẹn
  const tt = await doc_stream(res, chon_luoc, () => {
    clearTimeout(han);
    ac.abort(new Error("in-stream-error"));
  });
  return ra(tt);
}

/**
 * Đọc thân stream tới cùng, phân loại trên EVENT nguyên vẹn (không trên read()).
 * `cat_abort` gọi khi gặp lỗi in-band để dừng đọc ngay.
 */
async function doc_stream(res, chon_luoc, cat_abort) {
  const reader = res.body.getReader();
  const giai = new TextDecoder();
  let buf = "";
  let bytesToClient = 0;
  let committed = false;
  let firstError = null;

  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += giai.decode(value, { stream: true });
      let moc;
      while ((moc = /\r?\n\r?\n/.exec(buf))) {
        const khung = buf.slice(0, moc.index);
        buf = buf.slice(moc.index + moc[0].length);
        const duLieu = khung
          .split(/\r?\n/)
          .filter((l) => l.startsWith("data:"))
          .map((l) => l.slice(5).replace(/^ /, ""))
          .join("\n");
        if (!duLieu) {
          bytesToClient += khung.length; // comment keepalive đi qua ngay
          continue;
        }
        if (duLieu === "[DONE]") continue;

        let evt;
        try {
          evt = JSON.parse(duLieu);
        } catch {
          // chỉ xảy ra nếu quyết định trên read() thay vì event: không đánh giá
          continue;
        }

        if (evt.error) {
          firstError = { code: evt.error.code ?? null };
          cat_abort();
          return { committed, delivered: "error", bytesToClient, firstError };
        }

        const laNoiDung = CO_NOIDUNG(evt);
        if (chon_luoc === "peek-first-data") {
          // cam kết ở event data: ĐẦU TIÊN, kể cả khi nó chỉ có role
          if (!committed) committed = true;
          bytesToClient += duLieu.length;
        } else if (chon_luoc === "commit-content" && laNoiDung) {
          if (!committed) committed = true;
          bytesToClient += duLieu.length;
        }
        // role-only / usage: không có quyết định, tiếp tục đọc
      }
    }
  } catch {
    if (firstError) {
      return { committed, delivered: "error", bytesToClient, firstError };
    }
    if (buf.length > 0) {
      // frame cuối bị cắt, không ký tự kết thúc event -> không có quyết định
      return { committed: false, delivered: "truncated", bytesToClient,
        firstError: { code: "stream-ended-early" } };
    }
    return { committed: false, delivered: "timeout", bytesToClient,
      firstError: { code: "request-timeout" } };
  }

  if (committed) return { committed: true, delivered: "content",
    bytesToClient, firstError: null };
  return { committed: false, delivered: "empty", bytesToClient,
    firstError: null };
}

/** Chạy cả chuỗi failover: model 1 là hình dạng cần đo, model 2 luôn khoẻ. */
async function chuoi_failover(port, hinh, chon_luoc) {
  const bat = performance.now();
  const cac = [];
  for (let thu = 1; thu <= 2; thu += 1) {
    const h = thu === 1 ? hinh : "healthy";
    const r = await mot_thu(port, h, chon_luoc);
    cac.push({ thu, hinh: h, ...r });
    if (r.firstError && !r.committed && khong_thu_lai(r.firstError.code)) break;
    if (r.committed) break;
  }
  const cuoi = cac[cac.length - 1];
  return {
    attempts: cac.length,
    delivered: cuoi.delivered,
    firstError: cuoi.firstError,
    bytesToClient: cuoi.bytesToClient,
    tongMs: Math.round(performance.now() - bat),
    chiTiet: cac,
  };
}

/* ------------------------------------------------------------------ *
 * 4. Kỳ vọng và in bảng                                               *
 * ------------------------------------------------------------------ */

// thu = số model bị đốt; nhan = client cuối cùng nhận gì
const KY_VONG = {
  "status-only": {
    "error-first":     { thu: 1, nhan: "error" },    // lỗi gốc: lọt qua cổng
    "role-then-error": { thu: 1, nhan: "error" },
    healthy:           { thu: 1, nhan: "content" },
    "error-400":       { thu: 1, nhan: "error" },
    "error-429":       { thu: 1, nhan: "error" },
    truncated:         { thu: 1, nhan: "partial" },
    silent:            { thu: 1, nhan: "timeout" },  // treo tới hạn request
  },
  "peek-first-data": {
    "error-first":     { thu: 2, nhan: "content" },  // data: đầu ĐÚNG là lỗi
    "role-then-error": { thu: 1, nhan: "error" },    // BẪY: cam kết trên role-only
    healthy:           { thu: 1, nhan: "content" },
    "error-400":       { thu: 1, nhan: "error" },
    "error-429":       { thu: 2, nhan: "content" },
    // đã cam kết ở frame role-only trước khi stream đứt -> không retry
    truncated:         { thu: 1, nhan: "content" },
    silent:            { thu: 2, nhan: "content" },
  },
  "commit-content": {
    "error-first":     { thu: 2, nhan: "content" },
    "role-then-error": { thu: 2, nhan: "content" },  // role-only không đủ
    healthy:           { thu: 1, nhan: "content" },
    "error-400":       { thu: 1, nhan: "error" },     // không thử lại
    "error-429":       { thu: 2, nhan: "content" },
    truncated:         { thu: 2, nhan: "content" },
    silent:            { thu: 2, nhan: "content" },
  },
};

const COT = ["hinh", "chien luoc", "model dot", "client nhan", "byte", "loi", "ms", "ky vong", "khop?"];
const RONG = [18, 14, 10, 12, 6, 8, 6, 22, 5];

const dong = (...cells) =>
  cells.map((c, i) => {
    const s = String(c);
    return s.length >= RONG[i] ? s.slice(0, RONG[i]) : s.padEnd(RONG[i]);
  }).join(" ");

async function chinh() {
  const may = await may_upstream();
  const dongTieu = [];
  let lech = 0;
  let dem = 0;
  try {
    dongTieu.push(dong(...COT));
    dongTieu.push(dong(...COT.map((_, i) => "-".repeat(RONG[i]))));
    for (const chon_luoc of Object.keys(KY_VONG)) {
      for (const hinh of Object.keys(KY_VONG[chon_luoc])) {
        const kv = KY_VONG[chon_luoc][hinh];
        const kq = await chuoi_failover(may.port, hinh, chon_luoc);
        const coKhop = kq.attempts === kv.thu && kq.delivered === kv.nhan;
        dem += 1;
        if (!coKhop) lech += 1;
        dongTieu.push(dong(
          hinh, chon_luoc, kq.attempts, kq.delivered, kq.bytesToClient,
          kq.firstError?.code ?? "-", kq.tongMs,
          `thu=${kv.thu} nhan=${kv.nhan}`, coKhop ? "OK" : "LECH"));
      }
    }
    dongTieu.push("");
    dongTieu.push(`ket qua: ${dem - lech}/${dem} dong khop ky vong`);
    if (lech > 0) {
      dongTieu.push("LECH: co ky vong sai hoac doan code chua dung");
      dongTieu.unshift("");
    } else {
      dongTieu.push("OK: moi hanh vi nhu ky vong");
    }
    process.stdout.write(dongTieu.join("\n") + "\n");
    return lech === 0 ? 0 : 1;
  } finally {
    await may.close();
  }
}

process.exit(await chinh());