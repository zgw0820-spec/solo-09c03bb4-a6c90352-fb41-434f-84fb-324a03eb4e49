const STATUS_LABELS = { available: "可用", leased: "已租出", quarantined: "隔离中" };
const RUN_LABELS = {
  running: "进行中", succeeded: "通过", failed: "未通过",
  cancelled: "已取消", interrupted: "重启中断",
};
const PROBE_LABELS = {
  clear: "正常结束/未见占用", occupied: "发现占用", no_reply: "未收到回包", error: "异常结束",
};

const $ = (sel) => document.querySelector(sel);
let toastTimer = null;

function toast(message, kind = "") {
  const el = $("#toast");
  el.textContent = message;
  el.className = "toast " + kind;
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.hidden = true; }, 5000);
}

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const text = await res.text();
  let body = null;
  try { body = text ? JSON.parse(text) : null; } catch { body = { message: text }; }
  if (!res.ok) {
    const msg = (body && (body.message || body.detail)) || `HTTP ${res.status}`;
    const err = new Error(Array.isArray(msg) ? msg.map((d) => d.msg).join("；") : msg);
    err.code = body && body.error;
    err.status = res.status;
    err.body = body;
    throw err;
  }
  return body;
}

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined) node.textContent = text;
  return node;
}

function badge(state) {
  return el("span", "badge " + state, STATUS_LABELS[state] || state);
}

function probeSettings() {
  return {
    outcome: $("#probe-outcome").value,
    second_outcome: $("#probe-second").value,
    delay_ms: Number($("#probe-delay").value) || 0,
  };
}

function syncSecondOptions() {
  const first = $("#probe-outcome");
  const second = $("#probe-second");
  const prev = second.value;
  second.innerHTML = "";
  for (const opt of first.options) {
    const copy = document.createElement("option");
    copy.value = opt.value;
    copy.textContent = opt.textContent;
    second.appendChild(copy);
  }
  second.value = prev && [...second.options].some((o) => o.value === prev)
    ? prev : first.value;
}

function runLine(run) {
  const probes = [];
  if (run.probe1) probes.push("①" + (PROBE_LABELS[run.probe1] || run.probe1));
  if (run.probe2) probes.push("②" + (PROBE_LABELS[run.probe2] || run.probe2));
  const parts = [`复查 ${RUN_LABELS[run.status] || run.status}`];
  if (probes.length) parts.push(probes.join("  "));
  if (run.delay_ms !== undefined) parts.push(`延迟 ${run.delay_ms}ms`);
  if (run.detail) parts.push(run.detail);
  return parts.join(" · ");
}

function setLeaseBusy(busy) {
  const btn = $("#lease-submit");
  if (!btn) return;
  btn.disabled = busy;
  btn.textContent = busy ? "排队等待回池…（最多 5 秒）" : "领取";
}

async function lease(ev) {
  ev.preventDefault();
  const form = ev.currentTarget;
  const wantWait = Boolean(form.wait && form.wait.checked);
  const data = {
    device_name: form.device_name.value.trim(),
    device_mac: form.device_mac.value.trim() || null,
    ip: form.ip.value.trim() || null,
    wait: wantWait,
  };
  if (wantWait && !data.ip) data.wait_ms = 5000;
  setLeaseBusy(true);
  try {
    const lease = await api("/api/leases", { method: "POST", body: JSON.stringify(data) });
    const viaQueue = lease.allocated_via === "wait_queue";
    toast(
      `${lease.ip} 已发给 ${lease.device_name}${viaQueue ? "（排队领到回池地址）" : ""}`,
      "ok",
    );
    form.ip.value = "";
  } catch (err) {
    if (err.code === "wait_timeout") {
      toast(`等待超时：${err.message}`, "timeout");
    } else {
      toast(err.message, "error");
    }
  } finally {
    setLeaseBusy(false);
    await refresh();
  }
}

async function reportConflict(ip, leaseId) {
  const note = prompt(`为 ${ip} 报冲突（租约 ${leaseId.slice(0, 8)}…）。可填写说明：`, "现场发现静态设备占用");
  if (note === null) return;
  try {
    await api("/api/conflicts", {
      method: "POST",
      body: JSON.stringify({ ip, lease_id: leaseId, note: note || null }),
    });
    toast(`${ip} 租约已撤销并进入隔离`, "ok");
    await refresh();
  } catch (err) { toast(err.message, "error"); }
}

async function startRecheck(ip) {
  try {
    await api("/api/rechecks", {
      method: "POST",
      body: JSON.stringify({ ip, ...probeSettings() }),
    });
    toast(`${ip} 复查已开始`, "ok");
    await refresh();
  } catch (err) { toast(err.message, "error"); }
}

async function cancelRecheck(runId) {
  try {
    await api(`/api/rechecks/${runId}/cancel`, { method: "POST" });
    toast("复查已取消，隔离仍有效", "ok");
    await refresh();
  } catch (err) { toast(err.message, "error"); }
}

async function restartRecheck(runId) {
  try {
    await api(`/api/rechecks/${runId}/restart`, {
      method: "POST",
      body: JSON.stringify(probeSettings()),
    });
    toast("已取消旧复查并立即重开", "ok");
    await refresh();
  } catch (err) { toast(err.message, "error"); }
}

function renderLeases(state) {
  const wrap = $("#conflict-list");
  wrap.innerHTML = "";
  const rented = state.addresses.filter((a) => a.state === "leased");
  if (!rented.length) {
    wrap.appendChild(el("p", "meta", "当前没有生效中的租约。"));
    return;
  }
  for (const a of rented) {
    const card = el("div", "card");
    const title = el("div", "title");
    title.appendChild(el("strong", null, a.ip));
    title.appendChild(badge(a.state));
    card.appendChild(title);
    card.appendChild(el("div", "meta",
      `设备 ${a.device_name || "-"}${a.device_mac ? " · MAC " + a.device_mac : ""} · 租约 ${String(a.lease_id).slice(0, 10)}…`));
    const actions = el("div", "actions");
    const btn = el("button", "danger", "报冲突");
    btn.addEventListener("click", () => reportConflict(a.ip, a.lease_id));
    actions.appendChild(btn);
    card.appendChild(actions);
    wrap.appendChild(card);
  }
}

function renderQuarantine(state) {
  const wrap = $("#quarantine-list");
  wrap.innerHTML = "";
  const held = state.addresses.filter((a) => a.state === "quarantined");
  if (!held.length) {
    wrap.appendChild(el("p", "meta", "当前没有隔离中的地址。"));
    return;
  }
  for (const a of held) {
    const run = a.recheck;
    const running = run && run.status === "running";
    const card = el("div", "card");
    const title = el("div", "title");
    title.appendChild(el("strong", null, a.ip));
    title.appendChild(badge(a.state));
    card.appendChild(title);
    card.appendChild(el("div", "meta",
      `隔离于 ${a.quarantined_at || "-"}${a.quarantine_note ? " · " + a.quarantine_note : ""}`));
    const detail = el("div", "meta");
    if (running) {
      detail.appendChild(el("span", "badge leased", "复查进行中"));
      detail.appendChild(document.createTextNode(" " + runLine(run)));
    } else if (run) {
      detail.textContent = runLine(run);
    } else {
      detail.textContent = "尚未复查。";
    }
    card.appendChild(detail);
    const actions = el("div", "actions");
    if (running) {
      const cancel = el("button", "ghost", "取消");
      cancel.addEventListener("click", () => cancelRecheck(run.id));
      const restart = el("button", "amber", "取消并重开");
      restart.addEventListener("click", () => restartRecheck(run.id));
      actions.append(cancel, restart);
    } else {
      const start = el("button", null, "开始复查");
      start.addEventListener("click", () => startRecheck(a.ip));
      actions.appendChild(start);
    }
    if (actions.children.length) card.appendChild(actions);
    wrap.appendChild(card);
  }
}

function renderPool(state) {
  const grid = $("#pool");
  grid.innerHTML = "";
  for (const a of state.addresses) {
    const cell = el("div", "cell " + a.state);
    cell.appendChild(el("div", "ip", a.ip));
    const parts = [STATUS_LABELS[a.state] || a.state];
    if (a.state === "leased" && a.device_name) parts.push(a.device_name);
    if (a.state === "quarantined" && a.recheck && a.recheck.status === "running") parts.push("复查中");
    cell.appendChild(el("div", "meta", parts.join(" · ")));
    grid.appendChild(cell);
  }
}

function renderHistory(state) {
  const wrap = $("#lease-history");
  wrap.innerHTML = "";
  const rows = state.leases.slice(0, 30);
  if (!rows.length) {
    wrap.appendChild(el("p", "meta", "还没有租约记录。"));
    return;
  }
  for (const l of rows) {
    const card = el("div", "card");
    const title = el("div", "title");
    title.appendChild(el("strong", null, l.ip));
    title.appendChild(el("span", "badge " + (l.status === "active" ? "leased" : "quarantined"),
      l.status === "active" ? "生效" : "已撤销"));
    card.appendChild(title);
    card.appendChild(el("div", "meta",
      `${l.device_name} · ${l.created_at}${l.ended_at ? " → " + l.ended_at : ""} · ${l.id.slice(0, 10)}…`));
    wrap.appendChild(card);
  }
}

function renderWaitQueue(state) {
  const wrap = $("#wait-queue");
  if (!wrap) return;
  wrap.innerHTML = "";
  const waiters = state.waiters || [];
  const events = state.wait_events || [];
  if (!waiters.length && !events.length) return;

  if (waiters.length) {
    const block = el("div", "wait-block");
    block.appendChild(el("div", "wait-title",
      `排队等待中 ${waiters.length} 笔 · 按登记顺序领取池中最小可用 IPv4`));
    for (const w of waiters) {
      const row = el("div", "wait-row waiting");
      row.appendChild(el("span", "wait-seq", `#${w.seq}`));
      row.appendChild(el("span", "wait-name", w.device_name));
      row.appendChild(el("span", "wait-remain",
        `剩余 ${(Math.max(0, w.remaining_ms) / 1000).toFixed(1)}s`));
      block.appendChild(row);
    }
    wrap.appendChild(block);
  }

  if (events.length) {
    const block = el("div", "wait-block");
    block.appendChild(el("div", "wait-title", "最近等待结果（新租约入库 / 超时不留租约）"));
    for (const e of events.slice(0, 8)) {
      const row = el("div", "wait-row " + e.outcome);
      let tail;
      if (e.outcome === "served") {
        tail = `→ ${e.ip} 新租约已入库`;
      } else if (e.outcome === "timeout") {
        tail = "→ 等待超时，未留下租约";
      } else {
        tail = "→ 已取消";
      }
      const time = e.at ? e.at.replace("T", " ").slice(11, 19) : "";
      row.textContent = `#${e.seq} ${e.device_name} ${tail}${time ? " · " + time : ""}`;
      block.appendChild(row);
    }
    wrap.appendChild(block);
  }
}

function renderCounts(state) {
  const wrap = $("#counts");
  wrap.innerHTML = "";
  wrap.appendChild(el("span", null, `池容量 ${state.pool_size}`));
  for (const [key, label] of Object.entries(STATUS_LABELS)) {
    wrap.appendChild(el("span", null, `${label} ${state.counts[key] || 0}`));
  }
  if (state.max_wait_ms) {
    wrap.appendChild(el("span", null, `等待上限 ${state.max_wait_ms / 1000}s`));
  }
}

async function refresh() {
  try {
    const state = await api("/api/state");
    renderCounts(state);
    renderLeases(state);
    renderQuarantine(state);
    renderPool(state);
    renderHistory(state);
    renderWaitQueue(state);
  } catch (err) { toast("刷新失败：" + err.message, "error"); }
}

function init() {
  $("#lease-form").addEventListener("submit", lease);
  $("#probe-outcome").addEventListener("change", syncSecondOptions);
  syncSecondOptions();
  refresh();
  setInterval(refresh, 1000);
}

document.addEventListener("DOMContentLoaded", init);
