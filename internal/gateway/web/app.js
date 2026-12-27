// The web page (ADR 0011): a client of the public API and nothing more.
// Text from the API only ever becomes text nodes, never markup.

const $ = (id) => document.getElementById(id);
const el = (tag, props = {}, ...children) => {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
};
/** Changes text only when it differs, so that a selection survives a refresh. */
const setText = (e, text) => { if (e.textContent !== text) e.textContent = text; };
const say = (text) => setText($("status"), text);

// --- API ---------------------------------------------------------------------

let key = sessionStorage.getItem("cms.key") ?? "";

/** "name taken" → "Name taken."; a field such as cpu_millis keeps its spelling. */
const sentence = (s) => (/^\w*_/.test(s) ? s : s[0].toUpperCase() + s.slice(1)) + (/[.?!]$/.test(s) ? "" : ".");

class Problem extends Error {
  constructor(status, body) {
    super(sentence(body?.detail || body?.title || `the server answered ${status}`));
    this.status = status;
  }
}
/** The request may or may not have arrived. */
class Unreachable extends Error {
  constructor() { super("The API cannot be reached. Is the stack running?"); }
}

async function api(method, path, { body, headers } = {}) {
  let res;
  try {
    res = await fetch("/v1" + path, {
      method,
      headers: { "X-API-Key": key, ...(body && { "Content-Type": "application/json" }), ...headers },
      body: body && JSON.stringify(body),
    });
  } catch { throw new Unreachable(); }
  const data = await res.json().catch(() => null);
  if (!res.ok) throw new Problem(res.status, data);
  return data;
}

// --- words and numbers ---------------------------------------------------------

const number = (n, digits = 2) => n.toLocaleString("en", { maximumFractionDigits: digits });

function duration(minutes) {
  if (minutes < 1) return `${Math.round(minutes * 60)} s`;
  if (minutes < 60) return `${Math.round(minutes)} min`;
  const h = Math.floor(minutes / 60), m = Math.round(minutes % 60);
  return m ? `${h} h ${m} min` : `${h} h`;
}
const seconds = (from, to) => {
  const s = (Date.parse(to) - Date.parse(from)) / 1000;
  return s < 0.1 ? "under 0.1 s" : `${number(s, s < 10 ? 1 : 0)} s`;
};
const mib = (bytes) => number(bytes / 1048576, 0);

/** Rounded down, so that a missed target never looks met. */
const percent = (p) => `${number(Math.floor(p * 100) / 100)}%`;

// --- workflows -----------------------------------------------------------------

const WORDS = {
  ReserveQuota: "Reserve quota", PullImage: "Pull image", CreateContainer: "Create container", StartContainer: "Start container",
  ReleaseQuota: "Release quota", RemoveContainer: "Remove container", StopContainer: "Stop container",
  MarkDeleting: "Block other changes", RestoreState: "Allow changes again",
};
const PLANNED = {
  CreateContainer: ["ReserveQuota", "PullImage", "CreateContainer", "StartContainer"],
  DeleteContainer: ["MarkDeleting", "RemoveContainer", "ReleaseQuota"],
};
const words = (name) => WORDS[name] ?? name;
const running = (saga) => !saga || saga.status === "RUNNING_STEP" || saga.status === "COMPENSATING";

/** Draws a workflow's steps; see "The track" in app.css. */
function drawTrack(type, saga) {
  const last = { forward: new Map(), compensate: new Map() };
  for (const s of saga?.steps ?? []) last[s.direction]?.set(s.step, s); // a later attempt replaces an earlier one
  const count = Math.max(PLANNED[type].length, ...last.forward.keys());
  const failed = [...last.forward.values()].find((s) => s.status === "FAILED" || s.status === "TIMED_OUT");
  const undoing = last.compensate.size > 0;
  const ol = el("ol");
  ol.style.setProperty("--steps", count);

  const stop = (kind, column, step, name) => {
    const li = el("li", { className: `stop ${kind}` });
    li.style.gridColumn = column;
    if (name) li.append(el("b", {}, words(name)));
    let note = "";
    if (step?.status === "STARTED") note = "in progress";
    else if (step?.status === "TIMED_OUT") note = "took too long";
    else if (step?.status === "FAILED") note = "failed";
    else if (step?.finished_at) note = (step.direction === "compensate" ? "undone in " : "") + seconds(step.started_at, step.finished_at);
    if (step?.attempt > 1) note += `, attempt ${step.attempt}`;
    if (note) li.append(el("span", {}, note));
    ol.append(li);
    return li;
  };

  for (let i = 1; i <= count; i++) {
    const s = last.forward.get(i);
    const kind = !s ? "todo" : s.status === "SUCCEEDED" ? "done" : s.status === "STARTED" ? "now" : "fail";
    const li = stop(kind + (i === count ? " end" : ""), i, s, s?.name ?? PLANNED[type][i - 1]);
    if (undoing && s === failed) { li.classList.add("turn"); li.append(el("i")); }
  }
  if (undoing) {
    for (let i = failed?.step ?? count; i >= 1; i--) {
      const s = last.compensate.get(i);
      const under = failed && i === failed.step;
      if (under && !s) continue;
      const kind = !s ? "pass" : s.status === "STARTED" ? "now" : s.status === "SUCCEEDED" ? "done" : "fail";
      const li = stop(`back ${kind}${under ? " under" : ""}${i === 1 ? " first" : ""}`, i, s, s?.name);
      if (!s) li.setAttribute("aria-hidden", "true");
    }
  }
  return ol;
}

function outcome(type, saga) {
  if (running(saga)) return "";
  const reason = saga.error.replace(/^[A-Z_]+: /, "");
  switch (saga.status) {
    case "COMPLETED":
      return `${type === "CreateContainer" ? "Created" : "Deleted"} in ${seconds(saga.created_at, saga.updated_at)}.`;
    case "COMPENSATED":
      return type === "CreateContainer"
        ? `Not created: ${reason}. ${saga.steps.some((s) => s.direction === "compensate") ? "Every finished step was undone, and nothing" : "Nothing"} counts against your quota.`
        : `Not deleted: ${reason}. The container is as it was.`;
    default:
      return `Stopped halfway: ${reason}. An operator has to look at workflow ${saga.id}.`;
  }
}

// --- state ---------------------------------------------------------------------

const boxes = new Map(); // container ID → box
let shown = 50;          // how many containers to ask for; the API allows 200
const slots = { busy: false };

/** Workflows this tab started, so that they survive a reload. */
const loadStarted = () => { try { return JSON.parse(sessionStorage.getItem("cms.sagas")) ?? []; } catch { return []; } };
const saveStarted = () => sessionStorage.setItem("cms.sagas", JSON.stringify(
  [...boxes.values()].filter((b) => b.saga).slice(0, 50)
    .map((b) => ({ container: b.id, name: b.name, image: b.image, saga: b.saga.id, type: b.saga.type }))));

function box(id, name, image) {
  let b = boxes.get(id);
  if (b) return b;
  b = { id, name, image, container: null, saga: null, uptime: null, up: null, checked: 0, open: false, acting: "", details: null };
  b.root = el("li", { className: "box" });
  b.toggle = el("button", { type: "button", className: "plain" });
  b.toggle.setAttribute("aria-expanded", "false");
  b.toggle.addEventListener("click", () => toggle(b));
  b.what = el("p", { className: "what" });
  b.state = el("p", { className: "state" });
  b.uptimeText = el("p", { className: "uptime" }, el("b"), el("span"));
  b.acts = el("div", { className: "acts" });
  b.error = el("p", { className: "error", hidden: true });
  b.error.setAttribute("role", "alert");
  b.track = el("div", { className: "track", hidden: true });
  b.more = el("div", { className: "more", hidden: true });
  b.root.append(
    el("div", { className: "head" },
      el("div", {}, el("h3", { className: "name" }, b.toggle), b.what),
      el("div", {}, b.state, b.uptimeText), b.acts),
    b.error, b.track, b.more);
  boxes.set(id, b);
  return b;
}

function drop(b) {
  b.root.remove();
  boxes.delete(b.id);
  saveStarted();
}

// --- drawing a container ---------------------------------------------------------

function stateOf(b) {
  if (b.acting) return ["busy", b.acting];
  const s = b.saga;
  if (s && running(s.data)) {
    if (s.data?.status === "COMPENSATING") return ["busy", "Undoing"];
    return ["busy", s.type === "CreateContainer" ? "Being created" : "Being deleted"];
  }
  if (!b.container) {
    if (s?.type === "DeleteContainer" && s.data.status === "COMPLETED") return ["", "Deleted"];
    return ["failed", "Not created"];
  }
  switch (b.container.state) {
    case "RUNNING": return b.up === false ? ["down", "Down"] : ["up", "Running"];
    case "STOPPED": return ["", "Stopped"];
    case "FAILED": return ["failed", "Not created"];
    case "DELETING": return ["busy", "Being deleted"];
    default: return ["busy", "Being created"];
  }
}

function uptimeOf(b) {
  const u = b.uptime;
  if (!u || !b.container || !["RUNNING", "STOPPED"].includes(b.container.state)) return ["", false, ""];
  if (u.uptime_percent === null) return ["Uptime not measured yet", false, `Target ${number(u.sla_target, 3)}%`];
  const budget = u.error_budget_minutes < 0
    ? `${duration(-u.error_budget_minutes)} more downtime this month than the target allows`
    : `${duration(u.error_budget_minutes)} of downtime left this month`;
  return [`${percent(u.uptime_percent)} uptime, target ${number(u.sla_target, 3)}%`, u.status === "breached", budget];
}

const ACTIONS = {
  start: ["Start", "Starting"], stop: ["Stop", "Stopping"], restart: ["Restart", "Restarting"],
};

function actionsOf(b) {
  if (b.saga && running(b.saga.data)) return [];
  if (!b.container) return ["dismiss"];
  switch (b.container.state) {
    case "RUNNING": return ["stop", "restart", "delete"];
    case "STOPPED": return ["start", "delete"];
    case "FAILED": return ["delete"];
    default: return [];
  }
}

function draw(b) {
  const [kind, label] = stateOf(b);
  b.root.className = `box ${kind}`;
  setText(b.toggle, b.name);
  setText(b.state, label);
  const [uptime, below, budget] = uptimeOf(b);
  setText(b.uptimeText.firstChild, uptime);
  setText(b.uptimeText.lastChild, budget);
  b.uptimeText.classList.toggle("below", below);

  const ports = (b.container?.state === "RUNNING" && b.container.ports) || [];
  const what = JSON.stringify([b.image, ports]);
  if (b.what.dataset.drawn !== what) {
    b.what.dataset.drawn = what;
    b.what.replaceChildren(b.image);
    for (const p of ports.filter((p) => p.host)) {
      const at = `${location.hostname}:${p.host}`;
      b.what.append(el("br"), p.protocol === "tcp"
        ? el("a", { href: `http://${at}`, target: "_blank", rel: "noopener noreferrer" }, at) : `${at}/udp`);
    }
  }

  const acts = actionsOf(b).join();
  if (b.acts.dataset.drawn !== acts) {
    b.acts.dataset.drawn = acts;
    b.acts.replaceChildren(...actionsOf(b).map((a) => {
      const text = a === "delete" ? "Delete" : a === "dismiss" ? "Dismiss" : ACTIONS[a][0];
      const btn = el("button", { type: "button", className: "quiet" }, text);
      btn.setAttribute("aria-label", `${text} ${b.name}`);
      btn.addEventListener("click", () => (a === "delete" ? remove(b) : a === "dismiss" ? drop(b) : act(b, a)));
      return btn;
    }));
  }
  for (const btn of b.acts.children) btn.disabled = !!b.acting;

  b.track.hidden = !b.saga;
  const track = b.saga && JSON.stringify([b.saga.type, b.saga.data]);
  if (b.saga && b.track.dataset.drawn !== track) {
    b.track.dataset.drawn = track;
    b.track.replaceChildren(drawTrack(b.saga.type, b.saga.data));
    const text = outcome(b.saga.type, b.saga.data);
    if (text) {
      const line = el("p", { className: "outcome" }, text);
      if (b.container) {
        const hide = el("button", { type: "button", className: "plain" }, "Hide steps");
        hide.addEventListener("click", () => { b.saga = null; saveStarted(); draw(b); b.toggle.focus(); });
        line.append(" ", hide);
      }
      b.track.append(line);
    }
  }
  if (b.open) drawDetails(b);
}

const POLICIES = { "no": "Leave it down", "on-failure": "Restart it on an error", "always": "Always restart it", "unless-stopped": "Restart it" };

function drawDetails(b) {
  const c = b.container;
  if (!c) return b.more.replaceChildren(el("p", {}, "There is nothing more to show."));
  if (!b.more.querySelector(".facts")) {
    b.facts = el("dl", { className: "facts" });
    b.logs = el("pre", { className: "logs", tabIndex: 0 });
    b.logs.setAttribute("aria-label", `Last log lines of ${b.name}`);
    b.more.replaceChildren(b.facts, el("h3", {}, "Last log lines"), b.logs);
  }
  const s = c.state === "RUNNING" && b.up !== false ? b.details?.stats : null;
  const facts = [
    ["CPU", `${s ? `${number(s.cpu_percent / 100)} of ` : ""}${number(c.cpu_millis / 1000)} cores`],
    ["Memory", `${s ? `${mib(s.memory_bytes)} of ` : ""}${c.memory_mib} MiB`],
    ["Health check", c.health_path || "The process is running"],
    ["After a crash", POLICIES[c.restart_policy] ?? c.restart_policy],
    ["Environment variables", c.env_keys.join(", ") || "None"],
    ["Created", new Date(c.created_at).toLocaleString()],
    ["Container ID", c.id],
  ];
  if (b.facts.children.length !== facts.length) {
    b.facts.replaceChildren(...facts.map(([name]) => el("div", {}, el("dt", {}, name), el("dd"))));
  }
  facts.forEach(([, value], i) => setText(b.facts.children[i].lastChild, value));
  const lines = b.details?.logs;
  const atEnd = b.logs.scrollHeight - b.logs.scrollTop - b.logs.clientHeight < 8;
  setText(b.logs, !lines ? "Loading" : lines.length ? lines.map((l) => l.line).join("\n") : "It has not logged anything.");
  if (atEnd) b.logs.scrollTop = b.logs.scrollHeight;
}

// --- what people do ----------------------------------------------------------------

function fail(b, err) {
  b.error.hidden = !err;
  setText(b.error, err ? err.message : "");
}

function toggle(b) {
  b.open = !b.open;
  b.more.hidden = !b.open;
  b.toggle.setAttribute("aria-expanded", String(b.open));
  if (b.open) { draw(b); refreshDetails(b).catch(() => {}); }
}

async function act(b, action) {
  fail(b, null);
  b.acting = ACTIONS[action][1];
  draw(b);
  try {
    b.container = await api("POST", `/containers/${b.id}/${action}`);
    b.up = null; // what the last probes saw is out of date now
    b.settling = Date.now() + 20000;
    say(`${b.name}: ${action === "stop" ? "stopped" : action === "start" ? "started" : "restarted"}`);
  } catch (err) {
    if (err.status === 401) return signOut(err);
    fail(b, err);
  } finally {
    b.acting = "";
    draw(b);
  }
}

function remove(b) {
  if (b.container?.state === "FAILED") return confirmed(b); // it never ran, so there is nothing to lose
  const d = $("confirm");
  setText($("confirmtitle"), `Delete ${b.name}?`);
  d.returnValue = "keep";
  d.onclose = () => { if (d.returnValue === "delete") confirmed(b); };
  d.showModal();
}

async function confirmed(b) {
  fail(b, null);
  b.acting = "Being deleted";
  draw(b);
  try {
    follow(b, (await api("DELETE", `/containers/${b.id}`)).saga_id, "DeleteContainer");
  } catch (err) {
    if (err.status === 401) return signOut(err);
    fail(b, err);
  } finally {
    b.acting = "";
    if (boxes.has(b.id)) draw(b);
  }
}

function follow(b, id, type) {
  b.saga = { id, type, data: null, gone: 0 };
  saveStarted();
  draw(b);
  soon();
}

const EXAMPLES = {
  web: { image: "nginx:1.27-alpine", cpu: "0.25", memory: "128", port: "80", health: "/" },
  typo: { image: "nginx:no-such-tag", cpu: "0.1", memory: "64", port: "", health: "" },
};

function readSpec(form) {
  const v = Object.fromEntries(new FormData(form));
  const spec = {
    name: v.name.trim(), image: v.image.trim(),
    cpu_millis: Math.round(Number(v.cpu) * 1000), memory_mib: Number(v.memory),
    restart_policy: v.restart,
  };
  if (v.port) spec.ports = [{ container: Number(v.port) }];
  if (v.health.trim()) spec.health_path = v.health.trim();
  if (v.sla) spec.sla_target = Number(v.sla);
  const env = {};
  for (const line of v.env.split("\n").filter((l) => l.trim())) {
    const at = line.indexOf("=");
    if (at < 1) throw new Error("Write each environment variable as NAME=value.");
    env[line.slice(0, at).trim()] = line.slice(at + 1);
  }
  if (Object.keys(env).length) spec.env = env;
  return spec;
}

/** Empties the name for the next container and keeps the rest. Only a reset
    makes the browser forget that the field was filled in, and not call it wrong. */
function clearName(form) {
  const kept = [...form.elements].filter((f) => f.name && f.name !== "name").map((f) => [f, f.value]);
  form.reset();
  for (const [field, value] of kept) field.value = value;
}

/** A create that got no answer is sent again with the same key, so that trying
    again cannot make two containers (FR-GW-06). */
let attempt = { body: "", key: "" };

async function create(event) {
  event.preventDefault();
  const form = event.target, button = form.querySelector("[type=submit]");
  setText($("createerror"), "");
  button.disabled = true;
  try {
    const spec = readSpec(form), body = JSON.stringify(spec);
    if (attempt.body !== body) attempt = { body, key: `web-${Date.now()}-${crypto.getRandomValues(new Uint32Array(2)).join("-")}` };
    const res = await api("POST", "/containers", { body: spec, headers: { "Idempotency-Key": attempt.key } });
    attempt = { body: "", key: "" };
    const b = box(res.container_id, spec.name, spec.image);
    $("list").prepend(b.root);
    follow(b, res.saga_id, "CreateContainer");
    say(`Creating ${spec.name}`);
    clearName(form);
    if (matchMedia("(max-width: 60rem)").matches) b.root.scrollIntoView({ block: "center" });
  } catch (err) {
    if (err.status === 401) return signOut(err);
    // After an answer the request is settled; only an unanswered one is repeated.
    if (!(err instanceof Unreachable) && !(err.status >= 500)) attempt = { body: "", key: "" };
    setText($("createerror"), err instanceof Unreachable ? `${err.message} Your entries are kept: create it again when it is back.` : err.message);
  } finally {
    button.disabled = false;
  }
}

// --- keeping up to date ----------------------------------------------------------------

const TICK = 2000, FAST = 400, PROBES = 10000;
let timer, pending = false, session = 0;

/** Refreshes now, or right after the refresh that is under way. */
function soon() {
  clearTimeout(timer);
  timer = setTimeout(tick, 0);
}

async function tick() {
  if (pending || !key || document.hidden) return;
  pending = true;
  const mine = session;
  let wait = TICK;
  try {
    await refresh(mine);
    if (mine !== session) return;
    $("notice").hidden = true;
    if ([...boxes.values()].some((b) => b.saga && running(b.saga.data))) wait = FAST;
  } catch (err) {
    if (mine !== session) return;
    if (err.status === 401) return signOut(err);
    setText($("notice"), `${err.message} Trying again every few seconds.`);
    $("notice").hidden = false;
    wait = 4000;
  } finally {
    pending = false;
    clearTimeout(timer);
    if (key) timer = setTimeout(tick, mine === session ? wait : 0);
  }
}

async function refresh(mine) {
  const active = [...boxes.values()].filter((b) => b.saga && (!b.saga.data || running(b.saga.data)));
  await Promise.all(active.map(async (b) => {
    const saga = b.saga;
    try {
      saga.data = await api("GET", `/sagas/${saga.id}`);
    } catch (err) {
      if (err.status !== 404) throw err;
      b.saga = null; // another user's or an old stack's workflow
      saveStarted();
    }
    if (!running(saga.data)) say(`${b.name}: ${outcome(saga.type, saga.data)}`);
  }));
  // Asked after the workflows, so that a finished one finds its container.
  const [{ containers, next_page_token: rest }, quota] = await Promise.all([
    api("GET", `/containers?page_size=${shown}`), api("GET", "/me/quota")]);
  if (mine !== session) return;
  drawQuota(quota);

  const listed = new Map(containers.map((c) => [c.id, c]));
  for (const c of containers) {
    const b = box(c.id, c.name, c.image);
    if (!b.acting) b.container = c;
    b.name = c.name;
    b.image = c.image;
  }
  for (const b of [...boxes.values()]) {
    if (listed.has(b.id)) continue;
    b.container = null;
    const s = b.saga;
    // A deleted container stays long enough to see that it is gone.
    if (s?.type === "DeleteContainer" && s.data?.status === "COMPLETED") s.gone ||= Date.now();
    if (!s || (s.gone && Date.now() - s.gone > 6000)) drop(b);
  }
  arrange(containers);
  for (const b of boxes.values()) draw(b);
  $("empty").hidden = boxes.size > 0;
  $("more").hidden = !rest || shown >= 200;
  $("toomany").hidden = !rest || shown < 200;
  await Promise.all([refreshUptime(), ...[...boxes.values()].filter((b) => b.open).map(refreshDetails)]);
}

/** Newest first, as the API lists them; what only this tab knows comes on top.
    Moves a row only when it is out of place, which would drop its focus. */
function arrange(containers) {
  const known = new Set(containers.map((c) => c.id));
  const order = [...[...boxes.values()].filter((b) => !known.has(b.id)), ...containers.map((c) => boxes.get(c.id))];
  order.forEach((b, i) => {
    const there = $("list").children[i];
    if (there !== b.root) $("list").insertBefore(b.root, there ?? null);
  });
}

/** Asks for the uptime of the containers on screen, a few at a time: the API
    allows each key a limited number of requests per second. */
async function refreshUptime() {
  if (slots.busy) return;
  slots.busy = true;
  try {
    const due = [...boxes.values()].filter((b) => {
      if (!b.container || !["RUNNING", "STOPPED"].includes(b.container.state) || Date.now() - b.checked < (b.up === null ? TICK : PROBES / 2)) return false;
      const r = b.root.getBoundingClientRect();
      return r.bottom > 0 && r.top < innerHeight;
    }).sort((x, y) => x.checked - y.checked).slice(0, 6);
    await Promise.all(due.map(async (b) => {
      b.checked = Date.now();
      const from = new Date(Date.now() - 20000).toISOString();
      const [month, lately] = await Promise.all([
        api("GET", `/containers/${b.id}/uptime`), api("GET", `/containers/${b.id}/uptime?from=${encodeURIComponent(from)}`)]);
      b.uptime = month;
      // A crashed container stays RUNNING, "meant to be running"; the latest
      // probes tell whether it answers. Right after a start they are too old.
      if (lately.uptime_percent !== null && !(b.settling > Date.now())) b.up = lately.uptime_percent === 100;
      draw(b);
    }));
  } catch (err) {
    if (err.status !== 404 && err.status !== 429) throw err; // deleted meanwhile, or next time
  } finally {
    slots.busy = false;
  }
}

async function refreshDetails(b) {
  if (!b.container || b.reading) return;
  b.reading = true;
  try {
    const [details, logs] = await Promise.all([
      api("GET", `/containers/${b.id}`),
      api("GET", `/containers/${b.id}/logs?tail=100`).catch((err) => {
        if (err instanceof Problem && err.status !== 401) return { lines: [{ line: `No logs: ${err.message}` }] };
        throw err;
      })]);
    b.details = { stats: details.stats, logs: logs.lines };
    drawDetails(b);
  } catch (err) {
    if (err.status !== 404 && err.status !== 429) throw err;
  } finally {
    b.reading = false;
  }
}

function drawQuota({ quota: q, usage: u }) {
  setText($("quota"), `You use ${u.containers} of ${q.max_containers} containers, ${number(u.cpu_millis / 1000)} of ` +
    `${number(q.max_cpu_millis / 1000)} CPU cores and ${number(u.memory_mib, 0)} of ${number(q.max_memory_mib, 0)} MiB`);
}

// --- signing in and out -------------------------------------------------------------------

function signOut(err) {
  key = "";
  session++;
  sessionStorage.clear();
  clearTimeout(timer);
  for (const b of boxes.values()) b.root.remove();
  boxes.clear();
  setText($("quota"), "");
  $("notice").hidden = true;
  if ($("confirm").open) $("confirm").close("keep");
  $("app").hidden = $("forget").hidden = true;
  $("signin").hidden = false;
  setText($("keyerror"), err ? "This key no longer works. It may have been revoked." : "");
  $("key").focus();
}

function signIn() {
  session++;
  $("signin").hidden = true;
  $("app").hidden = $("forget").hidden = false;
  for (const s of loadStarted()) {
    if (PLANNED[s.type]) box(s.container, s.name, s.image).saga = { id: s.saga, type: s.type, data: null, gone: 0 };
  }
  soon();
}

$("keyform").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.target.querySelector("button");
  setText($("keyerror"), "");
  button.disabled = true;
  key = $("key").value.trim();
  try {
    if (!/^[\x21-\x7e]+$/.test(key)) throw new Problem(401); // cannot even be sent
    await api("GET", "/me/quota");
    sessionStorage.setItem("cms.key", key);
    $("key").value = "";
    signIn();
    $("name").focus();
  } catch (err) {
    key = "";
    setText($("keyerror"), err.status === 401 ? "This key is unknown or revoked. Check that you copied all of it." : err.message);
  } finally {
    button.disabled = false;
  }
});
$("forget").addEventListener("click", () => signOut());
$("create").addEventListener("submit", create);
$("more").addEventListener("click", () => { shown = Math.min(200, shown * 2); soon(); });
for (const button of document.querySelectorAll("[data-example]")) {
  button.addEventListener("click", () => {
    const fields = $("create").elements;
    for (const [name, value] of Object.entries(EXAMPLES[button.dataset.example])) fields[name].value = value;
    if (!fields.name.value) fields.name.value = `${button.dataset.example}-${Math.floor(Math.random() * 900 + 100)}`;
    fields.name.focus();
    fields.name.select();
  });
}
document.addEventListener("visibilitychange", () => { if (!document.hidden) soon(); });

if (key) signIn(); else signOut();
