// @ts-check
/**
 * The page of what waits for the operator: one list, each question with its answer ready.
 *
 * The first button of a row agrees with what is suggested. An answered row
 * stays in its place as one line with Undo until the page is loaded again;
 * below the list stand the answers of the last two weeks. After every answer
 * the memory is asked again, so the list and the counts are never the page's
 * own guess.
 */

import { Words } from "./words.js";

/** @typedef {import("./words.js").Row} Row */
/** @typedef {import("./words.js").Said} Said */
/** @typedef {import("./words.js").Answered} Answered */
/** @typedef {{ work: number, asleep: number }} Counts */
/** @typedef {{ language: string, tasks: Counts, rows: Row[], answered: Answered[], actions: { enabled: boolean, token: string | null } }} Page */
/** What stands in a row's place once it is answered. @typedef {{ event: string, said: Said }} Done */

const NAV = ["/ui", "/ui/facts", "/ui/search", "/ui/atlas", "/ui/waiting"];
const SECTIONS = /** @type {const} */ (["answer", "differ", "close"]);
const WAITS_FOR_START_MS = 1000;
const START_ATTEMPTS = 60;

/**
 * An element with its text and children; nothing the memory holds is ever read as markup.
 * @param {string} tag @param {Record<string, string>} [attributes] @param {...(Node | string | null)} children
 */
function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  node.append(...children.filter((child) => child !== null));
  return node;
}

/** @param {string} label @param {string} kind @param {() => void} press */
function button(label, kind, press) {
  const node = /** @type {HTMLButtonElement} */ (el("button", { type: "button", class: `btn ${kind}`.trim() }, label));
  node.addEventListener("click", press);
  return node;
}

/** @param {string} id */
const $ = (id) => /** @type {HTMLElement} */ (document.getElementById(id));
/** @param {string} id of a record */
const recordPage = (id) => `/ui/event/${encodeURIComponent(id.slice(id.indexOf(":") + 1))}`;
/** @param {{ project: string | null, task_id: string }} task */
const taskPage = (task) => `/ui/task/${encodeURIComponent(task.project ?? "")}/${encodeURIComponent(task.task_id)}`;

/** @returns {Promise<Page>} */
async function load() {
  for (let attempt = 0; ; attempt++) {
    const response = await fetch("/ui/api/waiting", { headers: { accept: "application/json" } });
    if (response.status === 503 && attempt < START_ATTEMPTS) { await new Promise((next) => setTimeout(next, WAITS_FOR_START_MS)); continue; }
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return response.json();
  }
}

function requestId() {
  if (crypto.randomUUID) return crypto.randomUUID();
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join("");
}

/** @param {Page} first */
function start(first) {
  const words = new Words(first.language);
  let page = first;
  const was = { ...first.tasks };
  /** Every row this visit has shown, in its order. @type {Row[]} */
  let shown = [...first.rows];
  /** @type {Map<string, Done>} */ const done = new Map();
  /** @type {Map<string, string>} */ const failures = new Map();
  let busy = false;
  /** The control to hold the keyboard after the next drawing. */
  let focus = "";

  document.documentElement.lang = words.code;
  document.title = `${words.say.title} · Chronicle`;

  /** @param {Record<string, unknown>} fields */
  async function send(fields) {
    const response = await fetch("/ui/api/atlas/action", {
      method: "POST",
      headers: { "content-type": "application/json", "x-chronicle-token": page.actions.token ?? "" },
      body: JSON.stringify({ ...fields, request_id: requestId() }),
    });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body.error || `HTTP ${response.status}`);
    return body;
  }

  /** The memory as it is now: what else waits, and what no longer does. */
  async function refresh() {
    page = await load();
    const waits = new Map(page.rows.map((row) => [row.key, row]));
    const known = new Set(shown.map((row) => row.key));
    shown = shown.filter((row) => done.has(row.key) || waits.has(row.key)).map((row) => (done.has(row.key) ? row : waits.get(row.key) ?? row));
    shown.push(...page.rows.filter((row) => !known.has(row.key)));
  }

  /** Does *work* with the page held still, then draws it anew. @param {string} key the row a failure belongs to @param {() => Promise<void>} work */
  async function act(key, work) {
    if (busy) return;
    busy = true;
    failures.clear();
    for (const node of document.querySelectorAll("button")) node.disabled = true;
    try { await work(); } catch (failure) { failures.set(key, failure instanceof Error ? failure.message : String(failure)); }
    try { await refresh(); } catch (failure) { failures.set(key, failure instanceof Error ? failure.message : String(failure)); }
    busy = false;
    draw();
  }

  /** @param {Row} row @param {Said} said */
  async function answer(row, said) {
    const body = await send({ action: "answer", target: row.key, said, seen: row.seen });
    done.set(row.key, { event: body.record, said });
    $("status").textContent = words.outcome(row, said);
  }

  /** @param {Row} row @param {Said} said */
  const press = (row, said) => act(row.key, async () => { focus = `undo ${row.key}`; await answer(row, said); });
  /** @param {string} key @param {string} event */
  const undo = (key, event) => act(key, async () => {
    await send({ action: "unanswer", target: event });
    done.delete(key);
    focus = `yes ${key}`;
    $("status").textContent = "";
  });
  const edits = () => shown.filter((row) => row.settles && !done.has(row.key));
  const agreeToAll = () => act("", async () => {
    for (const row of edits()) {
      try { await answer(row, "yes"); } catch (failure) { failures.set(row.key, failure instanceof Error ? failure.message : String(failure)); }
    }
  });

  // ---------- drawing ----------

  /** @param {string} name @param {HTMLElement} node */
  const named = (name, node) => { node.dataset.control = name; return node; };

  /** @param {Row} row */
  function pair(row) {
    if (!row.was || !row.now) return null;
    /** @param {"was" | "now"} side @param {import("./words.js").Side} what */
    const one = (side, what) => el("div", { class: side }, el("small", {}, what.when ? `${words.say[side]} · ${words.date(what.when)}` : words.say[side]), what.text ?? "");
    return el("div", { class: "pair" }, one("was", row.was), one("now", row.now));
  }

  /** @param {Row} row */
  function sources(row) {
    const links = (row.sources ?? []).map((source) => el("a", { href: recordPage(source.id) }, source.asks
      ? words.fill(words.say.asked, { agent: row.agent ?? "", day: words.date(source.when) })
      : words.fill(words.say.record, { day: words.date(source.when) })));
    if (row.task) links.unshift(el("a", { href: taskPage(row.task) }, words.fill(words.say.task, { task: row.task.task_id })));
    if (row.rule === "silent" && row.project) links.push(el("a", { href: `/ui/project/${encodeURIComponent(row.project)}` }, row.project));
    return links.length ? el("p", { class: "sources" }, ...links) : null;
  }

  /** @param {Row} row */
  function tasks(row) {
    if (!row.tasks) return null;
    const several = row.tasks.projects > 1;
    const names = row.tasks.names.map((task) => el("li", {}, el("a", { href: taskPage(task) }, several ? `${task.project} / ${task.task_id}` : task.task_id)));
    const more = row.tasks.count - names.length;
    return el("details", {}, el("summary", {}, words.say.showTasks),
      el("ul", {}, ...names, more > 0 ? el("li", {}, words.fill(words.say.more, { n: more })) : null));
  }

  /** @param {Row} row */
  function drawRow(row) {
    const failure = failures.has(row.key) ? el("p", { class: "failure", role: "alert" }, failures.get(row.key) ?? "") : null;
    const answered = done.get(row.key);
    if (answered) {
      return el("div", { class: "row done" }, el("div", {}, el("p", {}, words.outcome(row, answered.said)), failure),
        named(`undo ${row.key}`, button(words.say.undo, "bare", () => void undo(row.key, answered.event))));
    }
    const [suggested, ...others] = words.answers(row);
    const acts = page.actions.enabled ? el("div", { class: "acts" },
      named(`yes ${row.key}`, button(suggested[1], "main", () => void press(row, suggested[0]))),
      el("div", { class: "rest" }, ...others.map(([said, label]) => button(label, "", () => void press(row, said))))) : null;
    const why = words.why(row);
    return el("div", { class: "row" }, el("div", {}, el("p", { class: "question" }, words.question(row)), pair(row),
      why ? el("p", { class: "why" }, why) : null, tasks(row), sources(row), failure), acts);
  }

  function drawNav() {
    const waits = page.rows.length;
    $("nav").replaceChildren(...NAV.map((href, at) => {
      const link = el("a", { href }, words.say.nav[at]);
      if (href === "/ui/waiting") {
        link.setAttribute("aria-current", "page");
        if (waits) link.append(el("span", { class: "count" }, String(waits)));
      }
      return link;
    }));
  }

  /** The answers of the last two weeks that do not stand in the list already. */
  function drawEarlier() {
    const here = new Set([...done.values()].map((one) => one.event));
    const earlier = page.answered.filter((one) => !here.has(one.event));
    if (!earlier.length) return null;
    return el("details", { class: "answered" }, el("summary", {}, words.fill(words.say.answered, { n: earlier.length })),
      el("ul", {}, ...earlier.map((one) => el("li", {}, el("span", {}, words.earlier(one)),
        page.actions.enabled ? button(words.say.undo, "bare", () => void undo(one.key, one.event)) : null))));
  }

  function draw() {
    drawNav();
    const main = $("page"), earlier = drawEarlier();
    main.removeAttribute("aria-busy");
    if (!shown.length) {
      main.replaceChildren(el("div", { class: "empty" }, el("h1", {}, words.say.nothing), el("p", {}, words.say.when)), ...(earlier ? [earlier] : []));
      return;
    }
    const left = page.rows.length, agreeable = edits().length;
    const failure = failures.get("");
    const head = el("div", { class: "head" },
      el("div", {}, el("h1", {}, left ? words.count(words.say.heading, left) : words.say.settled), el("p", { class: "sum" }, words.sum(page.tasks, was))),
      page.actions.enabled && agreeable > 1 ? button(words.fill(words.say.all, { n: agreeable }), "main", () => void agreeToAll()) : null);
    const sections = SECTIONS.map((section) => {
      const rows = shown.filter((row) => row.section === section);
      return rows.length ? el("section", {}, el("h2", {}, words.say.sections[section]), ...rows.map(drawRow)) : null;
    }).filter((node) => node !== null);
    main.replaceChildren(head, ...(failure ? [el("p", { class: "failure", role: "alert" }, failure)] : []), ...sections, ...(earlier ? [earlier] : []),
      el("p", { class: "foot" }, page.actions.enabled ? words.say.foot : words.say.readOnly));
    if (focus) {
      const node = [...document.querySelectorAll("[data-control]")].find((one) => /** @type {HTMLElement} */ (one).dataset.control === focus);
      /** @type {HTMLElement | undefined} */ (node)?.focus({ preventScroll: true });
      focus = "";
    }
  }

  draw();
}

load().then(start).catch((failure) => {
  const words = new Words(navigator.language || "en");
  $("page").removeAttribute("aria-busy");
  $("page").replaceChildren(el("p", { class: "failure", role: "alert" }, `${words.say.failed} (${failure instanceof Error ? failure.message : failure})`));
});
