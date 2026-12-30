// A fake document for the page of what waits: enough to run waiting.js under node, press its buttons and read its text.
// Used by tests/test_waiting_page.py, which copies it beside the page's modules.
class Node_ {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.dataset = {}; this.listeners = []; this.disabled = false; }
  setAttribute(name, value) { this.attrs[name] = value; }
  removeAttribute(name) { delete this.attrs[name]; }
  append(...kids) { this.children.push(...kids); }
  replaceChildren(...kids) { this.children = kids; }
  addEventListener(_type, fn) { this.listeners.push(fn); }
  focus() { globalThis.document.activeElement = this; }
  get textContent() { return this.children.map((kid) => (typeof kid === "string" ? kid : kid.textContent)).join(""); }
  set textContent(text) { this.children = text ? [text] : []; }
  all() { return [this, ...this.children.flatMap((kid) => (typeof kid === "string" ? [] : kid.all()))]; }
}
const settle = async () => { for (let k = 0; k < 40; k++) await new Promise((resolve) => setImmediate(resolve)); };

/** The page over *memory*: `memory.page()` answers a load, `memory.act(fields)` an action; one that returns {refused, error} is an HTTP error. */
export async function openPage(memory) {
  const roots = { nav: new Node_("nav"), page: new Node_("main"), status: new Node_("div") };
  const everything = () => Object.values(roots).flatMap((root) => root.all());
  const sent = [];
  globalThis.document = {
    title: "", documentElement: {}, activeElement: null, getElementById: (id) => roots[id], createElement: (tag) => new Node_(tag),
    querySelectorAll: (what) => everything().filter((node) => (what === "button" ? node.tag === "button" : "control" in node.dataset)),
  };
  globalThis.fetch = async (url, options) => {
    let body;
    if (options.method === "POST") { sent.push({ url, headers: options.headers, body: JSON.parse(options.body) }); body = await memory.act(sent.at(-1).body); }
    else body = structuredClone(memory.page());
    return { ok: !body.refused, status: body.refused || 200, json: async () => body };
  };
  await import("./waiting.mjs");
  await settle();
  const kind = (name) => everything().filter((node) => (node.attrs.class || "").split(" ").includes(name));
  return {
    sent, kind, document: globalThis.document,
    text: () => roots.page.textContent, nav: () => roots.nav.textContent, status: () => roots.status.textContent,
    texts: (name) => kind(name).map((node) => node.textContent),
    buttons: () => everything().filter((node) => node.tag === "button").map((node) => node.textContent),
    async press(label, row = "") {
      const within = row ? kind("row").find((node) => node.textContent.includes(row)).all() : everything();
      const button = within.find((node) => node.tag === "button" && node.textContent === label);
      if (button.disabled) return;
      for (const fn of button.listeners) fn();
      await settle();
    },
  };
}
