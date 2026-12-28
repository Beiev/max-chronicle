// @ts-check
/**
 * What the operator writes from the panel: a correction, a mark with its
 * reason, a link to another record. Each is a short form in the place of the
 * card, with its two buttons where the card's own stand.
 *
 * What was typed stays until it is saved or let go: a refusal is said under
 * the form, not instead of it.
 */

import { cut } from "./ink.js";
import { el, kindChip } from "./panel.js";

const SEARCH_WAIT_MS = 250;
const FOUND_MAX = 8;
const shortFormat = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric" });

/**
 * @typedef {{
 *   take: (fields: Record<string, unknown>) => Promise<string | null>, close: () => void,
 *   search: (words: string) => Promise<number[]>,
 * }} Writer take sends an edit and answers with what was wrong, or null once it is done; close brings the card back
 */

export class Editor {
  /** @param {HTMLElement} body @param {HTMLElement} foot @param {import("./model.js").Graph} graph @param {Writer} writer */
  constructor(body, foot, graph, writer) {
    this.body = body;
    this.foot = foot;
    this.graph = graph;
    this.writer = writer;
    /** Which form is open; empty when the card is. @type {"" | "correct" | "end" | "link"} */
    this.open = "";
    /** What a click on a star does while a link is being drawn. @type {((i: number) => void) | null} */
    this.pick = null;
  }

  /** The card is back in the panel. */
  drop() {
    this.open = "";
    this.pick = null;
  }

  /**
   * Lays a form out: a title, its fields, a note under them, and the buttons in the foot.
   * @param {"correct" | "end" | "link"} form @param {string} title @param {string} color @param {HTMLElement[]} fields
   * @param {string} note @param {string} save what the button says; empty for a form without one @param {() => Record<string, unknown>} read
   */
  #show(form, title, color, fields, note, save, read) {
    this.open = form;
    this.pick = null;
    const wrong = el("p", "act-status error");
    wrong.setAttribute("role", "alert");
    this.body.replaceChildren(kindChip(title, color), ...fields, el("p", "form-note", note), wrong);
    const send = async (/** @type {Record<string, unknown>} */ fields) => {
      for (const button of buttons) button.disabled = true;
      wrong.textContent = "";
      const error = await this.writer.take(fields);
      for (const button of buttons) button.disabled = false;
      if (error) wrong.textContent = error;
    };
    /** @type {HTMLButtonElement[]} */ const buttons = [];
    const button = (/** @type {string} */ label, /** @type {string} */ look, /** @type {() => void} */ run) => {
      const b = /** @type {HTMLButtonElement} */ (el("button", look, label));
      b.type = "button";
      b.addEventListener("click", run);
      buttons.push(b);
      return b;
    };
    this.foot.replaceChildren(...(save ? [button(save, "act go", () => send(read()))] : []),
                              button("Cancel", "act", () => this.writer.close()));
    if (save) {
      for (const field of fields) {
        field.addEventListener("keydown", (event) => {
          const key = /** @type {KeyboardEvent} */ (event);
          if (key.key === "Enter" && (key.metaKey || key.ctrlKey)) { key.preventDefault(); send(read()); }
        });
      }
    }
    return send;
  }

  /**
   * A labelled field. @param {string} label @param {string} value @param {{rows?: number, placeholder?: string}} [how]
   * @returns {[HTMLElement, HTMLInputElement | HTMLTextAreaElement]}
   */
  #field(label, value, how = {}) {
    const box = el("label", "field", label);
    const input = /** @type {HTMLInputElement | HTMLTextAreaElement} */ (el(how.rows ? "textarea" : "input"));
    input.value = value;
    if (how.rows) input.setAttribute("rows", String(how.rows));
    if (how.placeholder) input.setAttribute("placeholder", how.placeholder);
    box.append(input);
    return [box, input];
  }

  /** @param {number} i @param {any} item the full record */
  correct(i, item) {
    const node = this.graph.nodes[i];
    const [textBox, text] = this.#field("What holds now", item.text || node.l, { rows: Math.min(14, 4 + Math.floor((item.text || "").length / 60)) });
    const [valueBox, value] = this.#field(item.holds ? `Fact ${item.holds.slot}` : "", item.holds ? item.holds.value : "");
    const [whyBox, why] = this.#field("Why", "", { placeholder: "One line is enough" });
    this.#show("correct", `Correct this ${node.c || "record"}`, this.graph.colorOf(node.p),
               item.holds ? [textBox, valueBox, whyBox] : [textBox, whyBox],
               "Saved as a new record signed by you. This one stays in the history and points to yours. Agents get yours first.",
               "Save", () => ({ action: "correct", target: this.graph.memoryId(i), text: text.value, why: why.value,
                                // Untouched it is not sent: what is shown here had its secrets taken out.
                                value: item.holds && value.value !== item.holds.value ? value.value : undefined }));
    text.focus();
    text.setSelectionRange(0, 0);
    text.scrollTop = 0;
  }

  /** @param {number} i */
  end(i) {
    const [box, why] = this.#field("What changed", "", { placeholder: "Optional" });
    this.#show("end", "It no longer holds", this.graph.colorOf(this.graph.nodes[i].p),
               [el("h2", "", cut(this.graph.title(i), 96)), box],
               "Agents stop getting it as current. It stays in the history, and Undo brings it back.", "Mark it",
               () => ({ action: "stale", target: this.graph.memoryId(i), why: why.value }));
    why.focus();
  }

  /** @param {number} i */
  link(i) {
    const graph = this.graph, own = graph.memoryId(i);
    const [box, words] = this.#field("Which one", "", { placeholder: "A word from it, or click a star" });
    const list = el("ul", "found");
    const send = this.#show("link", "Link to another record", graph.colorOf(graph.nodes[i].p), [box, list],
                            "A record rests on an older one, or takes its place.", "", () => ({}));
    let asked = 0, timer = 0;
    const show = (/** @type {number[]} */ found, /** @type {string} */ silence) => {
      const rows = found.filter((o) => o !== i && graph.memoryId(o)).slice(0, FOUND_MAX);
      list.replaceChildren(...rows.map((o) => {
        const row = el("li"), node = graph.nodes[o], other = graph.memoryId(o);
        const later = (node.t || 0) > (graph.nodes[i].t || 0);
        row.append(el("div", "", cut(graph.title(o), 120)),
                   el("div", "sub", [node.t ? shortFormat.format(new Date(node.t * 1000)) : "", node.a || "", node.p === null ? "" : graph.projects[node.p]].filter(Boolean).join(" · ")));
        const buttons = el("div", "actions");
        const choice = (/** @type {string} */ label, /** @type {string} */ relation) => {
          const b = el("button", "act", label);
          b.setAttribute("type", "button");
          b.addEventListener("click", () => send({ action: "link", target: later ? other : own, of: later ? own : other, relation }));
          buttons.append(b);
        };
        if (node.k === "note") choice("This rests on it", "because_of");
        else {
          choice(later ? "It rests on this" : "This rests on it", "because_of");
          choice(later ? "It replaces this" : "This replaces it", "replaces");
        }
        row.append(buttons);
        return row;
      }));
      if (!rows.length && silence) list.append(el("li", "sub", silence));
    };
    words.addEventListener("input", () => {
      clearTimeout(timer);
      const wanted = words.value.trim(), turn = ++asked;
      if (!wanted) { show([], ""); return; }
      timer = window.setTimeout(async () => {
        const found = await this.writer.search(wanted);
        if (turn === asked && this.open === "link") show(found, "Nothing in the memory answers that.");
      }, SEARCH_WAIT_MS);
    });
    this.pick = (o) => { asked++; show([o], ""); };
    words.focus();
  }
}
