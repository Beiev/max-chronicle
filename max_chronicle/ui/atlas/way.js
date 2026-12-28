// @ts-check
/**
 * The way of a decision: what happened, what was decided on it, what took its
 * place and what came of it, as the card, the sky and the river show it.
 *
 * The server sends the steps oldest first, each with its ties to earlier ones.
 * Here a tie is put into words, and the steps are found on the map.
 *
 * No DOM here: node:test reads it too.
 */

/**
 * @typedef {{relation: string, to: string, fact?: string}} Tie
 * @typedef {{id: string, when: string | null, kind: string | null, agent?: string, text: string, ties: Tie[],
 *   replaced_by?: string, stale?: object}} Step
 * @typedef {{steps: Step[], cut?: boolean}} Way
 */

const dayFormat = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short" });
const yearFormat = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric" });
const hourFormat = new Intl.DateTimeFormat("en-GB", { hour: "2-digit", minute: "2-digit" });
/** What a record is called in a sentence, for the kinds that have a name worth saying. */
const NAMED = new Set(["decision", "milestone", "finding", "incident", "note", "implementation", "research", "anomaly"]);
const TIES_SAID = 2;
/** A long way is shown this many steps to either side of the one open; the rest at a click. */
const AROUND = 3;

/** Whether a step no longer holds: a newer record took its place, or the operator said so. @param {Step} step */
export const past = (step) => Boolean(step.replaced_by || step.stale);

/**
 * The day of each step, with the hour where two steps share a day and the year where the way spans more than one.
 * @param {Step[]} steps @returns {string[]}
 */
export function moments(steps) {
  const dates = steps.map((step) => (step.when ? new Date(step.when) : null));
  const years = new Set(dates.map((date) => date?.getFullYear()));
  const days = dates.map((date) => (date ? (years.size > 1 ? yearFormat : dayFormat).format(date) : ""));
  return days.map((day, k) => {
    const date = dates[k];
    return date && days.filter((other) => other === day).length > 1 ? `${day}, ${hourFormat.format(date)}` : day;
  });
}

/**
 * How a step is tied to what came before it, in a few words; empty for a step nothing earlier led to.
 * @param {Step[]} steps @param {number} k @param {string[]} when the moments of the steps
 */
export function tieWords(steps, k, when) {
  const step = steps[k], before = k ? steps[k - 1].id : "";
  const said = [], named = step.ties.filter((tie) => tie.relation !== "mentions");
  // What the author named says more than what the words happen to mention; of mentions one is enough, the nearest.
  const nearest = step.ties.find((tie) => tie.to === before) || step.ties[step.ties.length - 1];
  for (const tie of named.length ? named.sort((a, b) => (a.relation === "replaces" ? 0 : 1) - (b.relation === "replaces" ? 0 : 1)) : nearest ? [nearest] : []) {
    const at = steps.findIndex((other) => other.id === tie.to);
    if (at < 0) continue;
    const kind = steps[at].kind || "";
    const which = `the ${NAMED.has(kind) ? kind : "record"} of ${when[at]}`;
    if (tie.fact) said.push(tie.relation === "replaces" ? `new value of ${tie.fact}` : `rests on ${tie.fact}`);
    else if (tie.relation === "replaces") said.push(`replaced ${which}`);
    else if (tie.relation === "because_of") said.push(tie.to === before ? "led to" : `rests on ${which}`);
    else said.push(tie.to === before ? "then" : `mentions ${which}`);
  }
  return [...new Set(said)].slice(0, TIES_SAID).join(", ");
}

/**
 * Which steps of a long way are shown at first: those around the one open.
 * @param {number} count @param {number} at the step open @returns {[number, number]} the first shown and the first after them
 */
export function around(count, at) {
  const room = 2 * AROUND + 1;
  if (count <= room + 1) return [0, count];  // one more step takes no more room than the button that hides it
  const first = Math.min(Math.max(at - AROUND, 0), count - room);
  return [first, first + room];
}

/**
 * The way on the map: its stops, and a stroke for every tie, from the earlier end to the later.
 * @param {Way} way @param {(id: string) => number | undefined} find a node by the id the server knows it by
 * @returns {{stops: number[], strokes: {from: number, to: number, faint: boolean}[]}}
 */
export function onMap(way, find) {
  const stops = [], strokes = [];
  for (const step of way.steps) {
    const to = find(step.id);
    if (to === undefined) continue;
    stops.push(to);
    for (const tie of step.ties) {
      const from = find(tie.to);
      if (from !== undefined && from !== to) strokes.push({ from, to, faint: tie.relation === "mentions" });
    }
  }
  return { stops, strokes };
}
