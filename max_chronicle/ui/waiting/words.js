// @ts-check
/**
 * What the page says, in the languages it speaks, and the sentences made of it.
 *
 * A question an agent asks is shown as it was written; everything around it,
 * and the questions of the page's own rules, are said here. The language is the
 * manifest's `settings.language`; one the page does not speak is English.
 *
 * @typedef {{ project: string | null, task_id: string }} TaskName
 * @typedef {{ count: number, last: string, projects: number, names: TaskName[], work: number, asleep: number }} Tasks
 * @typedef {{ when: string | null, text: string | null }} Side
 * @typedef {{ id: string, when: string | null, asks?: boolean }} Source
 * @typedef {{
 *   key: string, section: "answer" | "differ" | "close", rule: "ask" | "silent" | "silent_few" | "finished", settles: boolean,
 *   seen: string, project: string | null, state: string | null, question?: string, suggest?: string, other?: string | null,
 *   why?: string | null, agent?: string, when?: string, sources?: Source[], task?: TaskName, was?: Side, now?: Side, tasks?: Tasks
 * }} Row
 * @typedef {{ event: string, key: string, said: string, when: string, question: string | null, label: string | null, tasks: number, state: string | null }} Answered
 * @typedef {"yes" | "old" | "no" | "later"} Said
 */

const EN = {
  nav: ["Overview", "Facts", "Search", "Atlas", "Waiting for you"],
  title: "Waiting for you",
  heading: { one: "{n} decision", other: "{n} decisions" },
  settled: "All settled",
  nothing: "Nothing waits",
  when: "Something will appear when an agent asks, or when a project has been silent for a month.",
  work: { one: "{n} task at work", other: "{n} tasks at work" },
  asleep: { one: "{n} asleep", other: "{n} asleep" },
  before: "{now}, {was} before",
  all: "Agree to the memory edits: {n}",
  sections: { answer: "Needs your answer", differ: "Records disagree", close: "Can be closed" },
  was: "Before", now: "Now",
  later: "Later", leave: "Leave", old: "The old one", both: "Both hold", undo: "Undo",
  record: "record of {day}", asked: "asked by {agent}, {day}", task: "task {task}",
  showTasks: "Show the tasks", more: "and {n} more",
  finished: { one: "{n} task is finished but counts as open", other: "{n} tasks are finished but count as open" },
  finishedWhy: "Their last checkpoints left neither steps nor questions.",
  silent: { one: "{project}: {n} task, silent since {day}", other: "{project}: {n} tasks, silent since {day}" },
  silentWhy: "Nobody has worked on this project for over a month. Closed tasks stay in the history.",
  few: { one: "{n} task in a project silent for over a month", other: "{n} tasks in projects silent for over a month" },
  fewWhy: "One or two in each. Closed tasks stay in the history.",
  close: "Close {n}", closeAll: "Close all",
  off: "I will ask again on {day}.", olderHolds: "The older record holds.",
  replaced: "Agents get the new record from now on.", closed: { one: "{n} task closed.", other: "{n} tasks closed." },
  rested: { one: "{n} task put to rest.", other: "{n} tasks put to rest." }, forAgent: "Recorded for the agent that carries it out.",
  answered: "Answered in the last two weeks: {n}",
  foot: "Memory edits delete no record, and each can be undone. Any other answer is only recorded here; an agent carries it out.",
  readOnly: "This server is read-only: answer on the one agents write to.",
  failed: "The memory did not load. Reload the page.",
};

/** @type {typeof EN} */
const RU = {
  nav: ["Обзор", "Факты", "Поиск", "Атлас", "Ждёт тебя"],
  title: "Ждёт тебя",
  heading: /** @type {any} */ ({ one: "{n} решение", few: "{n} решения", other: "{n} решений" }),
  settled: "Всё решено",
  nothing: "Ничего не ждёт",
  when: "Новое появится, когда агент задаст вопрос или проект замолчит на месяц.",
  work: /** @type {any} */ ({ one: "В работе {n} задача", few: "В работе {n} задачи", other: "В работе {n} задач" }),
  asleep: /** @type {any} */ ({ one: "спит {n}", other: "спят {n}" }),
  before: "{now} вместо {was}",
  all: "Согласиться с правками памяти: {n}",
  sections: { answer: "Нужен твой ответ", differ: "Записи расходятся", close: "Можно закрыть" },
  was: "Было", now: "Стало",
  later: "Позже", leave: "Оставить", old: "Старое", both: "Обе", undo: "Отменить",
  record: "запись {day}", asked: "вопрос от {agent}, {day}", task: "задача {task}",
  showTasks: "Показать задачи", more: "и ещё {n}",
  finished: /** @type {any} */ ({ one: "{n} задача закончена, но числится открытой", other: "{n} задач закончены, но числятся открытыми",
    few: "{n} задачи закончены, но числятся открытыми" }),
  finishedWhy: "В последней записи у них не осталось ни шагов, ни вопросов.",
  silent: /** @type {any} */ ({ one: "{project}: {n} задача молчит с {day}", few: "{project}: {n} задачи молчат с {day}", other: "{project}: {n} задач молчат с {day}" }),
  silentWhy: "В проекте больше месяца никто не работал. Закрытые задачи остаются в истории.",
  few: /** @type {any} */ ({ one: "{n} задача в проекте, который молчит больше месяца", few: "{n} задачи в проектах, которые молчат больше месяца",
    other: "{n} задач в проектах, которые молчат больше месяца" }),
  fewWhy: "По одной или по две в каждом. Закрытые задачи остаются в истории.",
  close: "Закрыть {n}", closeAll: "Закрыть все",
  off: "Спрошу снова {day}.", olderHolds: "Верна старая запись.",
  replaced: "Агенты теперь получают новую запись.",
  closed: /** @type {any} */ ({ one: "Закрыта {n} задача.", few: "Закрыты {n} задачи.", other: "Закрыто {n} задач." }),
  rested: /** @type {any} */ ({ one: "Уснула {n} задача.", few: "Уснули {n} задачи.", other: "Уснули {n} задач." }),
  forAgent: "Записано, выполнит агент.",
  answered: "Отвечено за две недели: {n}",
  foot: "Правки памяти не удаляют записи, и каждую можно отменить. Остальные ответы страница только записывает, выполняет их агент.",
  readOnly: "Этот сервер только читает память: ответить можно на том, куда пишут агенты.",
  failed: "Память не загрузилась. Обнови страницу.",
};

const LATER_DAYS = 14;

export class Words {
  /** @param {string} language of the manifest, or of the browser's reader */
  constructor(language) {
    const code = language.toLowerCase().split("-")[0];
    this.code = code === "ru" ? "ru" : "en";
    this.say = this.code === "ru" ? RU : EN;
    this.plural = new Intl.PluralRules(this.code);
    this.day = new Intl.DateTimeFormat(this.code === "ru" ? "ru-RU" : "en-GB", { day: "numeric", month: "long" });
  }

  /** @param {string} pattern @param {Record<string, string | number>} [values] */
  fill(pattern, values = {}) {
    return pattern.replace(/\{(\w+)\}/g, (whole, name) => (name in values ? String(values[name]) : whole));
  }

  /** The form of a phrase that goes with *n*. @param {Record<string, string>} forms @param {number} n @param {Record<string, string | number>} [values] */
  count(forms, n, values = {}) {
    return this.fill(forms[this.plural.select(n)] ?? forms.other, { n, ...values });
  }

  /** @param {string | null | undefined} moment */
  date(moment) { return moment ? this.day.format(new Date(moment)) : ""; }

  /** @param {Row} row */
  question(row) {
    const n = row.tasks?.count ?? 0;
    if (row.rule === "finished") return this.count(this.say.finished, n);
    if (row.rule === "silent") return this.count(this.say.silent, n, { project: row.project ?? "", day: this.date(row.tasks?.last) });
    if (row.rule === "silent_few") return this.count(this.say.few, n);
    return row.question ?? "";
  }

  /** @param {Row} row */
  why(row) {
    return { finished: this.say.finishedWhy, silent: this.say.silentWhy, silent_few: this.say.fewWhy, ask: row.why ?? "" }[row.rule];
  }

  /** The answers a row can be given, the suggested one first. @param {Row} row @returns {[Said, string][]} */
  answers(row) {
    const suggest = row.rule === "ask" ? row.suggest ?? "" : row.rule === "silent" ? this.say.closeAll : this.fill(this.say.close, { n: row.tasks?.count ?? 0 });
    /** @type {[Said, string][]} */
    const other = row.section === "differ" ? [["old", row.other || this.say.old], ["no", this.say.both]] : [["no", row.other || this.say.leave]];
    return [["yes", suggest], ...other, ["later", this.say.later]];
  }

  /** What was asked, closed with a mark, so that another sentence can follow. @param {string} text */
  ended(text) { return /[.?!…]$/.test(text) ? text : `${text}.`; }

  /** What became of a project's tasks. @param {string} project @param {string} did */
  of(project, did) { return `${project}: ${did.charAt(0).toLowerCase()}${did.slice(1)}`; }

  /** What an answer did, on one line. @param {Row} row @param {Said} said @param {number} [now] */
  outcome(row, said, now = Date.now()) {
    const question = this.ended(this.question(row)), n = row.tasks?.count ?? 0;
    const label = this.answers(row).find(([one]) => one === said)?.[1] ?? "";
    const asked = row.rule === "ask" ? `${question} ${label}.` : question;
    if (said === "later") {
      const day = this.date(new Date(now + LATER_DAYS * 86400e3).toISOString());
      return `${question} ${this.fill(this.say.off, { day })}`;
    }
    if (said === "old") return `${question} ${row.other ? `${row.other}.` : this.say.olderHolds}`;
    if (said === "no") return row.rule === "ask" ? asked : `${asked} ${label}.`;
    if (!row.settles) return `${asked} ${this.say.forAgent}`;
    if (row.section === "differ") return `${asked} ${this.say.replaced}`;
    const did = this.count(row.state === "dormant" ? this.say.rested : this.say.closed, n);
    return row.rule === "ask" ? `${question} ${did}` : row.project ? this.of(row.project, did) : did;
  }

  /** An answer given earlier, on one line. @param {Answered} one */
  earlier(one) {
    const plain = one.said === "old" ? this.say.olderHolds : one.said === "later" ? `${this.say.later}.` : `${this.say.leave}.`;
    const label = one.label ? `${one.label}.` : plain;
    const did = one.state ? this.count(one.state === "dormant" ? this.say.rested : this.say.closed, one.tasks) : label;
    const told = one.question ? `${this.ended(one.question)} ${did}` : one.key.startsWith("silent:") ? this.of(one.key.slice(7), did) : did;
    return `${this.date(one.when)} · ${told}`;
  }

  /** How many tasks are at work and asleep now, and how many were. @param {{ work: number, asleep: number }} now @param {{ work: number, asleep: number }} was */
  sum(now, was) {
    const part = (/** @type {"work" | "asleep"} */ key) => {
      const said = this.count(this.say[key], now[key]);
      return now[key] === was[key] ? said : this.fill(this.say.before, { now: said, was: was[key] });
    };
    return `${part("work")}, ${part("asleep")}.`;
  }
}
