// Shared log-name parsing + resolution helpers for the run detail page's
// embedded log panes AND the dedicated logs page. Keeping them in one module
// guarantees the two surfaces interpret the API's log-record names IDENTICALLY
// (the F-04 generation suffix and the F-02 agent segment are a contract
// between the API's storage layer and every UI consumer).

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
export function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

// Extract a protobuf Timestamp's epoch millis from either JSON casing
// ({seconds}/{Seconds}); NaN when absent.
export function timestampMillis(timestamp) {
  if (!timestamp) return Number.NaN;
  const seconds = timestamp.seconds !== undefined ? timestamp.seconds
    : timestamp.Seconds !== undefined ? timestamp.Seconds : undefined;
  if (typeof seconds !== 'number') return Number.NaN;
  return seconds * 1000;
}

// Archived log-record names carry a "#<gen>" suffix (F-04 log history): a
// re-run or automatic retry seals the outgoing attempt's records and frees
// the canonical names for the fresh attempt. Fan-out jobs additionally
// persist each agent's output under AGENT-SCOPED names (F-02 log
// separation): the combined log "job.log.<agent>" and per-step
// "<step>.<agent>.log". Parsing BOTH dimensions lets a log pane offer an
// Attempt picker AND an Agent picker; generation 0 is the CURRENT attempt,
// and an empty agent is the job-level (blended) log.
export function logBaseName(name) {
  const idx = name.lastIndexOf('#');
  if (idx <= 0 || idx === name.length - 1) return {stem: name, gen: 0};
  const gen = Number.parseInt(name.slice(idx + 1), 10);
  if (!Number.isInteger(gen) || gen < 0) return {stem: name, gen: 0};
  return {stem: name.slice(0, idx), gen};
}

// splitLogName decomposes a log record's name into its dimensions: the
// attempt generation ("#N" suffix, F-04), the producing agent (the trailing
// ".<segment>" of a combined log, F-02 log separation; '' = job-level),
// whether the record is a COMBINED log (vs a per-step log), and the STEM
// (the name minus the generation suffix — what the file tabs display).
//
// Shapes (mirror the API's agentScopedLogNames): a COMBINED log is
// "job.log" or "job.log.<agent>" (the ".log" is EMBEDDED, not trailing);
// a PER-STEP log is "<step>.log" or "<step>.<agent>.log" (trailing ".log",
// agent segment before it). Discriminate on the embedded/trailing ".log".
export const COMBINED_BASE = 'job.log'; // mirrors the API's jobLogName constant

export function splitLogName(name) {
  const {stem, gen} = logBaseName(name);
  if (stem === COMBINED_BASE) return {gen, agent: '', combined: true, stem};
  if (stem.startsWith(COMBINED_BASE + '.')) {
    return {gen, agent: stem.slice(COMBINED_BASE.length + 1), combined: true, stem};
  }
  if (stem.endsWith('.log')) {
    // Per-step: "<step>[.<agent>].log". Strip the ".log", then peel a
    // trailing agent segment if more than one dot remains.
    const body = stem.slice(0, -4);
    const dot = body.lastIndexOf('.');
    if (dot > 0) return {gen, agent: body.slice(dot + 1), combined: false, stem};
    return {gen, agent: '', combined: false, stem};
  }
  return {gen, agent: '', combined: false, stem};
}

// normalizeAgent picks the agent the pane should show: the user's preference
// when the listing still offers it, else the job-level ('') view when the
// listing has one, else the alphabetically first agent (a fan-out job's
// records are ALL agent-scoped — there may be no blended view at all, and a
// select whose value matches no option renders blank).
export function normalizeAgent(agents, preferred) {
  if (agents.includes(preferred)) return preferred;
  if (agents.includes('')) return '';
  return [...agents].sort()[0] || '';
}

// pickPreferredLog chooses the file the pane shows for a (generation, agent)
// pair from the job's log listing: the pair's COMBINED log when present,
// else the pair's first record; when the pair is empty, the generation's
// combined log, else its first record; null when the generation has no
// records at all. Candidate filtering ALWAYS runs over the FULL listing —
// deriving candidates from a subset filtered by a DIFFERENT dimension (the
// stale-closure trap: genFiles is filtered by the OLD generation, so
// intersecting it with the NEW one is provably empty) yields an empty pool
// and blanks the pane with "(no output ...)".
export function pickPreferredLog(files, gen, agent) {
  const pair = files.filter(f => {
    const dims = splitLogName(f.name);
    return dims.gen === gen && dims.agent === agent;
  });
  const genOnly = files.filter(f => splitLogName(f.name).gen === gen);
  const candidates = pair.length > 0 ? pair : genOnly;
  return candidates.find(f => splitLogName(f.name).combined)
    || candidates.find(f => f.name === 'job.log')
    || candidates[0]
    || null;
}

// resolveStepLogForAgent finds the file for the SAME STEP the pane is
// currently showing, but for a DIFFERENT agent (the Agent picker's switch).
// The current file's stem identifies the step (agent-scoped "<stem>.<agent>.log"
// or job-level "<stem>.log"); the target is the record with the same stem in
// the same generation for the new agent. Returns null when the new agent has
// no record for that step (the caller then falls back to pickPreferredLog —
// the combined log — rather than blanking the pane). A COMBINED current file
// (job.log[.agent]) has no step identity, so it resolves to null (the
// combined log is the right fallback there).
//
// splitLogName's `stem` is the full name MINUS the generation suffix —
// including the trailing ".log" and the agent segment. The bare step stem
// is recovered by stripping ".log" first, then peeling the trailing agent
// segment (the last dot) when one is present.
function bareStepStem(dims) {
  const body = dims.stem.endsWith('.log') ? dims.stem.slice(0, -4) : dims.stem;
  if (!dims.agent) return body;
  const dot = body.lastIndexOf('.');
  return dot > 0 ? body.slice(0, dot) : body;
}
export function resolveStepLogForAgent(files, currentName, gen, agent) {
  if (!currentName) return null;
  const cur = splitLogName(currentName);
  if (cur.combined || cur.gen !== gen) return null;
  const bareStem = bareStepStem(cur);
  return (files || []).find(f => {
    const d = splitLogName(f.name);
    if (d.gen !== gen || d.agent !== agent || d.combined) return false;
    return bareStepStem(d) === bareStem;
  }) || null;
}

// resolveStepLogForGen finds the file for the SAME STEP the pane is
// currently showing, but in a DIFFERENT generation (the Attempt picker's
// switch). The current file's stem identifies the step (agent-scoped
// "<stem>.<agent>.log" or job-level "<stem>.log"); the target is the record
// with the same stem in the new generation for the same agent. Returns null
// when the new generation has no record for that step (the caller then
// falls back to pickPreferredLog — the generation's combined log — rather
// than blanking the pane). A COMBINED current file has no step identity, so
// it resolves to null (the combined log is the right fallback there).
export function resolveStepLogForGen(files, currentName, gen, agent) {
  if (!currentName) return null;
  // Accepts either a file name ("<stem>.<agent>.log") or a bare step stem
  // ("step2"): a bare stem has no agent segment to peel.
  const bareStem = currentName.includes('.')
    ? bareStepStem(splitLogName(currentName))
    : currentName;
  return (files || []).find(f => {
    const d = splitLogName(f.name);
    if (d.gen !== gen || d.agent !== agent || d.combined) return false;
    return bareStepStem(d) === bareStem;
  }) || null;
}

// resolveLogDims computes everything a log pane needs to render its pickers
// from ONE listing: the generation universe (newest first), the agent
// universe (the UNION across ALL generations — a fan-out job's agents differ
// BETWEEN attempts, and gating the picker on the selected generation made it
// vanish whenever that generation held a single agent), the selected
// generation's agent set (which decides which agent OPTIONS are ENABLED),
// and the DEFENSIVE-BINDING clamps (safeGen/safeAgent): the <select> value
// MUST be one of its rendered options, or React binds value="" (logging the
// NaN warning) and the pane BLANKS — and stays blank because the stray state
// never re-resolves. Clamping to the closest VALID option (derived, not
// stored) keeps the pane coherent through a re-run storm; a later listing
// that restores the drifted pick still honours it.
export function resolveLogDims(logs, logGen, logAgent) {
  const dims = new Map((logs || []).map(l => [l.name, splitLogName(l.name)]));
  const gens = [...new Set([...dims.values()].map(d => d.gen))].sort((a, b) => b - a);
  const safeGen = gens.includes(logGen) ? logGen : (gens.length > 0 ? gens[0] : 0);
  const genFiles = (logs || []).filter(l => dims.get(l.name).gen === safeGen);
  const agentsAcrossGens = new Set();
  for (const dim of dims.values()) agentsAcrossGens.add(dim.agent);
  const agents = [...agentsAcrossGens].sort();
  const agentsInGen = new Set(genFiles.map(l => dims.get(l.name).agent));
  const safeAgent = agentsInGen.has(logAgent)
    ? logAgent
    : (agentsInGen.has('') ? '' : ([...agentsInGen].sort()[0] ?? ''));
  const agentFiles = genFiles.filter(l => dims.get(l.name).agent === safeAgent);
  // Combined logs first (the job's whole-output view), then the per-step
  // logs alphabetically. Consumed by the LEGACY run-detail page's file tabs;
  // the logs page navigates via its rail's step list instead.
  const orderedTabs = [...agentFiles].sort((a, b) => {
    const da = dims.get(a.name), db = dims.get(b.name);
    if (da.combined !== db.combined) return da.combined ? -1 : 1;
    return da.stem.localeCompare(db.stem);
  });
  return {dims, gens, safeGen, safeAgent, agents, agentsInGen, orderedTabs};
}

// genStartTimes maps each attempt GENERATION to the instant it started
// (epoch millis; NaN when unknowable): gen 0 is the CURRENT attempt — its
// start is the job's own started_at. An ARCHIVED generation's start is
// recovered from its EARLIEST log record's createdAt (the first output of
// the attempt ≈ when the attempt began; the listing carries the RFC3339
// string). Consumed by the Attempt picker's option labels.
export function genStartTimes(logs, job) {
  const starts = new Map([[0, timestampMillis(field(job, 'started_at', 'StartedAt'))]]);
  for (const logFile of logs || []) {
    const gen = logBaseName(logFile.name).gen;
    if (gen === 0) continue;
    const at = Date.parse(logFile.createdAt || '');
    if (!Number.isFinite(at)) continue;
    const prev = starts.get(gen);
    if (prev === undefined || at < prev) starts.set(gen, at);
  }
  return starts;
}

// formatAttemptStart renders an attempt's start instant for dense exhibit
// text (the Attempt picker's option labels): the CLOCK TIME for an attempt
// that started today, date + time for an older one (attempts routinely span
// midnight). Empty when the instant is unknown, so callers fall back to a
// bare label.
export function formatAttemptStart(epochMillis) {
  if (!Number.isFinite(epochMillis)) return '';
  const when = new Date(epochMillis);
  return when.toDateString() === new Date().toDateString()
    ? when.toLocaleTimeString()
    : `${when.toLocaleDateString()}, ${when.toLocaleTimeString()}`;
}

// The API stamps every persisted log line with an RFC3339-millisecond prefix
// ("2026-12-23T10:12:49.123Z ", 24 chars + space) carrying the moment the
// target EMITTED it. The logs page's timestamps toggle is a PURE CLIENT-SIDE
// transform of the stored text: OFF strips the prefixes (the clean output
// users expect), ON reveals them. A line lacking a well-formed prefix is
// returned as-is (legacy/archived records, or output that merely LOOKS like
// a stamp), so stripping never eats real content.
const LOG_STAMP_LEN = 24; // "YYYY-MM-DDTHH:mm:ss.sss"
// The stamp is followed by a " │ " separator (space, pipe, space) — the
// gutter divider between the timestamp column and the log text. The full
// prefix is 27 characters.
const LOG_STAMP_PREFIX_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z │ /;
const LOG_STAMP_PREFIX_LEN = 27;

// stripLogStamps removes the per-line emission-stamp prefix from a log body.
// Lines are examined independently: a line whose first 27 characters are a
// valid stamp + " │ " separator loses them; anything else is untouched.
export function stripLogStamps(body) {
  if (!body) return body;
  const lines = body.split('\n');
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (line.length > LOG_STAMP_PREFIX_LEN && LOG_STAMP_PREFIX_RE.test(line.slice(0, LOG_STAMP_PREFIX_LEN))) {
      lines[i] = line.slice(LOG_STAMP_PREFIX_LEN);
    }
  }
  return lines.join('\n');
}

// localizeLogStamps rewrites each per-line emission stamp from the stored
// UTC form ("2026-12-23T10:12:49.123Z │ ") into the BROWSER'S LOCALE —
// both its timezone AND its formatting conventions (date order, 12/24-hour
// clock, digit system, AM/PM markers) via Intl.DateTimeFormat with no
// explicit locale (the browser's default). The separator and the log text
// are untouched. This is the ONLY place a stored time is converted: the
// persisted bytes stay canonical UTC (house rule — UTC everywhere except
// at end-user display), and the conversion happens at the outermost
// presentation layer, per line, only when the timestamps toggle is on. A
// line lacking a well-formed stamp is returned as-is. The formatter is
// built ONCE per call (not per line) and the instant is parsed per line,
// so a log spanning a DST boundary converts each line by the offset in
// force THEN.
const LOG_STAMP_CAPTURE_RE = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3})Z │ /;
export function localizeLogStamps(body) {
  if (!body) return body;
  const lines = body.split('\n');
  // Locale-aware, millisecond-precision, date+time in one string. No
  // explicit locale → the browser's default (the user's locale). The
  // formatter carries the locale's own date/time ordering and clock style.
  const fmt = new Intl.DateTimeFormat(undefined, {
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
    fractionalSecondDigits: 3,
  });
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const m = LOG_STAMP_CAPTURE_RE.exec(line);
    if (!m) continue;
    const instant = new Date(m[1] + 'Z');
    if (Number.isNaN(instant.getTime())) continue;
    lines[i] = fmt.format(instant) + ' │ ' + line.slice(m[0].length);
  }
  return lines.join('\n');
}
