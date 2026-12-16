const axios = require("axios");
const http = require("http");
const url = require("url");
const fs = require("fs");
const path = require("path");

/* ================= CONFIG ================= */
const GRAFANA_BASE = "https://monitor-public.trax-cloud.com";
const QUERY_URL = `${GRAFANA_BASE}/api/datasources/proxy/133/bigquery/v2/projects/trax-ortal-prod/queries`;
const FIREBASE_URL = "https://qat-output-default-rtdb.firebaseio.com";

const FIREBASE_PATH_TL       = "/TL Hourly.json";
const FIREBASE_PATH_STAFF    = "/QAT2 Output.json";
const FIREBASE_PATH_FILTERED = "/qat_filtered.json";
const FIREBASE_PATH_PLANNING = "/planning.json";

const FIREBASE_OUTFLOW_URL = "https://projectgap-4b7d9-default-rtdb.firebaseio.com/project-gaps.json";
const OUTFLOW_AUTO_INTERVAL_SEC = Number(process.env.OUTFLOW_INTERVAL_SEC ?? 10);
const OUTFLOW_MAX_RANGE_DAYS = Number(process.env.OUTFLOW_MAX_RANGE_DAYS ?? 92);
const PREVIOUS_WEEK_MODE = (process.env.PREVIOUS_WEEK_MODE || "calendar").toLowerCase();

const QUEUE_FIREBASE_URL = process.env.QUEUE_FIREBASE_URL ||
  "https://thevindu-8fe8b-default-rtdb.firebaseio.com/queue_monitor.json";
const SERVER_PROJECTS_URL = process.env.SERVER_PROJECTS_URL ||
  `${FIREBASE_URL}/${encodeURIComponent("Server Projects")}.json`;
const QUEUE_GRAFANA_URL = `${GRAFANA_BASE}/api/datasources/proxy/29/render`;
const QUEUE_INTERVAL_SEC = Number(process.env.QUEUE_INTERVAL_SEC ?? 3);
const QUEUE_CONCURRENCY = Math.max(1, Number(process.env.QUEUE_CONCURRENCY ?? 5) || 5);
const QUEUE_HEARTBEAT_SEC = Number(process.env.QUEUE_HEARTBEAT_SEC ?? 60);
const QUEUE_PROJECTS_CACHE_SEC = Number(process.env.QUEUE_PROJECTS_CACHE_SEC ?? 30);

const CANCELLATION_FIREBASE_URL = process.env.CANCELLATION_FIREBASE_URL ||
  "https://cancellation-7294a-default-rtdb.firebaseio.com/qat_cancelation_data.json";
const CANCEL_TABLE = "trax-retail.backoffice.qat_cancelation_data";
const CANCEL_STAFF_COLUMN = process.env.CANCEL_STAFF_COLUMN || "user";
const CANCEL_DATE_COLUMN = process.env.CANCEL_DATE_COLUMN || "timestamp";
const COLUMN_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

const PLANNING_HTML_PATH = path.join(__dirname, "planning.html");
const PORT = process.env.PORT || 3000;
const HOST = "0.0.0.0";

const TEAM_LEADERS = ["G26658-OTL", "G25883-OTL", "G22371-OTL", "G23179-OTL"];

const SHEET_BASE = "https://docs.google.com/spreadsheets/d/e/2PACX-1vTcJSktGEdHycbjqLx-YD7-V1DUCH462h64XxaiuyKv9iK6n2FXgh6VAYvFEkS83DI76b2HJfppeuzd/pub";
const STAFF_SHEET_URL = `${SHEET_BASE}?gid=1860286382&output=csv`;
const PROJECT_TASK_SHEET_URL = () => `${SHEET_BASE}?gid=822634964&output=csv&_=${Date.now()}`;

const STAFF_QUERY_CHUNK = Number(process.env.STAFF_QUERY_CHUNK ?? 400);
const ROSTER_CACHE_MS = Number(process.env.ROSTER_CACHE_SEC ?? 300) * 1000;

/* ================= CREDENTIALS ================= */
const AUTH_USER = process.env.AUTH_USER || "admin";
const AUTH_PASS = process.env.AUTH_PASS || "password123";
const GRAFANA_USER = process.env.GRAFANA_USER || "gss.colombo@gssintl.biz";
const GRAFANA_PASS = process.env.GRAFANA_PASS || "Trax15gssc15*";

/* ================= CORS / AUTH ================= */
const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Requested-With, Accept",
  "Access-Control-Allow-Credentials": "true",
  "Access-Control-Max-Age": "86400"
};

function setCorsHeaders(res) {
  Object.entries(CORS_HEADERS).forEach(([k, v]) => res.setHeader(k, v));
}

function authenticate(req) {
  const header = req.headers.authorization;
  if (!header) return false;
  try {
    const [user, pass] = Buffer.from(header.split(" ")[1], "base64").toString("utf8").split(":");
    return user === AUTH_USER && pass === AUTH_PASS;
  } catch {
    return false;
  }
}

/* ================= DATE HELPERS ================= */
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

function parseYMD(raw) {
  const s = raw ? String(raw).trim() : "";
  if (!s || !DATE_RE.test(s)) return null;
  const [y, m, d] = s.split("-").map(Number);
  const c = new Date(Date.UTC(y, m - 1, d));
  if (c.getUTCFullYear() !== y || c.getUTCMonth() !== m - 1 || c.getUTCDate() !== d) return null;
  return s;
}

const parseDateParam = (query) => parseYMD(query && query.date);

function buildDateRangeClause(dateStr) {
  if (dateStr) {
    return `event_timestamp BETWEEN TIMESTAMP('${dateStr} 00:00:00') AND TIMESTAMP('${dateStr} 23:59:59.999999')`;
  }
  return `event_timestamp BETWEEN TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), DAY) AND CURRENT_TIMESTAMP()`;
}

/* ================= SQL HELPERS ================= */
const sqlEscape = (v) => String(v).replace(/\\/g, "\\\\").replace(/'/g, "\\'");
const normalizeIdSql = (v) => sqlEscape(String(v).trim().toUpperCase());

function buildIdMatchSql(column, value) {
  const id = normalizeIdSql(value);
  const col = `UPPER(TRIM(${column}))`;
  return `(${col} = '${id}' OR STARTS_WITH(${col}, '${id}-'))`;
}

function buildIdListMatchSql(column, ids) {
  const list = ids.map(id => `'${normalizeIdSql(id)}'`).join(", ");
  return `UPPER(TRIM(${column})) IN UNNEST([${list}])`;
}

/* ================= OUTFLOW DATE RANGE ================= */
function todayUTC() {
  const n = new Date();
  return new Date(Date.UTC(n.getUTCFullYear(), n.getUTCMonth(), n.getUTCDate()));
}

function addDaysUTC(d, n) {
  const x = new Date(d.getTime());
  x.setUTCDate(x.getUTCDate() + n);
  return x;
}

const ymdUTC = (d) => d.toISOString().slice(0, 10);

function daysBetweenInclusive(from, to) {
  return Math.round((Date.parse(`${to}T00:00:00Z`) - Date.parse(`${from}T00:00:00Z`)) / 86400000) + 1;
}

function resolveOutflowRange(query) {
  const today = todayUTC();
  const todayStr = ymdUTC(today);
  const range = query.range ? String(query.range).trim().toLowerCase() : "";
  const fromRaw = query.from ? String(query.from).trim() : "";
  const toRaw = query.to ? String(query.to).trim() : "";
  let key, from, to;

  if (fromRaw || toRaw) {
    const f = parseYMD(fromRaw);
    const t = parseYMD(toRaw);
    if (!f || !t) return { error: "from and to must both be valid YYYY-MM-DD dates" };
    key = "custom";
    from = f <= t ? f : t;
    to = f <= t ? t : f;
  } else if (range && range !== "today") {
    if (range === "yesterday") {
      key = range;
      from = to = ymdUTC(addDaysUTC(today, -1));
    } else if (range === "day_before") {
      key = range;
      from = to = ymdUTC(addDaysUTC(today, -2));
    } else if (range === "last_week") {
      key = range;
      if (PREVIOUS_WEEK_MODE === "rolling") {
        from = ymdUTC(addDaysUTC(today, -7));
        to = ymdUTC(addDaysUTC(today, -1));
      } else {
        const thisMonday = addDaysUTC(today, -((today.getUTCDay() + 6) % 7));
        from = ymdUTC(addDaysUTC(thisMonday, -7));
        to = ymdUTC(addDaysUTC(thisMonday, -1));
      }
    } else {
      return { error: "range must be one of: today, yesterday, day_before, last_week" };
    }
  } else if (query.date) {
    const d = parseDateParam(query);
    if (!d) return { error: "date must be a valid YYYY-MM-DD date" };
    key = "date";
    from = to = d;
  } else {
    key = "today";
    from = to = todayStr;
  }

  if (from > todayStr) return { error: "The selected dates are in the future" };
  if (to > todayStr) to = todayStr;
  const span = daysBetweenInclusive(from, to);
  if (span > OUTFLOW_MAX_RANGE_DAYS) {
    return { error: `Range too large (${span} days). Maximum is ${OUTFLOW_MAX_RANGE_DAYS} days` };
  }
  return { key, from, to, isToday: from === todayStr && to === todayStr };
}

/* ================= GRAFANA SESSION (FIXED) ================= */
let grafanaSession = process.env.GRAFANA_SESSION || null;
let loginPromise = null;
let rotatePromise = null;
let blockedUntil = 0;
let loginFailures = 0;
let lastLoginError = "";

function readSessionCookie(headers) {
  const match = [].concat(headers["set-cookie"] || []).join("; ").match(/grafana_session=([^;]+)/);
  return match ? match[1] : null;
}

async function loginToGrafana() {
  console.log("🔐 Logging into Grafana...");
  const res = await axios.post(
    `${GRAFANA_BASE}/login`,
    { user: GRAFANA_USER, password: GRAFANA_PASS },
    { maxRedirects: 0, validateStatus: () => true, timeout: 30000 }
  );
  const cookie = readSessionCookie(res.headers);
  if (res.status !== 200 || !cookie) {
    throw new Error(`HTTP ${res.status}: ${JSON.stringify(res.data).slice(0, 300)}`);
  }
  grafanaSession = cookie;
  console.log("✅ Grafana session obtained");
}

async function getGrafanaHeaders() {
  if (!grafanaSession) {
    if (Date.now() < blockedUntil) {
      throw new Error(`Grafana login paused until ${new Date(blockedUntil).toISOString()} (${lastLoginError})`);
    }
    if (!loginPromise) {
      loginPromise = loginToGrafana()
        .then(() => { loginFailures = 0; })
        .catch((err) => {
          loginFailures++;
          const wait = Math.min(60000 * 2 ** (loginFailures - 1), 30 * 60000);
          blockedUntil = Date.now() + wait;
          lastLoginError = err.message;
          console.error(`❌ Grafana login failed: ${err.message}. Retry in ${wait / 1000}s`);
          throw err;
        })
        .finally(() => { loginPromise = null; });
    }
    await loginPromise;
  }
  return { "Content-Type": "application/json", "Cookie": `grafana_session=${grafanaSession}` };
}

function rotateSession() {
  if (!rotatePromise) {
    rotatePromise = axios
      .post(`${GRAFANA_BASE}/api/user/auth-tokens/rotate`, {}, {
        headers: { Cookie: `grafana_session=${grafanaSession}` },
        timeout: 30000
      })
      .then((res) => {
        const cookie = readSessionCookie(res.headers);
        if (cookie) grafanaSession = cookie;
        return !!cookie;
      })
      .catch(() => false)
      .finally(() => { rotatePromise = null; });
  }
  return rotatePromise;
}

async function refreshSession(usedSession) {
  if (grafanaSession !== usedSession) return;
  const rotated = await rotateSession();
  if (!rotated && grafanaSession === usedSession) grafanaSession = null;
}

setInterval(() => { if (grafanaSession) rotateSession(); }, 8 * 60000);

async function grafanaRequest(method, reqUrl, data = null, retryCount = 0) {
  const headers = await getGrafanaHeaders();
  const usedSession = grafanaSession;
  try {
    return await axios({ method, url: reqUrl, data, headers, timeout: 30000 });
  } catch (error) {
    if (error.response && error.response.status === 401 && retryCount < 2) {
      await refreshSession(usedSession);
      return grafanaRequest(method, reqUrl, data, retryCount + 1);
    }
    throw error;
  }
}

/* ================= BIGQUERY ================= */
async function getQueryResults(resultUrl, maxTries = 10) {
  for (let i = 0; i < maxTries; i++) {
    const res = await grafanaRequest("GET", resultUrl);
    if (res.data.jobComplete) return res.data;
    await new Promise(r => setTimeout(r, 2000));
  }
  throw new Error("BigQuery job timeout");
}

async function startQuery(query) {
  const response = await grafanaRequest("POST", QUERY_URL, query);
  const { jobId, location } = response.data.jobReference;
  return `${QUERY_URL}/${jobId}?location=${location}`;
}

async function readAllPages(resultUrl, maxTries, processor, maxPages) {
  let result = await getQueryResults(resultUrl, maxTries);
  let rows = processor(result);
  let pageToken = result.pageToken;
  let pages = 1;
  while (pageToken && pages < maxPages) {
    result = (await grafanaRequest("GET", `${resultUrl}&pageToken=${encodeURIComponent(pageToken)}`)).data;
    rows = rows.concat(processor(result));
    pageToken = result.pageToken;
    pages++;
  }
  return rows;
}

/* ================= SQL BUILDERS ================= */
function buildHourlyQuery(idMatch, dateStr) {
  return {
    query: `
      #standardSQL
      SELECT
        TIMESTAMP_TRUNC(event_timestamp, HOUR) AS timestamp,
        project_name, task_name, staff_id, template_name,
        SUM(CASE WHEN LOWER(TRIM(task_name)) = 'stitching' THEN number_of_probes ELSE count END) AS value
      FROM \`trax-retail.backoffice.tl_hourly_report\`
      WHERE ${buildDateRangeClause(dateStr)}
        AND task_name IS NOT NULL
        AND project_name IS NOT NULL
        AND ${idMatch}
      GROUP BY 1, 2, 3, 4, 5
      ORDER BY timestamp
    `,
    useLegacySql: false
  };
}

function buildQueryByProjectTask(project, task, dateStr) {
  return {
    query: `
      #standardSQL
      SELECT
        TIMESTAMP_TRUNC(event_timestamp, HOUR) AS timestamp,
        project_name, task_name, staff_id, template_name,
        SUM(count) AS value
      FROM \`trax-retail.backoffice.tl_hourly_report\`
      WHERE ${buildDateRangeClause(dateStr)}
        AND task_name IS NOT NULL
        AND project_name = '${sqlEscape(project)}'
        AND task_name = '${sqlEscape(task)}'
      GROUP BY 1, 2, 3, 4, 5
      ORDER BY timestamp
    `,
    useLegacySql: false
  };
}

function buildQueryOutflow(from, to) {
  let dateClause = `DATE(event_timestamp) = CURRENT_DATE()`;
  if (from && to) {
    dateClause = from === to
      ? `DATE(event_timestamp) = DATE('${from}')`
      : `DATE(event_timestamp) BETWEEN DATE('${from}') AND DATE('${to}')`;
  }
  return {
    query: `
      #standardSQL
      SELECT project_name, task_name, center, SUM(count) AS value
      FROM \`trax-retail.backoffice.560_project_outflow\`
      WHERE ${dateClause}
      GROUP BY 1, 2, 3
      ORDER BY value DESC
    `,
    useLegacySql: false
  };
}

function buildQueryCancellation(staffIds, dateStr) {
  if (!COLUMN_NAME_RE.test(CANCEL_STAFF_COLUMN) || !COLUMN_NAME_RE.test(CANCEL_DATE_COLUMN)) {
    throw new Error("Invalid CANCEL_STAFF_COLUMN / CANCEL_DATE_COLUMN");
  }
  const conditions = [];
  if (staffIds && staffIds.length) {
    const clauses = staffIds.map(id => buildIdMatchSql("`" + CANCEL_STAFF_COLUMN + "`", id));
    conditions.push(`(${clauses.join(" OR ")})`);
  }
  if (dateStr) conditions.push(`DATE(\`${CANCEL_DATE_COLUMN}\`) = DATE('${dateStr}')`);
  const where = conditions.length ? `WHERE ${conditions.join(" AND ")}` : "";
  return {
    query: `#standardSQL\nSELECT * FROM \`${CANCEL_TABLE}\` ${where} ORDER BY \`${CANCEL_DATE_COLUMN}\``,
    useLegacySql: false
  };
}

/* ================= PROCESS ROWS ================= */
const normKey = (s) => (s || "").toLowerCase().trim().replace(/\s+/g, " ");

const UF_PRIORITY_PROJECTS = new Set([
  "batru", "diageopl", "diageoes", "diageopebac", "diageoromania", "aneuae",
  "rjreynoldsus", "diageomx", "diageobenelux", "diageoga", "diageoza",
  "diageoug", "diageoca", "diageouk", "diageoit", "diageoco", "diageotz",
  "frucorau", "diageogr", "diageoin", "diageoie", "diageoar", "diageoke",
  "diageostr", "diageogtr"
].map(normKey));

const TEMPLATE_NAME_TASKS = new Set([
  "voting_engine", "offline_validation", "voting", "validation", "offline_voting"
]);

function processGenericResults(result) {
  if (!result.rows) return [];
  const fields = result.schema.fields.map(f => f.name);
  return result.rows.map(row => {
    const obj = {};
    row.f.forEach((cell, i) => { obj[fields[i]] = cell.v; });
    return obj;
  });
}

function processResults(result) {
  return processGenericResults(result)
    .filter(obj => {
      const staff = String(obj.staff_id || "").trim().toLowerCase();
      return staff !== "" && staff !== "auto_stitch";
    })
    .map(obj => {
      const row = {
        timestamp: obj.timestamp || "",
        project_name: obj.project_name || "",
        task_name: obj.task_name || "",
        staff_id: obj.staff_id || "",
        value: Number(obj.value || 0)
      };
      const project = normKey(obj.project_name);
      if ((TEMPLATE_NAME_TASKS.has(normKey(obj.task_name)) || project === "pges" ||
           UF_PRIORITY_PROJECTS.has(project)) && obj.template_name) {
        row.template_name = obj.template_name;
      }
      return row;
    });
}

function processOutflowResults(result) {
  return processGenericResults(result).map(o => ({
    project: o.project_name || "N/A",
    task: o.task_name || "N/A",
    center: o.center || "N/A",
    value: Number(o.value || 0)
  }));
}

/* ================= FIREBASE ================= */
async function saveToFirebase(firebasePath, payload) {
  await axios.put(`${FIREBASE_URL}${firebasePath}`, payload);
  console.log(`  🔥 Firebase updated at "${firebasePath}"`);
}

async function getFromFirebase(firebasePath) {
  try {
    return (await axios.get(`${FIREBASE_URL}${firebasePath}`)).data || null;
  } catch (err) {
    console.error(`  🔥 Firebase read error (${firebasePath}):`, err.message);
    return null;
  }
}

async function saveOutflowToFirebase(payload) {
  await axios.put(FIREBASE_OUTFLOW_URL, payload, { timeout: 30000 });
  console.log("  🔥 Outflow Firebase updated (project-gap.json)");
}

async function saveCancellationToFirebase(payload) {
  await axios.put(CANCELLATION_FIREBASE_URL, payload, { timeout: 60000 });
  console.log("  🔥 Cancellation Firebase updated (qat_cancelation_data.json)");
}

/* ================= DENOMINATORS ================= */
const TASK_EQUIV_GROUPS = {
  voting: ["voting", "offline_voting"],
  offline_voting: ["voting", "offline_voting"],
  validation: ["validation", "offline_validation"],
  offline_validation: ["validation", "offline_validation"]
};

const taskEquivalents = (task) => TASK_EQUIV_GROUPS[normKey(task)] || [normKey(task)];
const ufKey = (p, t, s) => `${normKey(p)}||${normKey(t)}||${normKey(s)}`;

const NON_TASK_HEADERS = new Set(["vlookup", "region"]);
const UF_COL_PROJECT = 26;
const UF_COL_TASK = 27;
const UF_COL_SUBTASK = 28;
const UF_COL_DENOMINATOR = 29;

const denominatorCache = { data: null, timestamp: null, cacheDuration: 5 * 60 * 1000 };
const emptyDenominators = () => ({ byProjectTask: {}, byGID: {}, rows: [], uf: {}, ufRowsByProject: {} });
const splitLine = (line) => line.split(",").map(c => c.trim().replace(/^"|"$/g, ""));

async function fetchSheetLines(sheetUrl) {
  const response = await axios.get(sheetUrl, { responseType: "text", timeout: 30000 });
  return response.data.split(/\r?\n/).filter(l => l.trim().length > 0);
}

async function fetchDenominatorSheet() {
  try {
    console.log("📊 Fetching project/task denominator matrix...");
    const lines = await fetchSheetLines(PROJECT_TASK_SHEET_URL());
    if (lines.length < 3) return emptyDenominators();

    const headerCells = splitLine(lines[1]);
    let mainTableEnd = headerCells.length;
    for (let c = 1; c < headerCells.length; c++) {
      const h = normKey(headerCells[c]);
      if (!h || NON_TASK_HEADERS.has(h)) { mainTableEnd = c; break; }
    }
    const taskNames = headerCells.slice(1, mainTableEnd).map(h => normKey(h));
    const map = emptyDenominators();

    for (let i = 2; i < lines.length; i++) {
      const cells = splitLine(lines[i]);
      const project = normKey(cells[0] || "");
      if (project) {
        for (let j = 1; j <= taskNames.length; j++) {
          const task = taskNames[j - 1];
          if (!task) continue;
          const raw = (cells[j] || "").trim();
          if (!raw || raw === "-") continue;
          const denominator = parseFloat(raw);
          if (isNaN(denominator)) continue;
          map.byProjectTask[`${project}||${task}`] = denominator;
          map.rows.push({ project, task, denominator });
        }
      }

      const ufProject = (cells[UF_COL_PROJECT] || "").trim();
      const ufTask = (cells[UF_COL_TASK] || "").trim();
      const ufSubtask = (cells[UF_COL_SUBTASK] || "").trim();
      const ufRaw = (cells[UF_COL_DENOMINATOR] || "").trim();
      if (ufProject && ufTask && ufSubtask && ufRaw && ufRaw !== "-") {
        const denominator = parseFloat(ufRaw);
        if (!isNaN(denominator)) {
          const p = normKey(ufProject);
          map.uf[ufKey(ufProject, ufTask, ufSubtask)] = denominator;
          if (!map.ufRowsByProject[p]) map.ufRowsByProject[p] = [];
          map.ufRowsByProject[p].push({ task: normKey(ufTask), subtask: normKey(ufSubtask), denominator });
        }
      }
    }

    console.log(`✅ Loaded ${Object.keys(map.byProjectTask).length} project/task denominators, ${Object.keys(map.uf).length} UF denominator rows`);
    return map;
  } catch (err) {
    console.error("❌ Failed to fetch denominator sheet:", err.message);
    return emptyDenominators();
  }
}

async function getDenominatorData(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && denominatorCache.data && denominatorCache.timestamp &&
      now - denominatorCache.timestamp < denominatorCache.cacheDuration) {
    return denominatorCache.data;
  }
  denominatorCache.data = await fetchDenominatorSheet();
  denominatorCache.timestamp = now;
  return denominatorCache.data;
}

const TASK_FALLBACK_035 = new Set([
  "offline_posm", "posm_masking", "posm_voting", "stitching", "stitching_edit",
  "scene_recognition", "scene_recognition_edit", "validation_warm_up"
]);

const TASK_FALLBACK_1 = new Set([
  "category_expert", "voting_engine", "masking", "masking_engine",
  "masking_menu_items", "masking_price_labels", "offline_pricing",
  "pricing_voting", "special_masking", "validation", "validation_edit",
  "offline_validation", "voting", "offline_voting"
]);

function taskFallback(task) {
  if (TASK_FALLBACK_035.has(task)) return 0.35;
  if (TASK_FALLBACK_1.has(task)) return 1;
  return 0;
}

function findUFDenominator(project, task, byProject) {
  const rows = byProject[normKey(project)];
  if (!rows || !rows.length) return undefined;
  const t = normKey(task);
  const equiv = new Set(taskEquivalents(task));
  let exactMenu, exactAny, equivMenu, equivAny;
  for (const r of rows) {
    if (r.task === t) {
      if (r.subtask === "menu") exactMenu = r.denominator;
      else if (exactAny === undefined) exactAny = r.denominator;
    } else if (equiv.has(r.task)) {
      if (r.subtask === "menu") equivMenu = r.denominator;
      else if (equivAny === undefined) equivAny = r.denominator;
    }
  }
  return [exactMenu, exactAny, equivMenu, equivAny].find(v => v !== undefined);
}

function findUFDenominatorBySubtask(project, task, subtask, byProject) {
  const rows = byProject[normKey(project)];
  if (!rows || !rows.length) return undefined;
  const t = normKey(task);
  const s = normKey(subtask);
  const equivSet = new Set(taskEquivalents(task));
  let exact, equiv;
  for (const r of rows) {
    if (r.subtask !== s) continue;
    if (r.task === t) exact = r.denominator;
    else if (equivSet.has(r.task) && equiv === undefined) equiv = r.denominator;
  }
  return exact !== undefined ? exact : equiv;
}

function findUFDenominatorByTaskAsSubtask(project, task, byProject) {
  const rows = byProject[normKey(project)];
  if (!rows || !rows.length) return undefined;
  const t = normKey(task);
  const equivSet = new Set(taskEquivalents(task));
  let exact, equiv;
  for (const r of rows) {
    if (r.subtask === t) exact = r.denominator;
    else if (equivSet.has(r.subtask) && equiv === undefined) equiv = r.denominator;
  }
  return exact !== undefined ? exact : equiv;
}

function lookupDenominator(project, task, data, templateName) {
  const p = normKey(project);
  const t = normKey(task);
  const byProject = data.ufRowsByProject || {};

  if (p === "pges") {
    const subtask = normKey(templateName).includes("display") ? "Repair Only" : "Repair & Attribute";
    const value = findUFDenominatorBySubtask(p, t, subtask, byProject);
    if (value !== undefined) return value;
  } else if (UF_PRIORITY_PROJECTS.has(p)) {
    const name = normKey(templateName);
    let uiSubtask = null;
    if (name.includes("menu")) uiSubtask = "Menu";
    else if (name.includes("posm")) uiSubtask = "offline_posm";

    const first = uiSubtask
      ? findUFDenominatorBySubtask(p, t, uiSubtask, byProject)
      : findUFDenominatorByTaskAsSubtask(p, t, byProject);
    if (first !== undefined) return first;

    const value = findUFDenominator(p, t, byProject);
    if (value !== undefined) return value;
  }

  const exact = data.byProjectTask[`${p}||${t}`];
  return exact !== undefined ? exact : taskFallback(t);
}

async function enrichWithDenominator(rows) {
  const data = await getDenominatorData();
  return rows.map(row => {
    const denominator = lookupDenominator(row.project_name, row.task_name, data, row.template_name);
    return { ...row, denominator, wd: row.value * denominator, count: row.value };
  });
}

/* ================= STAFF ROSTER ================= */
function parseCsvRows(csv) {
  const rows = [];
  const text = String(csv || "").replace(/^\uFEFF/, "");
  let row = [];
  let cell = "";
  let inQuotes = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (inQuotes) {
      if (ch === '"') {
        if (text[i + 1] === '"') { cell += '"'; i++; } else inQuotes = false;
      } else cell += ch;
    } else if (ch === '"') {
      inQuotes = true;
    } else if (ch === ",") {
      row.push(cell.trim()); cell = "";
    } else if (ch === "\n" || ch === "\r") {
      if (ch === "\r" && text[i + 1] === "\n") i++;
      row.push(cell.trim()); cell = "";
      if (row.some(c => c !== "")) rows.push(row);
      row = [];
    } else cell += ch;
  }
  row.push(cell.trim());
  if (row.some(c => c !== "")) rows.push(row);
  return rows;
}

const idKeyOf = (s) => String(s ?? "").replace(/[\u200B-\u200D\uFEFF]/g, "").trim().toUpperCase();
const lowerTrim = (s) => String(s ?? "").toLowerCase().trim();

function parseRosterCsv(csv) {
  const lines = parseCsvRows(csv);
  if (lines.length < 2) return [];
  const headers = lines[0].map(h => h.toLowerCase().trim());
  const idIdx = headers.findIndex(h =>
    h === "qat id" || h === "gid" || h.includes("qat id") || (h.includes("staff") && h.includes("id")));
  const nameIdx = headers.findIndex(h => h === "name");
  let shiftIdx = headers.findIndex(h => h === "shift sup");
  if (shiftIdx === -1) shiftIdx = headers.findIndex(h => h.includes("shift sup"));
  const tlIdx = headers.findIndex(h => h === "teamlead" || h === "team lead" || h === "team_lead" || h === "tl");
  if (idIdx < 0) return [];

  const entries = [];
  const seen = new Set();
  for (let i = 1; i < lines.length; i++) {
    const cells = lines[i];
    const id = String(cells[idIdx] ?? "").replace(/[\u200B-\u200D\uFEFF]/g, "").trim();
    if (!id) continue;
    const key = idKeyOf(id);
    if (seen.has(key)) continue;
    seen.add(key);
    entries.push({
      id,
      key,
      name: nameIdx >= 0 ? (cells[nameIdx] || "").trim() : "",
      shiftSup: shiftIdx >= 0 ? (cells[shiftIdx] || "").trim() : "",
      tl: tlIdx >= 0 ? (cells[tlIdx] || "").trim() : ""
    });
  }
  return entries;
}

let rosterCache = { data: null, ts: 0 };

async function getStaffRoster(force = false) {
  const now = Date.now();
  if (!force && rosterCache.data && now - rosterCache.ts < ROSTER_CACHE_MS) return rosterCache.data;
  const data = parseRosterCsv(await fetchStaffLookup());
  rosterCache = { data, ts: now };
  console.log(`  📋 Roster loaded: ${data.length} staff`);
  return data;
}

function buildScopeFromRoster(roster, { shiftSup, teamLeader }) {
  const ss = lowerTrim(shiftSup);
  const wanted = lowerTrim(teamLeader);
  const useShift = ss && ss !== "all";
  const scope = new Map();
  for (const e of roster) {
    if (useShift && lowerTrim(e.shiftSup) !== ss) continue;
    if (wanted && lowerTrim(e.tl) !== wanted) continue;
    const tl = e.tl || "UNASSIGNED";
    if (!scope.has(tl)) scope.set(tl, []);
    scope.get(tl).push(e.id);
  }
  return scope;
}

function buildScopeForTLs(roster, tlList) {
  const wanted = new Map(tlList.map(t => [lowerTrim(t), t]));
  const scope = new Map();
  for (const e of roster) {
    const hit = wanted.get(lowerTrim(e.tl));
    if (!hit) continue;
    if (!scope.has(hit)) scope.set(hit, []);
    scope.get(hit).push(e.id);
  }
  return scope;
}

/* ================= MODE 1: TL HOURLY ================= */
async function runStaffListQuery(staffIds, dateStr) {
  const resultUrl = await startQuery(buildHourlyQuery(buildIdListMatchSql("staff_id", staffIds), dateStr));
  return readAllPages(resultUrl, 30, processResults, 100);
}

async function fetchByScopeMap(scopeMap, dateStr) {
  const staffToTL = new Map();
  const allIds = [];
  for (const [tl, ids] of scopeMap) {
    for (const id of ids) {
      const k = idKeyOf(id);
      if (staffToTL.has(k)) continue;
      staffToTL.set(k, tl);
      allIds.push(id);
    }
  }

  const rowsByTL = new Map(Array.from(scopeMap.keys()).map(tl => [tl, []]));

  if (allIds.length > 0) {
    const chunks = [];
    for (let i = 0; i < allIds.length; i += STAFF_QUERY_CHUNK) chunks.push(allIds.slice(i, i + STAFF_QUERY_CHUNK));
    console.log(`  [TL] Querying ${allIds.length} staff ID(s) in ${chunks.length} chunk(s)`);
    const chunkRows = await Promise.all(chunks.map(c => runStaffListQuery(c, dateStr)));
    const rows = await enrichWithDenominator([].concat(...chunkRows));
    for (const r of rows) {
      const tl = staffToTL.get(idKeyOf(r.staff_id));
      if (tl) rowsByTL.get(tl).push(r);
    }
  }

  const now = new Date().toISOString();
  return Array.from(scopeMap.entries()).map(([tl, ids]) => {
    const rows = rowsByTL.get(tl) || [];
    return { tl_name: tl, staff_ids: ids, rows, total_rows: rows.length, fetched_at: now };
  });
}

async function fetchSingleTLLegacy(tlName, dateStr) {
  console.log(`  [TL-legacy] Fetching: tl_name="${tlName}" date="${dateStr || "today"}"`);
  const resultUrl = await startQuery(
    buildHourlyQuery(buildIdMatchSql("team_leader_staff_id", tlName), dateStr));
  const rows = await enrichWithDenominator(processResults(await getQueryResults(resultUrl)));
  console.log(`    Rows found: ${rows.length}`);
  return { tl_name: tlName, rows, total_rows: rows.length, fetched_at: new Date().toISOString() };
}

async function safeRoster() {
  try {
    return await getStaffRoster();
  } catch (err) {
    console.error("  ⚠️ Roster load failed:", err.message);
    return null;
  }
}

async function fetchSingleTL(tlName, dateStr) {
  console.log(`  [TL] Fetching: tl_name="${tlName}" date="${dateStr || "today"}"`);
  const roster = await safeRoster();
  if (roster) {
    const scope = buildScopeForTLs(roster, [tlName]);
    if (scope.size > 0) {
      const [entry] = await fetchByScopeMap(scope, dateStr);
      return { ...entry, tl_name: tlName };
    }
  }
  return fetchSingleTLLegacy(tlName, dateStr);
}

const tlError = (tl, err) =>
  ({ tl_name: tl, error: err.message, rows: [], total_rows: 0, fetched_at: new Date().toISOString() });

async function fetchAllTeamLeaders(list, dateStr) {
  const tlList = list && list.length ? list : TEAM_LEADERS;
  console.log(`\n>>> [TL] Fetching ${tlList.length} Team Leader(s) via roster... date="${dateStr || "today"}"`);
  const roster = await safeRoster();
  const resolved = roster ? buildScopeForTLs(roster, tlList) : new Map();
  const resolvedKeys = new Set(Array.from(resolved.keys()).map(lowerTrim));
  const missing = tlList.filter(t => !resolvedKeys.has(lowerTrim(t)));
  const results = [];

  if (resolved.size > 0) {
    try {
      results.push(...await fetchByScopeMap(resolved, dateStr));
    } catch (err) {
      console.error("  Error fetching roster-based TL data:", err.message);
      for (const tl of resolved.keys()) results.push(tlError(tl, err));
    }
  }

  if (missing.length > 0) {
    console.log(`  [TL] ${missing.length} TL(s) not in roster -> legacy team_leader_staff_id query`);
    results.push(...await Promise.all(missing.map(async (tl) => {
      try {
        return await fetchSingleTLLegacy(tl, dateStr);
      } catch (err) {
        console.error(`  Error fetching ${tl}:`, err.message);
        return tlError(tl, err);
      }
    })));
  }
  return results;
}

async function fetchTeamLeadersByScope({ shiftSup, teamLeader }, dateStr) {
  console.log(`\n>>> [TL] Scope fetch: shift_sup="${shiftSup || "-"}" team_leader="${teamLeader || "-"}" date="${dateStr || "today"}"`);
  const scope = buildScopeFromRoster(await getStaffRoster(), { shiftSup, teamLeader });
  const staffCount = Array.from(scope.values()).reduce((n, a) => n + a.length, 0);
  console.log(`  Scope resolved: ${scope.size} team leader(s), ${staffCount} staff`);
  return scope.size === 0 ? [] : fetchByScopeMap(scope, dateStr);
}

const fbKey = (s) => String(s || "UNASSIGNED").trim().replace(/[.$#\[\]\/]/g, "_") || "UNASSIGNED";

async function saveTLHourly(allData, meta) {
  const team_leaders = {};
  for (const d of allData) {
    team_leaders[fbKey(d.tl_name)] = {
      tl_name: d.tl_name,
      staff_ids: d.staff_ids || [],
      total_rows: d.total_rows || 0,
      fetched_at: d.fetched_at,
      ...(d.error ? { error: d.error } : {}),
      rows: d.rows || []
    };
  }
  await saveToFirebase(FIREBASE_PATH_TL, {
    updated_at: new Date().toISOString(),
    date: meta.date || "today",
    filter_config: meta.filter_config || {},
    total_leaders: allData.length,
    team_leaders,
    data: allData.map(d => ({
      tl_name: d.tl_name,
      rows: d.rows || [],
      total_rows: d.total_rows || 0,
      fetched_at: d.fetched_at,
      ...(d.error ? { error: d.error } : {})
    }))
  });
}

/* ================= MODE 2: STAFF ================= */
async function fetchSingleStaff(staffId, dateStr) {
  console.log(`  [STAFF] Fetching: staff_id="${staffId}" date="${dateStr || "today"}"`);
  const resultUrl = await startQuery(buildHourlyQuery(buildIdMatchSql("staff_id", staffId), dateStr));
  const rows = await enrichWithDenominator(processResults(await getQueryResults(resultUrl)));
  console.log(`    Rows found: ${rows.length}`);
  return { staff_id: staffId, rows, total_rows: rows.length, fetched_at: new Date().toISOString() };
}

async function fetchAllStaff(staffIds, dateStr) {
  const list = staffIds && staffIds.length ? staffIds : TEAM_LEADERS;
  console.log(`\n>>> [STAFF] Fetching data for ${list.length} staff member(s)... date="${dateStr || "today"}"`);
  return Promise.all(list.map(async (id) => {
    try {
      return await fetchSingleStaff(id, dateStr);
    } catch (err) {
      console.error(`  Error fetching ${id}:`, err.message);
      return { staff_id: id, error: err.message, rows: [], total_rows: 0, fetched_at: new Date().toISOString() };
    }
  }));
}

/* ================= MODE 3 / 4 ================= */
async function fetchFilteredByProjectTask(project, task, dateStr) {
  console.log(`\n>>> [FILTERED] Fetching: project="${project}" task="${task}" date="${dateStr || "today"}"`);
  const resultUrl = await startQuery(buildQueryByProjectTask(project, task, dateStr));
  const rows = processResults(await getQueryResults(resultUrl));
  console.log(`  Rows found: ${rows.length}`);
  return rows;
}

async function fetchPlanningActual(entry, dateStr) {
  const rows = await fetchFilteredByProjectTask(entry.project_name, entry.task_name, dateStr);
  const actual = rows.reduce((sum, r) => sum + (Number(r.value) || 0), 0);
  const target = Number(entry.target) || 0;
  const percentage = target > 0 ? Math.round((actual / target) * 1000) / 10 : 0;
  const staffMap = {};
  rows.forEach(r => {
    const sid = r.staff_id || "unknown";
    staffMap[sid] = (staffMap[sid] || 0) + (Number(r.value) || 0);
  });
  const staff_breakdown = Object.entries(staffMap)
    .map(([staff_id, value]) => ({ staff_id, value }))
    .sort((a, b) => b.value - a.value);
  return { actual, percentage, staff_breakdown };
}

async function refreshAllPlanning(dateStr) {
  const planningMap = (await getFromFirebase(FIREBASE_PATH_PLANNING)) || {};
  const ids = Object.keys(planningMap);
  console.log(`\n>>> [PLANNING] Refreshing ${ids.length} planning item(s)... date="${dateStr || "today"}"`);
  const updated = {};
  await Promise.all(ids.map(async (id) => {
    const entry = planningMap[id] || {};
    try {
      updated[id] = {
        ...entry,
        ...(await fetchPlanningActual(entry, dateStr)),
        date: dateStr || "today",
        last_fetched_at: new Date().toISOString()
      };
    } catch (err) {
      console.error(`  Error refreshing planning id=${id}:`, err.message);
      updated[id] = { ...entry, error: err.message, last_fetched_at: new Date().toISOString() };
    }
  }));
  await saveToFirebase(FIREBASE_PATH_PLANNING, updated);
  return updated;
}

/* ================= MODE 5: OUTFLOW ================= */
async function fetchOutflow(from, to) {
  const label = from && to ? (from === to ? from : `${from}..${to}`) : "today";
  console.log(`\n>>> [OUTFLOW] Fetching project outflow... date="${label}"`);
  const resultUrl = await startQuery(buildQueryOutflow(from, to));
  const multiDay = !!(from && to && from !== to);
  const rows = await readAllPages(resultUrl, multiDay ? 30 : 10, processOutflowResults, 50);
  console.log(`  Rows found: ${rows.length}`);
  return rows;
}

let outflowRunning = false;

async function refreshOutflow() {
  const rows = await fetchOutflow(null, null);
  const payload = { lastUpdated: new Date().toISOString(), date: "today", total_rows: rows.length, data: rows };
  await saveOutflowToFirebase(payload);
  return payload;
}

async function autoRefreshOutflowOnce() {
  if (outflowRunning) {
    console.log("  ⏭️ [OUTFLOW] Previous refresh still running, skipping this tick");
    return;
  }
  outflowRunning = true;
  try {
    await refreshOutflow();
    console.log("✅ [OUTFLOW] Updated:", new Date().toLocaleTimeString());
  } catch (err) {
    console.error("❌ [OUTFLOW] Auto refresh error:", err.message);
  } finally {
    outflowRunning = false;
  }
}

function startOutflowAutoLoop() {
  if (!OUTFLOW_AUTO_INTERVAL_SEC || OUTFLOW_AUTO_INTERVAL_SEC <= 0) {
    console.log("  ⏸️ [OUTFLOW] Auto refresh disabled (OUTFLOW_INTERVAL_SEC=0)");
    return;
  }
  const loop = async () => {
    await autoRefreshOutflowOnce();
    setTimeout(loop, OUTFLOW_AUTO_INTERVAL_SEC * 1000);
  };
  loop();
}

/* ================= MODE 7: CANCELLATION ================= */
async function runBigQuery(query, maxTries = 30) {
  let resultUrl;
  try {
    resultUrl = await startQuery(query);
  } catch (err) {
    const bq = err.response && err.response.data && err.response.data.error;
    throw new Error(bq && bq.message ? `BigQuery: ${bq.message}` : err.message);
  }
  return readAllPages(resultUrl, maxTries, processGenericResults, 100);
}

async function fetchCancellation(staffIds, dateStr) {
  console.log(`\n>>> [CANCEL] staff_ids=${staffIds && staffIds.length ? staffIds.join(",") : "ALL"} date="${dateStr || "all"}"`);
  const rows = await runBigQuery(buildQueryCancellation(staffIds, dateStr));
  console.log(`  Rows found: ${rows.length}`);
  return rows;
}

/* ================= MODE 6: QUEUE MONITOR ================= */
const QUEUE_METRICS = [
  { path: "validation", name: "validation" },
  { path: "offline_posm", name: "offline posm" },
  { path: "voting", name: "voting" },
  { path: "stitching", name: "stitching" },
  { path: "Pricing_voting", name: "Pricing voting" },
  { path: "offline_pricing", name: "offline pricing" },
  { path: "Offline_Pricing_Voting", name: "Pricing voting" },
  { path: "scene_recognition", name: "scene recognition" },
  { path: "category_expert", name: "category expert" },
  { path: "offline_validation", name: "offline validation" },
  { path: "pricing_voting", name: "Pricing voting" },
  { path: "voting_engine", name: "Engine Voting" },
  { path: "offline_voting", name: "offline voting" }
];

const QUEUE_PROJECT_NAME_RE = /^[a-z0-9_-]+$/;

function formatDuration(seconds) {
  seconds = Math.floor(Number(seconds));
  if (isNaN(seconds)) return null;
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ${seconds % 60}s`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  const days = Math.floor(hours / 24);
  if (days < 7) return `${days}d ${hours % 24}h`;
  return `${Math.floor(days / 7)}w ${days % 7}d`;
}

async function grafanaRender(body, retryCount = 0) {
  let usedSession = null;
  try {
    const headers = await getGrafanaHeaders();
    usedSession = grafanaSession;
    const res = await axios.post(QUEUE_GRAFANA_URL, body, {
      headers: { ...headers, "Content-Type": "application/x-www-form-urlencoded" },
      timeout: 30000
    });
    if (!Array.isArray(res.data)) {
      const e = new Error("Unexpected Grafana render response (session expired?)");
      e.badSession = true;
      throw e;
    }
    return res.data;
  } catch (error) {
    const status = error.response && error.response.status;
    if ((status === 401 || error.badSession) && retryCount < 2) {
      await refreshSession(usedSession);
      return grafanaRender(body, retryCount + 1);
    }
    throw error;
  }
}

let queueProjectsCache = { list: [], ts: 0 };
const queueWarnedNames = new Set();

async function getQueueProjects(force = false) {
  const now = Date.now();
  if (!force && queueProjectsCache.ts && now - queueProjectsCache.ts < QUEUE_PROJECTS_CACHE_SEC * 1000) {
    return queueProjectsCache.list;
  }
  const data = (await axios.get(SERVER_PROJECTS_URL, { timeout: 30000 })).data;
  const names = new Set();
  if (data && typeof data === "object") {
    for (const [key, val] of Object.entries(data)) {
      if (val === null || val === undefined) continue;
      let raw;
      if (typeof val === "string") raw = val;
      else if (typeof val === "object" && val.name) raw = String(val.name);
      else raw = key;
      const name = raw.trim().toLowerCase();
      if (!name) continue;
      if (!QUEUE_PROJECT_NAME_RE.test(name)) {
        if (!queueWarnedNames.has(name)) {
          queueWarnedNames.add(name);
          console.warn(`  ⚠️ [QUEUE] Skipping invalid project name in Server Projects: "${raw}"`);
        }
        continue;
      }
      names.add(name);
    }
  }
  const list = Array.from(names).sort();
  queueProjectsCache = { list, ts: now };
  return list;
}

let queueMirror = null;
const queueLastPush = {};

async function loadQueueMirror() {
  const res = await axios.get(QUEUE_FIREBASE_URL, { timeout: 30000 });
  queueMirror = res.data && typeof res.data === "object" ? res.data : {};
  console.log(`  📥 [QUEUE] Loaded ${Object.keys(queueMirror).length} existing project(s) from Firebase`);
}

async function fetchQueueProject(project) {
  const params = new URLSearchParams();
  for (const m of QUEUE_METRICS) {
    params.append("target", `alias(prod.gauges.selector.queue.${m.path}.${project}.total,'${m.name} - Total')`);
    params.append("target", `alias(aliasByNode(prod.gauges.selector.queue.${m.path}.${project}.oldestTask,4),'${m.name} - Oldest Task')`);
  }
  params.append("from", "-1h");
  params.append("until", "now");
  params.append("format", "json");

  const json = await grafanaRender(params.toString());
  const projectData = {};
  for (const series of json) {
    if (!series || !Array.isArray(series.datapoints)) continue;
    const last = series.datapoints.filter(dp => dp[0] !== null).pop();
    if (!last) continue;
    const value = String(last[0]);
    const timestamp = new Date(last[1] * 1000).toISOString();
    const isOldest = series.target.includes("Oldest Task");
    const metric = series.target.replace(" - Total", "").replace(" - Oldest Task", "");
    if (!projectData[metric]) {
      projectData[metric] = { current: null, duration: null, durationRaw: null, lastUpdated: timestamp };
    }
    if (isOldest) {
      projectData[metric].duration = formatDuration(value);
      projectData[metric].durationRaw = value;
    } else {
      projectData[metric].current = value;
    }
  }
  return projectData;
}

function mergeQueueProject(oldProject, newData) {
  const old = oldProject || {};
  const merged = {};
  let changed = false;
  for (const [metric, nm] of Object.entries(newData)) {
    const om = old[metric];
    let previous = om ? (om.previous ?? null) : null;
    const oldCur = om ? (om.current ?? null) : null;
    const newCur = nm.current ?? null;
    if (!om) {
      changed = true;
    } else if (oldCur !== newCur) {
      if (oldCur !== null) previous = oldCur;
      changed = true;
    }
    merged[metric] = {
      current: newCur,
      duration: nm.duration,
      durationRaw: nm.durationRaw,
      previous,
      lastUpdated: nm.lastUpdated
    };
  }
  if (Object.keys(old).some(k => !(k in newData))) changed = true;
  return { merged, changed };
}

async function runPool(items, limit, worker) {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) {
      await worker(items[next++]);
    }
  }));
}

const queueState = {
  running: false, lastRunAt: null, lastDurationMs: null, lastProjectCount: 0,
  lastPushedCount: 0, lastErrorCount: 0, lastError: null
};

async function runQueueCycle() {
  if (queueState.running) return { skipped: true, reason: "previous cycle still running" };
  queueState.running = true;
  const started = Date.now();
  const finish = (projects, pushed, errors, lastError) => {
    Object.assign(queueState, {
      lastProjectCount: projects, lastPushedCount: pushed, lastErrorCount: errors, lastError,
      lastRunAt: new Date().toISOString(), lastDurationMs: Date.now() - started
    });
    return { projects, pushed, errors };
  };

  try {
    const projects = await getQueueProjects();
    if (!projects.length) {
      console.log("  ⚠️ [QUEUE] No projects found in Server Projects - nothing to monitor");
      return finish(0, 0, 0, null);
    }

    await getGrafanaHeaders(); // login fail nam mehidi eka error ekak pamanai
    if (queueMirror === null) await loadQueueMirror();

    const updates = {};
    let errors = 0;
    let lastErr = null;

    await runPool(projects, QUEUE_CONCURRENCY, async (project) => {
      try {
        const newData = await fetchQueueProject(project);
        const oldProject = queueMirror[project];
        if (Object.keys(newData).length === 0) {
          if (oldProject) updates[project] = null;
          return;
        }
        const { merged, changed } = mergeQueueProject(oldProject, newData);
        const heartbeatDue = QUEUE_HEARTBEAT_SEC > 0 &&
          Date.now() - (queueLastPush[project] || 0) >= QUEUE_HEARTBEAT_SEC * 1000;
        if (changed || !oldProject || heartbeatDue) updates[project] = merged;
      } catch (err) {
        errors++;
        lastErr = err.message;
        console.error(`  ❌ [QUEUE] Error in ${project}:`, err.message);
      }
    });

    const projectSet = new Set(projects);
    for (const key of Object.keys(queueMirror)) {
      if (!projectSet.has(key)) updates[key] = null;
    }

    const keys = Object.keys(updates);
    if (keys.length > 0) {
      await axios.patch(QUEUE_FIREBASE_URL, updates, { timeout: 30000 });
      const now = Date.now();
      let removed = 0;
      for (const key of keys) {
        if (updates[key] === null) {
          delete queueMirror[key];
          delete queueLastPush[key];
          removed++;
        } else {
          queueMirror[key] = updates[key];
          queueLastPush[key] = now;
        }
      }
      console.log(`🚀 [QUEUE] Firebase updated: ${keys.length - removed} project(s) pushed` +
        (removed ? `, ${removed} removed` : "") + (errors ? `, ${errors} error(s)` : ""));
    }

    return finish(projects.length, keys.length, errors, lastErr);
  } catch (err) {
    queueState.lastError = err.message;
    queueState.lastRunAt = new Date().toISOString();
    queueState.lastDurationMs = Date.now() - started;
    throw err;
  } finally {
    queueState.running = false;
  }
}

function startQueueAutoLoop() {
  if (!QUEUE_INTERVAL_SEC || QUEUE_INTERVAL_SEC <= 0) {
    console.log("  ⏸️ [QUEUE] Auto refresh disabled (QUEUE_INTERVAL_SEC=0)");
    return;
  }
  const loop = async () => {
    try {
      await runQueueCycle();
    } catch (err) {
      console.error("❌ [QUEUE] Cycle error:", err.message);
    }
    setTimeout(loop, QUEUE_INTERVAL_SEC * 1000);
  };
  loop();
}

/* ================= LOOKUPS ================= */
async function fetchStaffLookup() {
  try {
    return (await axios.get(STAFF_SHEET_URL, { responseType: "text", timeout: 30000 })).data;
  } catch (err) {
    console.error("Staff lookup error:", err.message);
    throw new Error("Failed to fetch staff sheet: " + err.message);
  }
}

async function fetchProjectTaskLookup() {
  try {
    console.log("📊 Fetching project/task lookup data...");
    const lines = await fetchSheetLines(PROJECT_TASK_SHEET_URL());
    if (lines.length < 2) return [];
    const headers = splitLine(lines[0]).map(h => h.toLowerCase());
    const records = lines.slice(1).map(line => {
      const cells = splitLine(line);
      const record = {};
      headers.forEach((h, i) => { record[h] = cells[i] || ""; });
      return record;
    });
    console.log(`✅ Loaded ${records.length} project/task lookup records`);
    return records;
  } catch (err) {
    console.error("❌ Failed to fetch project/task lookup:", err.message);
    throw new Error("Failed to fetch project/task sheet: " + err.message);
  }
}

/* ================= HTTP HELPERS ================= */
function parseIdsParam(query) {
  const raw = query.staff_ids || query.staff_id || query.tl_names || query.tl_name;
  if (!raw) return [];
  const list = Array.isArray(raw) ? raw : String(raw).split(",");
  return list.map(s => String(s).trim()).filter(Boolean);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";
    req.on("data", chunk => {
      body += chunk;
      if (body.length > 1e6) {
        req.destroy();
        reject(new Error("Payload too large"));
      }
    });
    req.on("end", () => {
      if (!body) return resolve({});
      try { resolve(JSON.parse(body)); } catch { reject(new Error("Invalid JSON body")); }
    });
    req.on("error", reject);
  });
}

function sendJson(res, status, obj) {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(obj));
}

/* ================= HTTP SERVER ================= */
const server = http.createServer(async (req, res) => {
  console.log(`${req.method} ${req.url}`);
  setCorsHeaders(res);

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  const { pathname, query } = url.parse(req.url, true);
  const is = (p, method = "GET") => pathname === p && req.method === method;
  const now = () => new Date().toISOString();

  if (!["/fetch-filtered", "/planning-ui"].includes(pathname) && !authenticate(req)) {
    console.log(`  ❌ Unauthorized: ${req.url}`);
    res.writeHead(401, { "WWW-Authenticate": 'Basic realm="QAT Server"', "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: "Unauthorized" }));
    return;
  }

  try {
    if (is("/")) {
      return sendJson(res, 200, {
        status: "ok",
        service: "QAT Server - Unified (TL / Staff ID / Project-Task / Planning / Outflow / Queue Monitor / Cancellation)",
        time: now(),
        cors: "enabled",
        outflow_auto_interval_sec: OUTFLOW_AUTO_INTERVAL_SEC,
        queue_auto_interval_sec: QUEUE_INTERVAL_SEC
      });
    }

    // MODE 1: TL HOURLY
    if (is("/fetch-all") && (!query.mode || query.mode === "tl")) {
      const dateStr = parseDateParam(query);
      const date = dateStr || "today";
      const shiftSup = query.shift_sup ? String(query.shift_sup).trim() : "";
      const teamLeader = query.team_leader ? String(query.team_leader).trim() : "";
      const ids = parseIdsParam(query);
      let data, filterConfig;
      if (shiftSup || teamLeader) {
        data = await fetchTeamLeadersByScope({ shiftSup, teamLeader }, dateStr);
        filterConfig = { shift_sup: shiftSup || "All", team_leader: teamLeader || "All", date };
      } else {
        data = await fetchAllTeamLeaders(ids, dateStr);
        filterConfig = { tl_names: ids.length ? ids : TEAM_LEADERS, date };
      }
      await saveTLHourly(data, { date, filter_config: filterConfig });
      return sendJson(res, 200, {
        success: true, mode: "tl", date, filter_config: filterConfig,
        data, total_leaders: data.length, updated_at: now()
      });
    }

    // MODE 2: STAFF
    if (is("/fetch-all") && query.mode === "staff") {
      const ids = parseIdsParam(query);
      const dateStr = parseDateParam(query);
      const date = dateStr || "today";
      const data = await fetchAllStaff(ids, dateStr);
      await saveToFirebase(FIREBASE_PATH_STAFF, { updated_at: now(), date, total_leaders: data.length, data });
      return sendJson(res, 200, {
        success: true, mode: "staff", date, data, total_leaders: data.length,
        staff_ids: ids.length ? ids : TEAM_LEADERS, updated_at: now()
      });
    }

    // Single fetch
    if (is("/fetch")) {
      const dateStr = parseDateParam(query);
      const date = dateStr || "today";
      if (query.staff_id) {
        const staffId = String(query.staff_id).trim();
        const data = await fetchSingleStaff(staffId, dateStr);
        await saveToFirebase(FIREBASE_PATH_STAFF, {
          updated_at: now(), date, total_rows: data.total_rows,
          filter_config: { staff_id: staffId, date }, data: data.rows
        });
        return sendJson(res, 200, {
          success: true, mode: "staff", date, rows: data.rows, total: data.total_rows,
          staff_id: staffId, updated_at: now()
        });
      }
      const tlName = String(query.tl_name || TEAM_LEADERS[0]).trim();
      const data = await fetchSingleTL(tlName, dateStr);
      await saveTLHourly([data], { date, filter_config: { tl_name: tlName, date } });
      return sendJson(res, 200, {
        success: true, mode: "tl", date, rows: data.rows, total: data.total_rows,
        tl_name: tlName, updated_at: now()
      });
    }

    // MODE 3: PROJECT + TASK
    if (is("/fetch-filtered")) {
      const project = (query.project || "").trim();
      const task = (query.task || "").trim();
      const dateStr = parseDateParam(query);
      const date = dateStr || "today";
      if (!project || !task) return sendJson(res, 400, { error: "project සහ task දෙකම required" });
      const rows = await fetchFilteredByProjectTask(project, task, dateStr);
      await saveToFirebase(FIREBASE_PATH_FILTERED, {
        updated_at: now(), date, total_rows: rows.length,
        filter_config: { project, task, date }, data: rows
      });
      return sendJson(res, 200, {
        success: true, mode: "filtered", date, rows, total: rows.length, project, task, updated_at: now()
      });
    }

    // MODE 5: OUTFLOW
    if (is("/fetch-outflow")) {
      const resolved = resolveOutflowRange(query);
      if (resolved.error) return sendJson(res, 400, { success: false, error: resolved.error });
      const { key, from, to, isToday } = resolved;
      let rows, updatedAt;
      if (isToday) {
        const payload = await refreshOutflow();
        rows = payload.data;
        updatedAt = payload.lastUpdated;
      } else {
        rows = await fetchOutflow(from, to);
        updatedAt = now();
      }
      return sendJson(res, 200, {
        success: true, mode: "outflow", range: key,
        date: isToday ? "today" : (from === to ? from : `${from}..${to}`),
        from, to, rows, total: rows.length, updated_at: updatedAt, saved_to_firebase: isToday
      });
    }

    // MODE 7: CANCELLATION
    if (is("/fetch-cancellation")) {
      const staffIds = parseIdsParam(query);
      const dateStr = parseDateParam(query);
      if (query.date && !dateStr) {
        return sendJson(res, 400, { success: false, error: "date must be a valid YYYY-MM-DD date" });
      }
      const rows = await fetchCancellation(staffIds, dateStr);
      const payload = {
        updated_at: now(),
        filter_config: { staff_ids: staffIds, date: dateStr || "all" },
        total_rows: rows.length,
        data: rows
      };
      await saveCancellationToFirebase(payload);
      return sendJson(res, 200, { success: true, mode: "cancellation", ...payload });
    }

    if (is("/cancellation-columns")) {
      const columns = await runBigQuery({
        query: `#standardSQL
          SELECT column_name, data_type
          FROM \`trax-retail.backoffice.INFORMATION_SCHEMA.COLUMNS\`
          WHERE table_name = 'qat_cancelation_data'
          ORDER BY ordinal_position`,
        useLegacySql: false
      }, 10);
      return sendJson(res, 200, {
        success: true, staff_column: CANCEL_STAFF_COLUMN, date_column: CANCEL_DATE_COLUMN, columns
      });
    }

    // MODE 6: QUEUE MONITOR
    if (is("/queue-monitor/status")) {
      return sendJson(res, 200, {
        success: true, mode: "queue-monitor", ...queueState,
        config: {
          interval_sec: QUEUE_INTERVAL_SEC,
          concurrency: QUEUE_CONCURRENCY,
          heartbeat_sec: QUEUE_HEARTBEAT_SEC,
          projects_cache_sec: QUEUE_PROJECTS_CACHE_SEC,
          projects_source: SERVER_PROJECTS_URL,
          destination: QUEUE_FIREBASE_URL
        },
        projects: queueProjectsCache.list,
        project_count: queueProjectsCache.list.length
      });
    }

    if (is("/queue-monitor/refresh")) {
      if (queueState.running) {
        return sendJson(res, 409, { success: false, error: "A queue monitor cycle is already running" });
      }
      await getQueueProjects(true);
      const summary = await runQueueCycle();
      return sendJson(res, 200, { success: true, mode: "queue-monitor", ...summary, updated_at: now() });
    }

    if (is("/planning-ui")) {
      fs.readFile(PLANNING_HTML_PATH, "utf8", (err, html) => {
        if (err) return sendJson(res, 500, { error: "planning.html not found next to server.js: " + err.message });
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(html);
      });
      return;
    }

    // MODE 4: PLANNING
    if (is("/planning")) {
      const map = (await getFromFirebase(FIREBASE_PATH_PLANNING)) || {};
      const list = Object.entries(map).map(([id, e]) => ({ id, ...e }));
      return sendJson(res, 200, { success: true, data: list, count: list.length });
    }

    if (is("/planning", "POST")) {
      let body;
      try {
        body = await readJsonBody(req);
      } catch (err) {
        return sendJson(res, 400, { error: err.message });
      }
      const project_name = String(body.project_name || "").trim();
      const task_name = String(body.task_name || "").trim();
      const target = Number(body.target);
      if (!project_name || !task_name || !Number.isFinite(target) || target < 0) {
        return sendJson(res, 400, { error: "project_name, task_name, target (>= 0) required" });
      }
      const id = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
      const entry = { project_name, task_name, target, actual: 0, percentage: 0, created_at: now() };
      await axios.put(`${FIREBASE_URL}/planning/${id}.json`, entry);
      return sendJson(res, 200, { success: true, id, data: entry });
    }

    if (is("/planning", "DELETE")) {
      const id = String(query.id || "").trim();
      if (!/^[a-z0-9_-]+$/i.test(id)) return sendJson(res, 400, { error: "valid id required" });
      await axios.delete(`${FIREBASE_URL}/planning/${id}.json`);
      return sendJson(res, 200, { success: true, id });
    }

    if (is("/planning-fetch")) {
      const dateStr = parseDateParam(query);
      const updated = await refreshAllPlanning(dateStr);
      const list = Object.entries(updated).map(([id, e]) => ({ id, ...e }));
      return sendJson(res, 200, {
        success: true, date: dateStr || "today", data: list, count: list.length, updated_at: now()
      });
    }

    if (is("/staff-lookup")) return sendJson(res, 200, { csv: await fetchStaffLookup() });

    if (is("/project-task-lookup")) {
      try {
        const data = await fetchProjectTaskLookup();
        return sendJson(res, 200, { success: true, data, count: data.length });
      } catch (err) {
        return sendJson(res, 500, { success: false, error: err.message });
      }
    }

    if (is("/denominator-lookup")) {
      const data = await getDenominatorData(true);
      return sendJson(res, 200, {
        success: true,
        data,
        count: {
          byProjectTask: Object.keys(data.byProjectTask).length,
          byGID: Object.keys(data.byGID).length,
          uf: Object.keys(data.uf || {}).length
        }
      });
    }

    if (is("/team-leaders") || is("/staff-ids")) {
      return sendJson(res, 200, { staff_ids: TEAM_LEADERS, team_leaders: TEAM_LEADERS, count: TEAM_LEADERS.length });
    }

    sendJson(res, 404, { error: "Not found" });
  } catch (error) {
    console.error("❌ Server Error:", error.message);
    console.error("  Stack:", error.stack);
    sendJson(res, 500, { error: error.message });
  }
});

server.listen(PORT, HOST, () => {
  console.log(`🚀 QAT Server (Unified) running on http://${HOST}:${PORT}`);
  console.log(`🔐 Basic Auth user: ${AUTH_USER}`);
  startOutflowAutoLoop();
  startQueueAutoLoop();
});
