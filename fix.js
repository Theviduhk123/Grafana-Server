// Usage: node fix.js server.js   ->  server.fixed.js
const fs = require("fs");

function NEW_BLOCK() {
const GRAFANA_BASE = "https://monitor-public.trax-cloud.com";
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
}

const file = process.argv[2] || "server.js";
let src = fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n");

const code = NEW_BLOCK.toString().replace(/\r\n/g, "\n");
const block = code.slice(code.indexOf("{") + 1, code.lastIndexOf("}")).trim();

const start = src.indexOf("let grafanaSession = null;");
const fn = src.indexOf("async function getQueryResults");
const end = src.lastIndexOf("/*", fn);
if (start < 0 || fn < 0 || end <= start) throw new Error("Grafana section not found");
src = src.slice(0, start) + block + "\n\n" + src.slice(end);

function swap(from, to) {
  if (!src.includes(from)) throw new Error("Not found: " + from);
  src = src.replace(from, () => to);
}
swap("status === 401 || status === 403 || error.badSession", "status === 401 || error.badSession");
swap("if (grafanaSession === usedSession) grafanaSession = null;", "await refreshSession(usedSession);");
swap("if (queueMirror === null) await loadQueueMirror();",
     "await getGrafanaHeaders();\n    if (queueMirror === null) await loadQueueMirror();");

const out = file.replace(/\.js$/, "") + ".fixed.js";
fs.writeFileSync(out, src);
console.log("Created " + out);
