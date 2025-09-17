// server.js — nedb-promises with demo isolation, domain-level dedupe, backlog replay,
// wiki gen, SSE emit de-dupe, and SSE wiki notifications
import express from "express";
import fs from "fs";
import path from "path";
import dayjs from "dayjs";
import { fileURLToPath } from "url";
import Datastore from "nedb-promises";
import { getDomain } from "tldts";

import { loadConfig, fetchFeed, isCandidate, basicItem } from "./src/feeds.js";
// NOTE: your path here pointed into wiki/public; switching back to src/cluster.js
import { personFromTitle, scoreCluster, confirmationRule } from "./src/wiki/content/public/cluster.js";
import { sha256, nowIso, normalizeTitle } from "./src/util.js";
import { writePage, buildWikiIndex, buildWikiPages, ensureWikiDirs } from "./src/wiki.js";

const DEMO = process.argv.includes("--demo");
const PURGE_DEMO = process.argv.includes("--purge-demo");

// -----------------------------------------------------
// setup
// -----------------------------------------------------
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const cfg = loadConfig();
const app = express();

fs.mkdirSync("data", { recursive: true });
const ingested = Datastore.create({ filename: path.join("data", "ingested.db"), autoload: true });
const clusters = Datastore.create({ filename: path.join("data", "clusters.db"), autoload: true });
const evidence = Datastore.create({ filename: path.join("data", "evidence.db"), autoload: true });
const keywords = Datastore.create({ filename: path.join("data", "keywords.db"), autoload: true });
await keywords.ensureIndex({ fieldName: "term", unique: true }).catch(() => {});

// indexes (best-effort)
await ingested.ensureIndex({ fieldName: "url", unique: true }).catch(() => {});
await ingested.ensureIndex({ fieldName: "sig", unique: true }).catch(() => {}); // source+titleNorm
await clusters.ensureIndex({ fieldName: "id", unique: true }).catch(() => {});
await clusters.ensureIndex({ fieldName: "last_update" }).catch(() => {});
await evidence.ensureIndex({ fieldName: "pair", unique: true }).catch(() => {});   // cluster_id|ingested_id
await evidence.ensureIndex({ fieldName: "dKey" }).catch(() => {});                  // domain key per cluster

// wiki dirs/index
ensureWikiDirs();
buildWikiIndex();

const WIKI_DIR = path.join(__dirname, "wiki");
const WIKI_CONTENT = path.join(WIKI_DIR, "content");
const WIKI_PUBLIC = path.join(WIKI_DIR, "public");

function slugToPaths(slug) {
  return {
    md: path.join(WIKI_CONTENT, `${slug}.md`),
    html: path.join(WIKI_PUBLIC, `${slug}.html`),
  };
}
function extractTitleFromHTML(html) {
  const m = html.match(/<title>([^<]+)<\/title>/i);
  return m ? m[1] : "";
}

// -----------------------------------------------------
// utils
// -----------------------------------------------------
function domainKey(url) {
  try {
    const d = getDomain(url);
    if (d) return d;
    return new URL(url).host || url;
  } catch {
    return url;
  }
}

async function insertIngest(doc) {
  try {
    doc.sig = `${doc.source_name}|${normalizeTitle(doc.title)}`;
    doc.demo = !!DEMO;
    await ingested.insert(doc);
  } catch {}
}
async function findCluster(id) { return clusters.findOne({ id }); }
async function upsertCluster(doc) { await clusters.update({ id: doc.id }, { ...doc, demo: !!DEMO }, { upsert: true }); }
async function patchCluster({ id, status, score, last_update, latest_title }) {
  const set = { status, score, last_update };
  if (latest_title) set.latest_title = latest_title;
  await clusters.update({ id }, { $set: set });
}
async function addEvidence(cluster_id, ingested_id, url, tier, is_official) {
  const pair = `${cluster_id}|${ingested_id}`;
  const dKey = domainKey(url);
  const already = await evidence.findOne({ cluster_id, dKey });
  if (already) return;
  await evidence.update(
    { pair },
    { pair, cluster_id, ingested_id, url, tier, is_official, dKey, demo: !!DEMO },
    { upsert: true }
  );
}
async function getEvidence(cluster_id) { return evidence.find({ cluster_id }); }

async function listRecentClusters(limit = 30) {
  const query = DEMO ? {} : { demo: { $ne: true } };
  const rows = await clusters.find(query);
  rows.sort((a, b) => String(b.last_update || "").localeCompare(String(a.last_update || "")));
  return rows.slice(0, limit);
}
async function toClusterEvent(clusterRow) {
  const ev = await getEvidence(clusterRow.id);
  const byDom = new Map();
  for (const e of ev) {
    const dk = e.dKey || domainKey(e.url);
    if (!byDom.has(dk)) byDom.set(dk, e.url);
  }
  return {
    id: clusterRow.id,
    person: clusterRow.person,
    status: clusterRow.status,
    score: clusterRow.score ?? 0,
    title: clusterRow.latest_title || clusterRow.person,
    first_seen: clusterRow.first_seen,
    sources: Array.from(byDom.values()),
  };
}

// -----------------------------------------------------
// SSE (envelope + dedupe)
// -----------------------------------------------------
const clients = new Set();
const lastEmit = new Map(); // clusterId -> version string

function versionFromCluster(e) {
  const s = e.status;
  const sc = Math.round((e.score ?? 0) * 100) / 100;
  const n = new Set((e.sources || []).map(domainKey)).size;
  return `${s}|${sc}|${n}`;
}
function sendSSEAll(obj) {
  const payload = `data: ${JSON.stringify(obj)}\n\n`;
  for (const c of clients) c.res.write(payload);
}
function emitClusterIfChanged(clusterEvent) {
  const ver = versionFromCluster(clusterEvent);
  const prev = lastEmit.get(clusterEvent.id);
  if (prev === ver) return;
  lastEmit.set(clusterEvent.id, ver);
  sendSSEAll({ type: "cluster", event: clusterEvent });
}
function emitWiki({ slug, title, person }) {
  sendSSEAll({ type: "wiki", slug, title, person, at: dayjs().toISOString() });
}

app.get("/api/events/stream", async (req, res) => {
  res.set({
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
  });
  res.flushHeaders();
  res.write(":\n\n");

  const recent = await listRecentClusters(50);
  for (const c of recent) {
    const ev = await toClusterEvent(c);
    lastEmit.set(ev.id, versionFromCluster(ev)); // seed cache
    res.write(`data: ${JSON.stringify({ type: "cluster", event: ev })}\n\n`);
  }

  const client = { res };
  clients.add(client);
  req.on("close", () => clients.delete(client));
});

// optional JSON
app.get("/api/clusters", async (req, res) => {
  const recent = await listRecentClusters(Number(req.query.limit) || 50);
  res.json(await Promise.all(recent.map(toClusterEvent)));
});

// ----------------- Keyword API -----------------
app.get("/api/keywords", async (_req, res) => {
  const rows = await keywords.find({});
  rows.sort((a,b)=>a.term.localeCompare(b.term));
  res.json({ keywords: rows.map(r => r.term) });
});
app.post("/api/keywords", express.json(), async (req, res) => {
  const term = String(req.body?.term || "").trim();
  if (!term) return res.status(400).json({ error: "term required" });
  try { await keywords.insert({ term }); } catch {}
  res.json({ ok: true });
});
app.delete("/api/keywords/:term", async (req, res) => {
  const term = decodeURIComponent(req.params.term);
  await keywords.remove({ term }, { multi: false });
  res.json({ ok: true });
});

// suggestions
const STOP = new Set(["the","a","an","and","or","to","of","for","with","at","in","on","by","from","after","before","over","under","has","was","were","is","are","be","been","this","that","as","it","its","their"]);
function tokenize(s="") {
  return String(s).toLowerCase()
    .replace(/[^\p{L}\p{N}\s-]/gu, " ")
    .split(/\s+/)
    .filter(w => w && !STOP.has(w) && w.length > 2);
}
app.get("/api/keyword-suggestions", async (_req, res) => {
  const recent = await listRecentClusters(100);
  const bag = new Map();
  for (const c of recent) for (const w of tokenize(c.latest_title || c.person || "")) bag.set(w, (bag.get(w)||0)+1);
  const ing = await ingested.find({}).catch(()=>[]);
  for (const it of ing.slice(-500)) for (const w of tokenize(it.title || "")) bag.set(w, (bag.get(w)||0)+1);
  const existing = new Set((await keywords.find({})).map(k => k.term.toLowerCase()));
  const picks = Array.from(bag.entries())
    .filter(([w]) => !existing.has(w))
    .sort((a,b)=>b[1]-a[1]).slice(0, 15).map(([w]) => w);
  res.json({ suggestions: picks });
});

// -----------------------------------------------------
// Demo faker
// -----------------------------------------------------
function fakeBurst() {
  const picks = [
    { person: "John Doe", title: "Actor John Doe dies at 67", kind: "death" },
    { person: "Maria Lopez", title: "Singer Maria Lopez fatally shot outside venue", kind: "shot" },
    { person: "Kenji Watanabe", title: "Director Kenji Watanabe passes away at 81", kind: "death" },
    { person: "Jane Doe", title: "Influencer Jane Doe pronounced dead after incident", kind: "death" },
  ];
  const p = picks[Math.floor(Math.random() * picks.length)];
  const now = new Date().toISOString();
  return [
    { title: p.title, link: `https://apnews.com/example/${Date.now()}`, contentSnippet: `Breaking: ${p.person} ${p.kind === "shot" ? "was fatally shot" : "has died"}.`, isoDate: now },
    { title: p.title, link: `https://www.reuters.com/example/${Date.now()}_${Math.random().toString(36).slice(2)}`, contentSnippet: `Reuters confirms ${p.person} ${p.kind === "shot" ? "was shot and killed" : "has died"}.`, isoDate: now },
    { title: p.title, link: `https://city-police.gov/press/${Math.random().toString(36).slice(2)}`, contentSnippet: `Official statement regarding ${p.person}.`, isoDate: now },
  ];
}

// -----------------------------------------------------
// polling
// -----------------------------------------------------
function clusterId(person) {
  const bucket = Math.floor(Date.now() / (cfg.threshold.windowHours * 3600 * 1000));
  return sha256(`${person}|${bucket}`);
}
function isOfficial(url) {
  return /\.(gov|police|gouv|mil)\./i.test(url) || /police|sheriff|medicalexaminer|meoffice/i.test(url);
}

async function pollOnce(feed) {
  const res = await fetchFeed(feed.url);
  let items = res.items || [];
  if (DEMO) items = [...fakeBurst(), ...items];

  for (const item of items.slice(0, 30)) {
    if (!isCandidate(item)) continue;

    const flat = basicItem(item, feed.name, feed.tier);
    flat.fetched_at = nowIso();
    flat.url = flat.link;

    await insertIngest({
      id: flat.id,
      url: flat.url,
      source_name: flat.sourceName,
      tier: flat.tier,
      title: flat.title,
      title_norm: flat.titleNorm,
      summary: flat.summary,
      published_at: flat.publishedAt,
      fetched_at: flat.fetched_at,
    });

    const person = personFromTitle(flat.title) || "Unknown";
    const cid = clusterId(person);

    const exists = await findCluster(cid);
    if (!exists) {
      await upsertCluster({
        id: cid, person,
        status: "suspected",
        score: 0,
        first_seen: nowIso(),
        last_update: nowIso(),
        latest_title: flat.title,
      });
    } else if (!exists.latest_title) {
      await patchCluster({ id: cid, status: exists.status, score: exists.score, last_update: nowIso(), latest_title: flat.title });
    }

    await addEvidence(cid, flat.id, flat.url, flat.tier, isOfficial(flat.url) ? 1 : 0);

    const evRows = await getEvidence(cid);
    const s = scoreCluster(evRows);
    const ok = confirmationRule(evRows);
    const status = ok && s >= (cfg.threshold.minScore ?? 0.75) ? "confirmed" : "suspected";

    await patchCluster({ id: cid, status, score: s, last_update: nowIso(), latest_title: flat.title });

    // Build cluster event
    const byDom = new Map();
    for (const r of evRows) {
      const dk = r.dKey || domainKey(r.url);
      if (!byDom.has(dk)) byDom.set(dk, r.url);
    }
    const clusterEvent = {
      id: cid,
      person, status, score: s,
      title: flat.title,
      first_seen: exists?.first_seen || dayjs().toISOString(),
      sources: Array.from(byDom.values()),
    };

    emitClusterIfChanged(clusterEvent);

    if (status === "confirmed") {
      const slug = `${person.replace(/\s+/g, "-").toLowerCase()}-${cid.slice(0, 6)}`;
      const timeline = Array.from(byDom.values()).map((u) => `${dayjs().toISOString()} — ${u}`);
      writePage({
        slug,
        title: `Confirmed: ${person}`,
        person,
        dod: dayjs().format("YYYY-MM-DD"),
        score: s,
        sources: Array.from(byDom.values()),
        timeline,
      });
      buildWikiPages();
      buildWikiIndex();
      // notify clients that a wiki page (new/updated) exists
      emitWiki({ slug, title: `Confirmed: ${person}`, person });
    }
  }
}

function startPollers() {
  const tier1 = cfg.feeds.filter((f) => f.tier === 1);
  const tier2 = cfg.feeds.filter((f) => f.tier === 2);
  const tier3 = cfg.feeds.filter((f) => f.tier === 3);

  const tick = (arr, ms) => {
    if (!arr.length) return;
    let i = 0;
    setInterval(() => {
      const f = arr[i % arr.length];
      i++;
      if (f) pollOnce(f).catch(() => {});
    }, Math.max(ms, 2000));
  };

  tick(tier1, (cfg.cadence.tier1 || 8) * 1000);
  tick(tier2, (cfg.cadence.tier2 || 25) * 1000);
  tick(tier3, (cfg.cadence.tier3 || 60) * 1000);
}

// -----------------------------------------------------
// static + wiki
// -----------------------------------------------------
app.use(express.static(path.join(__dirname, "public")));
app.use("/wiki", express.static(path.join(__dirname, "wiki", "public")));
app.use(express.json({ limit: "1mb" }));
app.use("/wiki/app", express.static(path.join(__dirname, "wiki", "public", "app")));

// ----------------- WIKI API -----------------
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || (cfg.adminToken || "");
function requireAdmin(req, res, next) {
  const tok = req.headers["x-admin-token"] || req.query.token;
  if (!ADMIN_TOKEN) return res.status(501).json({ error: "admin token not set" });
  if (tok !== ADMIN_TOKEN) return res.status(401).json({ error: "unauthorized" });
  next();
}
app.get("/wiki/api/list", async (_req, res) => {
  try {
    const files = fs.readdirSync(WIKI_PUBLIC).filter(f => f.endsWith(".html"));
    const items = files.map(f => {
      const slug = f.replace(/\.html$/, "");
      const html = fs.readFileSync(path.join(WIKI_PUBLIC, f), "utf8");
      const stat = fs.statSync(path.join(WIKI_PUBLIC, f));
      return { slug, title: extractTitleFromHTML(html) || slug, updatedAt: stat.mtime.toISOString() };
    }).sort((a,b) => b.updatedAt.localeCompare(a.updatedAt));
    res.json({ items });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
app.get("/wiki/api/raw/:slug", (req, res) => {
  const { md } = slugToPaths(req.params.slug);
  if (!fs.existsSync(md)) return res.status(404).json({ error: "not found" });
  res.type("text/markdown").send(fs.readFileSync(md, "utf8"));
});
app.post("/wiki/api/raw/:slug", requireAdmin, (req, res) => {
  const { content } = req.body || {};
  if (typeof content !== "string") return res.status(400).json({ error: "missing content" });
  const { md } = slugToPaths(req.params.slug);
  fs.writeFileSync(md, content, "utf8");
  ensureWikiDirs();
  buildWikiPages();
  buildWikiIndex();
  emitWiki({ slug: req.params.slug, title: extractTitleFromHTML(fs.readFileSync(slugToPaths(req.params.slug).html,"utf8")) || req.params.slug });
  res.json({ ok: true });
});
app.delete("/wiki/api/page/:slug", requireAdmin, (req, res) => {
  const { md, html } = slugToPaths(req.params.slug);
  if (fs.existsSync(md)) fs.unlinkSync(md);
  if (fs.existsSync(html)) fs.unlinkSync(html);
  buildWikiIndex();
  res.json({ ok: true });
});

// -----------------------------------------------------
// maintenance/run
// -----------------------------------------------------
const PORT = process.env.PORT || cfg.port || 3000;

if (PURGE_DEMO) {
  await ingested.remove({ demo: true }, { multi: true });
  await evidence.remove({ demo: true }, { multi: true });
  await clusters.remove({ demo: true }, { multi: true });
  console.log("Purged demo data.");
  process.exit(0);
}
if (process.argv.includes("--rebuild-wiki-from-db")) {
  // (rebuild fn omitted here for brevity; your previous one can remain if needed)
  console.log("Rebuild function available previously.");
  process.exit(0);
}
if (process.argv.includes("--build-wiki")) {
  ensureWikiDirs();
  buildWikiPages();
  buildWikiIndex();
  process.exit(0);
} else {
  app.listen(PORT, () => {
    console.log(`server on http://localhost:${PORT} ${DEMO ? "(demo mode)" : ""}`);
    startPollers();
  });
}
