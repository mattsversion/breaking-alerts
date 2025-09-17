import fs from "fs";
import path from "path";
import { marked } from "marked";

const ROOT = path.resolve("wiki");
const CONTENT = path.join(ROOT, "content");
const PUB = path.join(ROOT, "public");

export function ensureWikiDirs() {
  fs.mkdirSync(CONTENT, { recursive: true });
  fs.mkdirSync(PUB, { recursive: true });
}

export function writePage({ slug, title, person, dod, score, sources, timeline }) {
  ensureWikiDirs();
  const mdPath = path.join(CONTENT, `${slug}.md`);
  const fm = [
    `---`,
    `title: "${title.replace(/"/g, '\\"')}"`,
    `canonical_name: "${person.replace(/"/g, '\\"')}"`,
    `dod: "${dod}"`,
    `score: ${score.toFixed(2)}`,
    `sources:`,
    ...sources.map(s => `  - "${s}"`),
    `---`
  ].join("\n");

  const body = [
    `## What happened`,
    `This page was generated automatically when the system confirmed reports about **${person}**.`,
    ``,
    `## Timeline`,
    ...timeline.map(t => `- ${t}`),
    ``,
    `## Sources`,
    ...sources.map(u => `- ${u}`)
  ].join("\n");

  fs.writeFileSync(mdPath, `${fm}\n\n${body}\n`, "utf8");
}

export function buildWikiIndex() {
  ensureWikiDirs();
  const items = fs.readdirSync(CONTENT).filter(f => f.endsWith(".md"));
  const links = items
    .map(f => f.replace(/\.md$/, ""))
    .sort()
    .reverse()
    .map(slug => `- [${slug}](./${slug}.html)`)
    .join("\n");

  const html = marked.parse(`# Breaking Alerts Wiki\n\n${links}\n`);
  fs.writeFileSync(path.join(PUB, "index.html"), html, "utf8");
}

export function buildWikiPages() {
  ensureWikiDirs();
  const items = fs.readdirSync(CONTENT).filter(f => f.endsWith(".md"));
  for (const f of items) {
    const md = fs.readFileSync(path.join(CONTENT, f), "utf8");
    const html = marked.parse(md);
    const slug = f.replace(/\.md$/, "");
    fs.writeFileSync(path.join(PUB, `${slug}.html`), html, "utf8");
  }
}
