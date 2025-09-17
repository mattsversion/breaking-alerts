import Parser from "rss-parser";
import YAML from "yaml";
import fs from "fs";
import { deathRegex, excludeRegex } from "./keywords.js";
import { normalizeTitle, sha256, nowIso } from "./util.js";

const parser = new Parser();

export function loadConfig() {
  const y = fs.readFileSync("config.yaml", "utf8");
  return YAML.parse(y);
}

export async function fetchFeed(url) {
  try {
    return await parser.parseURL(url);
  } catch (e) {
    return { items: [], feedUrl: url, error: String(e) };
  }
}

export function isCandidate(item) {
  const title = `${item.title || ""} ${item.contentSnippet || item.content || ""}`;
  if (!deathRegex.test(title)) return false;
  if (excludeRegex.test(title)) return false;
  return true;
}

export function basicItem(item, sourceName, tier) {
  const title = item.title || "";
  const link = item.link || item.guid || "";
  return {
    id: sha256(link),
    link,
    title,
    titleNorm: normalizeTitle(title),
    summary: item.contentSnippet || item.content || "",
    publishedAt: item.isoDate || item.pubDate || nowIso(),
    sourceName,
    tier
  };
}
export function fakeItem() {
  return {
    title: "Actor John Doe dies at 67",
    link: "http://example.com/john-doe",
    contentSnippet: "Breaking: Actor John Doe has died at age 67.",
    isoDate: new Date().toISOString()
  };
}
