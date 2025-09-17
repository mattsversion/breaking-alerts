import { sha256, normalizeTitle, nowIso } from "../../../util.js";
import { parse as parseUrl } from "node:url";
import { getDomain } from "tldts";

/**
 * A “cluster” is an event per person inside a time window.
 * We keep minimal logic: personName + time bucket, evidence list, score, status.
 */
export function personFromTitle(title) {
  // Super-light heuristic: take leading capitalized token sequences before keyword.
  // This is intentionally simple to keep it dependency-free.
  // Example: "Actor John Doe dies at 67" -> "John Doe"
  const m = title.match(/([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,3}).{0,30}\b(dies?|dead|passes?|obituary|pronounced|fatal|shot)\b/);
  return m ? m[1].trim() : null;
}

export function independenceKey(url) {
  try {
    const d = getDomain(url) || parseUrl(url).host || url;
    return d;
  } catch {
    return url;
  }
}

export function scoreCluster(evidence) {
  // evidence: [{tier, isOfficial, url}]
  const bestTier = Math.min(...evidence.map(e => e.tier));
  const uniqueDomains = new Set(evidence.map(e => independenceKey(e.url))).size;
  const hasOfficial = evidence.some(e => e.isOfficial);

  // Simple scoring: higher for better tier, more sources, official flag
  const base = (6 - bestTier) * 0.6;          // tier1 => big base
  const sourcesBoost = Math.log1p(uniqueDomains) * 0.25;
  const officialBoost = hasOfficial ? 0.7 : 0;
  const raw = base + sourcesBoost + officialBoost;
  return Math.max(0, Math.min(1, raw / 2.0)); // normalize into 0..1
}

export function confirmationRule(evidence) {
  const tier1 = evidence.filter(e => e.tier === 1);
  const official = evidence.some(e => e.isOfficial);

  if (tier1.length >= 2) return true;
  if (tier1.length >= 1 && official) return true;

  const uniqueDomains = new Set(evidence.map(e => independenceKey(e.url))).size;
  if (evidence.length >= 3 && (tier1.length >= 1 || official) && uniqueDomains >= 2) return true;

  return false;
}
