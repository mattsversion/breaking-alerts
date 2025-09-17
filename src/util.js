import dayjs from "dayjs";
import crypto from "crypto";

export const nowIso = () => dayjs().toISOString();
export const sha256 = (s) => crypto.createHash("sha256").update(String(s)).digest("hex");

export function normalizeTitle(t) {
  return (t || "")
    .toLowerCase()
    .replace(/\s+\|\s+.*$/, "") // drop site pipes
    .replace(/[“”"']/g, "")
    .replace(/\s+/g, " ")
    .trim();
}
