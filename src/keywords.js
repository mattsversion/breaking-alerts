export const deathRegex = /\b(dies?|dead|passes?\s+away|obituary|pronounced\s+dead|succumbed|fatal(?:ly)?\s+shot|shot\s+and\s+(?:killed|wounded))\b/i;

// Avoid accidental matches like "deadline" or "diesel"
export const excludeRegex = /\b(deadline|deadlock|diesel)\b/i;
