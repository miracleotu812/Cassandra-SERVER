// server/utils/jupiter.js
const JUP_BASE = process.env.JUPITER_PRICE_BASE || 'https://lite-api.jup.ag';
const JUP_PRICE_URL = `${JUP_BASE}/price/v3`;
const CACHE_TTL_MS = Number(process.env.JUPITER_PRICE_TTL_MS || 5000);

// ONE default mint (string or empty)
const DEFAULT_MINT = (process.env.JUPITER_TRACK_MINT || '').trim();

// simple in-memory cache
const _cache = new Map(); // key -> { at, data }

function _keyFromIds(ids) {
  return ids.map(s => String(s).trim()).filter(Boolean).sort().join(',');
}

/**
 * Core fetcher: accepts 1+ ids (mints or tickers), but we’ll usually pass a single mint.
 */
async function getJupiterPrices(ids = []) {
  const clean = ids.map(s => String(s).trim()).filter(Boolean);
  if (!clean.length) return { ok: false, error: 'No ids provided' };

  const key = _keyFromIds(clean);
  const now = Date.now();
  const hit = _cache.get(key);
  if (hit && now - hit.at < CACHE_TTL_MS) {
    return { ok: true, prices: hit.data.prices, raw: hit.data.raw, cached: true };
  }

  const url = `${JUP_PRICE_URL}?ids=${encodeURIComponent(clean.join(','))}`;
  const headers = {};
  if (process.env.JUPITER_API_KEY) headers['x-api-key'] = process.env.JUPITER_API_KEY;

  const r = await fetch(url, { headers });
  if (!r.ok) {
    const txt = await r.text().catch(() => '');
    return { ok: false, error: `Jupiter ${r.status}: ${txt.slice(0, 200)}` };
  }

  const json = await r.json().catch(() => ({}));

  // normalize: { [id]: priceNumber|null }
  const prices = {};
  const data = json?.data || json;
  for (const k of Object.keys(data || {})) {
    const v = data[k];
    prices[k] = typeof v?.price === 'number'
      ? v.price
      : (typeof v?.value === 'number' ? v.value : null);
  }

  const payload = { prices, raw: json };
  _cache.set(key, { at: now, data: payload });
  return { ok: true, prices, raw: json };
}

// Convenience for a single default mint
const getDefaultMint = () => DEFAULT_MINT || null;
const getTrackedPrice = () =>
  DEFAULT_MINT
    ? getJupiterPrices([DEFAULT_MINT])
    : Promise.resolve({ ok: false, error: 'No default mint configured (JUPITER_TRACK_MINT)' });

module.exports = { getJupiterPrices, getTrackedPrice, getDefaultMint };
