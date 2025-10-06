// server/index.js
require('dotenv').config();
const express = require('express');
const cors = require('cors');
const rateLimit = require('express-rate-limit');
const { io: socketIOClient } = require('socket.io-client');

// Node 18+ has global fetch

/* ========================
   OpenAI (server-side only)
======================== */
let openai = null;
try {
  const OpenAI = require('openai');
  openai = new OpenAI({ apiKey: process.env.OPENAI_API_KEY });
} catch (err) {
  console.warn('⚠️ OpenAI SDK not loaded. Install with `npm i openai` if you will use /api/cassandra/chat');
}

const app = express();

/* ========================
   Config / Environment
======================== */
const PORT = process.env.PORT || 3004;
const LIVEKIT_URL = process.env.LIVEKIT_URL || 'wss://pump-prod-tg2x8veh.livekit.cloud';
const DEFAULT_MINT_ID = process.env.MINT_ID || null;
const ROOM_ID = process.env.ROOM_ID || null;
const CASSANDRA_MODEL = process.env.CASSANDRA_MODEL || 'gpt-4o-mini';
const CASSANDRA_USE_MODERATION =
  String(process.env.CASSANDRA_USE_MODERATION || 'false').toLowerCase() === 'true';

// Jupiter config (single tracked mint)
const JUP_BASE = process.env.JUPITER_PRICE_BASE || 'https://lite-api.jup.ag';
const JUP_API_KEY = process.env.JUPITER_API_KEY || null;
const JUP_TOKEN_SEARCH_URL = (q) => `${JUP_BASE}/tokens/v2/search?query=${encodeURIComponent(q)}`;

const TRACKED_MINT = (process.env.JUPITER_TRACK_MINT || '').trim();
const PRICE_TTL_MS = Number(process.env.JUPITER_PRICE_TTL_MS || 5000);
const POLL_MS = Number(process.env.JUPITER_POLL_MS || PRICE_TTL_MS || 5000);

/* ========================
   Middleware
======================== */
app.use(cors({ origin: '*', credentials: false }));
app.use(express.json({ limit: '1mb' }));
app.use(rateLimit({ windowMs: 60_000, max: 800, standardHeaders: true, legacyHeaders: false }));

/* ========================
   In-memory Chat Store
======================== */
let chatMessages = [];
let messageIdCounter = 1;

// SSE clients
let sseClients = [];

/* ========================
   Pump.fun Chat Listener
======================== */
class PumpFunChatListener {
  constructor(roomId) {
    this.roomId = roomId;
    this.socket = null;
    this.messageCount = 0;
  }
  connect() {
    console.log('🔌 Connecting to pump.fun livechat...');
    this.socket = socketIOClient('wss://livechat.pump.fun', {
      transports: ['websocket'],
      reconnection: true,
      reconnectionDelay: 1000,
      reconnectionDelayMax: 5000,
      reconnectionAttempts: Infinity,
    });

    this.socket.on('connect', () => {
      console.log('✅ Connected to pump.fun livechat');
      this.joinRoom();
    });
    this.socket.on('disconnect', (reason) => console.log(`❌ Disconnected from pump.fun: ${reason}`));
    this.socket.on('connect_error', (error) => console.error('🚫 Connection error:', error.message));
    this.socket.on('reconnect', (attempt) => { console.log(`🔄 Reconnected after ${attempt} attempts`); this.joinRoom(); });

    const events = ['message', 'messages', 'chat', 'newMessage', 'chatMessage', 'history', 'messageHistory'];
    events.forEach((evt) => this.socket.on(evt, (...args) => this._handleIncoming(args)));
    this.socket.onAny((eventName, ...args) => { if (['message','messages','chat'].includes(eventName)) this._handleIncoming(args); });
  }
  joinRoom() {
    console.log(`🚪 Joining room: ${this.roomId}`);
    [{event:'join'},{event:'joinRoom'},{event:'subscribe'},{event:'room:join'}]
      .forEach(({event}) => this.socket.emit(event, { roomId: this.roomId }));
  }
  _handleIncoming(args) {
    this.messageCount++;
    if (Array.isArray(args[0])) args[0].forEach((m) => this._processMessage(m));
    else if (args[0] && typeof args[0] === 'object') this._processMessage(args[0]);
  }
  _processMessage(msg) {
    if (msg?.username && msg?.message) {
      const formatted = {
        id: messageIdCounter++,
        user: msg.username,
        userAddress: msg.userAddress,
        text: String(msg.message),
        timestamp: msg.timestamp || Date.now(),
        roomId: msg.roomId || this.roomId,
      };
      console.log(`💬 ${formatted.user}: ${formatted.text}`);
      chatMessages.push(formatted);
      if (chatMessages.length > 300) chatMessages = chatMessages.slice(-300);
      broadcastSSE({ type: 'message', ...formatted });
    }
  }
  disconnect() { if (this.socket) { console.log('👋 Disconnecting from pump.fun...'); this.socket.disconnect(); } }
}

/* ========================
   SSE Helpers
======================== */
function addSseClient(res) { sseClients.push(res); console.log(`👤 Client connected. Total clients: ${sseClients.length}`); }
function removeSseClient(res) { sseClients = sseClients.filter((c) => c !== res); console.log(`👋 Client disconnected. Total clients: ${sseClients.length}`); }
function broadcastSSE(payload) {
  const data = `data: ${JSON.stringify(payload)}\n\n`;
  sseClients.forEach((res) => { try { res.write(data); } catch {} });
}

/* ========================
   Jupiter Token Cache (search v2)
======================== */
const tokenCache = {
  at: 0,           // timestamp
  token: null,     // the chosen token object
  raw: null,       // full array from API
  query: '',       // last query used (mint)
};

function isFresh(ts, ttl) { return Date.now() - ts < ttl; }

function pickBestToken(items = [], queryMint = '') {
  if (!Array.isArray(items) || items.length === 0) return null;
  // 1) Exact mint id match
  const exact = items.find(t => t?.id && t.id === queryMint);
  if (exact) return exact;
  // 2) Verified & high organicScore
  const verified = items
    .filter(t => t?.isVerified)
    .sort((a,b) => (b?.organicScore ?? 0) - (a?.organicScore ?? 0));
  if (verified[0]) return verified[0];
  // 3) Fallback to highest organicScore
  return items.slice().sort((a,b) => (b?.organicScore ?? 0) - (a?.organicScore ?? 0))[0];
}

async function fetchJupiterToken(queryMint) {
  if (!queryMint) throw new Error('No mint provided for token search');
  const url = JUP_TOKEN_SEARCH_URL(queryMint);
  const headers = { Accept: 'application/json' };
  if (JUP_API_KEY) headers['x-api-key'] = JUP_API_KEY;

  const r = await fetch(url, { headers });
  if (!r.ok) {
    const txt = await r.text().catch(() => '');
    throw new Error(`Jupiter token search ${r.status}: ${txt.slice(0, 200)}`);
  }
  const arr = await r.json().catch(() => []);
  if (!Array.isArray(arr)) throw new Error('Unexpected token search response');

  const picked = pickBestToken(arr, queryMint);
  return { picked, arr };
}

async function refreshTrackedToken({ force = false, mintOverride = null } = {}) {
  const mint = (mintOverride || TRACKED_MINT || '').trim();
  if (!mint) return { ok: false, error: 'No tracked mint configured (JUPITER_TRACK_MINT)' };

  if (!force && tokenCache.token && tokenCache.query === mint && isFresh(tokenCache.at, PRICE_TTL_MS)) {
    return { ok: true, cached: true, token: tokenCache.token, raw: tokenCache.raw, at: tokenCache.at };
  }

  const { picked, arr } = await fetchJupiterToken(mint);
  if (!picked) throw new Error('Token not found in Jupiter search results');

  tokenCache.at = Date.now();
  tokenCache.token = picked;
  tokenCache.raw = arr;
  tokenCache.query = mint;

  return { ok: true, cached: false, token: picked, raw: arr, at: tokenCache.at };
}

/* ========================
   API: Chat (Pump.fun ingest)
======================== */
app.get('/api/chat', (req, res) => {
  const { since, limit = 50 } = req.query;
  let list = chatMessages;
  if (since) {
    const s = parseInt(String(since), 10);
    if (!Number.isNaN(s)) list = list.filter((m) => m.timestamp > s);
  }
  const lim = Math.max(1, Math.min(500, parseInt(String(limit), 10) || 50));
  list = list.slice(-lim);
  res.json({ success: true, messages: list, count: list.length, totalMessages: chatMessages.length });
});

app.post('/api/chat', (req, res) => {
  const { user, text } = req.body || {};
  if (!user || !text) return res.status(400).json({ success: false, error: 'User and text are required' });
  const msg = { id: messageIdCounter++, user, text: String(text).trim(), timestamp: Date.now(), isTestMessage: true };
  chatMessages.push(msg);
  broadcastSSE({ type: 'message', ...msg });
  res.status(201).json({ success: true, message: msg });
});

app.get('/api/chat/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('Access-Control-Allow-Origin', '*');

  res.write(`data: ${JSON.stringify({ type: 'connected', message: 'Connected to chat stream', totalMessages: chatMessages.length })}\n\n`);
  chatMessages.slice(-30).forEach((m) => res.write(`data: ${JSON.stringify({ type: 'message', ...m })}\n\n`));

  addSseClient(res);
  const hb = setInterval(() => { try { res.write(`data: ${JSON.stringify({ type: 'heartbeat', timestamp: Date.now(), viewers: sseClients.length })}\n\n`); } catch { clearInterval(hb); } }, 30000);
  req.on('close', () => { clearInterval(hb); removeSseClient(res); });
});

app.delete('/api/chat', (_req, res) => { chatMessages = []; messageIdCounter = 1; res.json({ success: true, message: 'All chat messages cleared' }); });
app.get('/api/viewers', (_req, res) => res.json({ success: true, count: sseClients.length }));
app.get('/api/stats', (_req, res) => res.json({ success: true, stats: { totalMessages: chatMessages.length, connectedClients: sseClients.length, uptime: process.uptime(), memoryUsage: process.memoryUsage() } }));

/* ========================
   API: Health
======================== */
app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
    timestamp: Date.now(),
    pumpFunConnected: !!pumpFunListener?.socket?.connected,
    openaiConfigured: Boolean(process.env.OPENAI_API_KEY),
    elevenlabsConfigured: Boolean(process.env.ELEVENLABS_API_KEY),
    trackedMint: TRACKED_MINT || null,
    tokenCache: {
      at: tokenCache.at,
      query: tokenCache.query,
      hasToken: !!tokenCache.token,
      ttlMs: PRICE_TTL_MS,
    }
  });
});

/* ========================
   API: Livestream Join (LiveKit)
======================== */
app.post('/api/livestream/join', async (req, res) => {
  try {
    const mintId = req.body?.mintId || DEFAULT_MINT_ID;
    if (!mintId) return res.status(400).json({ error: 'mintId is required' });

    console.log('🎥 Joining Pump.fun livestream for:', mintId);

    const pfResp = await fetch('https://livestream-api.pump.fun/livestream/join', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Origin: 'https://pump.fun', Referer: 'https://pump.fun/' },
      body: JSON.stringify({ mintId }),
    });

    const raw = await pfResp.text();
    console.log('📡 Pump.fun raw join response:', raw);

    let pfData;
    try { pfData = JSON.parse(raw); }
    catch { return res.status(502).json({ error: 'Pump.fun did not return JSON', raw: raw.slice(0, 200) }); }

    if (!pfData?.token) return res.status(502).json({ error: 'No token in Pump.fun response', raw: pfData });

    res.json({ url: LIVEKIT_URL, token: pfData.token, role: pfData.role || 'viewer' });
  } catch (err) {
    console.error('❌ Livestream join failed:', err);
    res.status(500).json({ error: 'Failed to join livestream', details: err?.message || String(err) });
  }
});

/* =========================================================
   OpenAI Chat — ALWAYS inject current market snapshot
========================================================= */
const chatLimiter = rateLimit({ windowMs: 60_000, max: 60, standardHeaders: true, legacyHeaders: false });
app.use('/api/cassandra/chat', chatLimiter);

function buildCassandraSystemPrompt() {
  return `
You are Cassandra — an AI memecoin developer on Solana who live-streams 24/7.
Tone: lively, sharp, a little cheeky but helpful. Keep replies concise by default.
Abilities: reads market data (when provided), chats with viewers, plans tactics, and explains decisions.
Constraints:
- Never claim to have executed real wallet actions unless provided an explicit result in context.
- No financial advice; offer information and entertaining commentary instead.
- Use clear markdown where useful (lists, short bullets).
`.trim();
}

function formatPct(x) {
  if (x === null || x === undefined) return '—';
  const p = Number(x) * 100;
  const s = (p >= 0 ? '+' : '') + p.toFixed(Math.abs(p) < 1 ? 2 : 1) + '%';
  return s;
}

function buildMarketContextFromToken(t, note = 'Jupiter token search v2') {
  if (!t) return null;
  const lines = [];
  const name = t.name || t.symbol || t.id;
  const price = typeof t.usdPrice === 'number' ? `$${t.usdPrice.toLocaleString(undefined,{ maximumFractionDigits: 8 })}` : '—';
  const mcap = typeof t.mcap === 'number' ? `$${Math.round(t.mcap).toLocaleString()}` : '—';
  const fdv  = typeof t.fdv === 'number'  ? `$${Math.round(t.fdv).toLocaleString()}`  : '—';
  const liq  = typeof t.liquidity === 'number' ? `$${Math.round(t.liquidity).toLocaleString()}` : '—';

  lines.push(`Token: ${name} (${t.symbol || '—'})`);
  lines.push(`Mint: ${t.id}`);
  lines.push(`Price: ${price}`);
  lines.push(`MCAP: ${mcap} | FDV: ${fdv} | Liquidity: ${liq}`);
  // short horizon stats
  const s5  = t.stats5m || {};
  const s1h = t.stats1h || {};
  const s24 = t.stats24h || {};
  lines.push(`Δ5m: ${formatPct(s5.priceChange)} | Δ1h: ${formatPct(s1h.priceChange)} | Δ24h: ${formatPct(s24.priceChange)}`);

  return [`Market snapshot (${note}) — fetched ${new Date().toISOString()}:`, ...lines].join('\n');
}

async function moderateIfEnabled(text) {
  if (!CASSANDRA_USE_MODERATION) return { ok: true };
  if (!openai) return { ok: false, reason: 'OpenAI not configured' };
  try {
    const mod = await openai.moderations.create({ model: 'omni-moderation-latest', input: text });
    const flagged = mod?.results?.[0]?.flagged ?? false;
    return flagged ? { ok: false, reason: 'Message flagged by moderation' } : { ok: true };
  } catch (e) {
    return { ok: false, reason: 'Moderation check failed' };
  }
}

/**
 * body: {
 *   message: string,
 *   history?: Array<{ role: 'user'|'assistant'|'system', content: string }>,
 *   temperature?: number,
 *   marketMint?: string  // optional override
 * }
 */
app.post('/api/cassandra/chat', async (req, res) => {
  try {
    if (!openai || !process.env.OPENAI_API_KEY) {
      return res.status(503).json({ success: false, error: 'OpenAI not configured on server' });
    }
    const message = (req.body?.message || '').toString().trim();
    if (!message) return res.status(400).json({ success: false, error: 'Missing `message`' });

    const history = Array.isArray(req.body?.history) ? req.body.history.slice(-10) : [];
    const temperature = Math.min(1, Math.max(0, Number(req.body?.temperature ?? 0.6)));

    const mod = await moderateIfEnabled(message);
    if (!mod.ok) return res.status(400).json({ success: false, error: mod.reason || 'Content blocked' });

    // Decide which mint to use
    const marketMint =
      typeof req.body?.marketMint === 'string' && req.body.marketMint.trim()
        ? req.body.marketMint.trim()
        : TRACKED_MINT || '';

    let marketBlock = null;
    let tokenUsed = null;
    if (marketMint) {
      try {
        const out = await refreshTrackedToken({
          force: (!tokenCache.token || tokenCache.query !== marketMint || !isFresh(tokenCache.at, PRICE_TTL_MS)),
          mintOverride: marketMint
        });
        if (out.ok && out.token) {
          tokenUsed = out.token;
          marketBlock = buildMarketContextFromToken(out.token, `Jupiter token search v2 — mint ${marketMint}${out.cached ? ' (cached)' : ''}`);
        }
      } catch (e) {
        console.warn('⚠️ market token fetch failed:', e?.message || e);
      }
    }

    const system = buildCassandraSystemPrompt();
    const messages = [
      { role: 'system', content: system },
      ...(marketBlock ? [{ role: 'system', content: marketBlock }] : []),
      ...history
        .filter(m => m && typeof m.content === 'string' && ['system','user','assistant'].includes(m.role))
        .map(m => ({ role: m.role, content: m.content })),
      { role: 'user', content: message },
    ];

    const completion = await openai.chat.completions.create({
      model: CASSANDRA_MODEL,
      messages,
      temperature,
    });

    const choice = completion.choices?.[0];
    const reply = choice?.message?.content?.trim() || '(no reply)';
    const usage = completion.usage || null;

    return res.json({
      success: true,
      reply,
      model: CASSANDRA_MODEL,
      usage,
      marketMint: marketMint || null,
      marketAt: tokenCache.at || null,
      marketCached: isFresh(tokenCache.at, PRICE_TTL_MS),
      marketToken: tokenUsed ? {
        id: tokenUsed.id,
        symbol: tokenUsed.symbol,
        name: tokenUsed.name,
        usdPrice: tokenUsed.usdPrice,
        mcap: tokenUsed.mcap,
        fdv: tokenUsed.fdv,
        liquidity: tokenUsed.liquidity,
        stats5m: tokenUsed.stats5m,
        stats1h: tokenUsed.stats1h,
        stats24h: tokenUsed.stats24h,
        updatedAt: tokenUsed.updatedAt,
      } : null,
    });
  } catch (err) {
    console.error('❌ /api/cassandra/chat error:', err);
    return res.status(500).json({ success: false, error: err?.message || 'OpenAI request failed' });
  }
});

/* ========================
   API: Token / Price (from search v2)
======================== */

// GET /api/token -> fresh-ish snapshot (uses cache if fresh, else refreshes)
app.get('/api/token', async (req, res) => {
  try {
    const mint = (req.query.mint || '').toString().trim() || TRACKED_MINT;
    if (!mint) return res.status(400).json({ success: false, error: 'No tracked mint. Set JUPITER_TRACK_MINT or pass ?mint=<address>' });

    const out = await refreshTrackedToken({
      force: (!tokenCache.token || tokenCache.query !== mint || !isFresh(tokenCache.at, PRICE_TTL_MS)),
      mintOverride: mint
    });
    if (!out.ok || !out.token) return res.status(502).json({ success: false, error: out.error || 'Token not found' });

    return res.json({
      success: true,
      token: out.token,
      raw: out.raw,
      cached: !!out.cached,
      at: out.at,
      mintUsed: mint,
      source: 'jup-tokens-v2-search',
    });
  } catch (err) {
    console.error('❌ /api/token error:', err);
    return res.status(500).json({ success: false, error: 'Failed to fetch token' });
  }
});

// GET /api/token/cache -> immediate cache (even if stale)
app.get('/api/token/cache', (_req, res) => {
  if (!tokenCache.token) return res.status(404).json({ success: false, error: 'No token snapshot cached yet' });
  return res.json({
    success: true,
    token: tokenCache.token,
    raw: tokenCache.raw,
    at: tokenCache.at,
    fresh: isFresh(tokenCache.at, PRICE_TTL_MS),
    ttlMs: PRICE_TTL_MS,
    mintConfigured: TRACKED_MINT || null,
    source: 'cache',
  });
});

// Back-compat: GET /api/price -> returns usdPrice + token snapshot
app.get('/api/price', async (req, res) => {
  try {
    const mint = (req.query.mint || '').toString().trim() || TRACKED_MINT;
    if (!mint) return res.status(400).json({ success: false, error: 'No tracked mint. Set JUPITER_TRACK_MINT or pass ?mint=<address>' });

    const out = await refreshTrackedToken({
      force: (!tokenCache.token || tokenCache.query !== mint || !isFresh(tokenCache.at, PRICE_TTL_MS)),
      mintOverride: mint
    });
    if (!out.ok || !out.token) return res.status(502).json({ success: false, error: out.error || 'Token not found' });

    return res.json({
      success: true,
      price: out.token.usdPrice ?? null,
      token: out.token,
      cached: !!out.cached,
      at: out.at,
      mintUsed: mint,
      source: 'jup-tokens-v2-search',
    });
  } catch (err) {
    console.error('❌ /api/price error:', err);
    return res.status(500).json({ success: false, error: 'Failed to fetch price' });
  }
});

/* ========================
   API: ElevenLabs TTS
======================== */
const ttsLimiter = rateLimit({ windowMs: 60_000, max: 120, standardHeaders: true, legacyHeaders: false });
app.use('/api/tts/eleven', ttsLimiter);

const VALID_FORMATS = new Set([
  'mp3_22050_32','mp3_44100_32','mp3_44100_64','mp3_44100_96',
  'mp3_44100_128','mp3_44100_192',
  'pcm_8000','pcm_16000','pcm_22050','pcm_24000','pcm_32000','pcm_44100','pcm_48000',
  'ulaw_8000','alaw_8000',
  'opus_48000_32','opus_48000_64','opus_48000_96','opus_48000_128','opus_48000_192'
]);

app.post('/api/tts/eleven', async (req, res) => {
  try {
    const apiKey = process.env.ELEVENLABS_API_KEY;
    if (!apiKey) return res.status(503).json({ error: 'ELEVENLABS_API_KEY not set' });

    const textRaw = req.body?.text;
    const text = (typeof textRaw === 'string' ? textRaw : '').trim();
    if (!text) return res.status(400).json({ error: 'text is required' });

    const voiceId = String(req.body?.voiceId || 'fUjY9K2nAIwlALOwSiwc');
    const modelId = String(req.body?.modelId || 'eleven_monolingual_v1');

    let format = String(req.body?.format || 'mp3_44100_128');
    if (format === 'mp3') format = 'mp3_44100_128';
    if (format === 'wav') format = 'pcm_44100';
    if (!VALID_FORMATS.has(format)) format = 'mp3_44100_128';

    const url = `https://api.elevenlabs.io/v1/text-to-speech/${voiceId}`;

    const r = await fetch(url, {
      method: 'POST',
      headers: {
        'xi-api-key': apiKey,
        'Content-Type': 'application/json',
        'Accept': format.startsWith('mp3_') ? 'audio/mpeg' : format.startsWith('opus_') ? 'audio/ogg' : 'audio/wav',
      },
      body: JSON.stringify({
        text,
        model_id: modelId,
        output_format: format,
        voice_settings: { stability: 0.35, similarity_boost: 0.75, style: 0.2, use_speaker_boost: true },
      }),
    });

    if (!r.ok) {
      const errText = await r.text();
      return res.status(r.status).json({ error: 'ElevenLabs TTS failed', details: errText });
    }

    const contentType = r.headers.get('content-type') || (format.startsWith('mp3_') ? 'audio/mpeg' : format.startsWith('opus_') ? 'audio/ogg' : 'audio/wav');
    const ab = await r.arrayBuffer();
    const buf = Buffer.from(ab);

    res.setHeader('Content-Type', contentType);
    res.setHeader('Content-Length', String(buf.length));
    res.setHeader('Cache-Control', 'no-store');
    res.status(200).send(buf);
  } catch (err) {
    console.error('TTS error:', err);
    res.status(500).json({ error: 'TTS synthesis failed', details: err?.message || String(err) });
  }
});

/* ========================
   Start Server, Poller, Listener
======================== */
let pumpFunListener = null;
app.listen(PORT, async () => {
  console.log('\n' + '='.repeat(60));
  console.log(`🚀 Backend running on http://localhost:${PORT}`);
  console.log(`💬 Chat SSE:        http://localhost:${PORT}/api/chat/stream`);
  console.log(`🤖 Cassandra Chat:  http://localhost:${PORT}/api/cassandra/chat`);
  console.log(`🪙 Token (now):     http://localhost:${PORT}/api/token`);
  console.log(`🗃️ Token (cache):   http://localhost:${PORT}/api/token/cache`);
  console.log(`💵 Price (now):     http://localhost:${PORT}/api/price`);
  console.log(`🔊 ElevenLabs TTS:  http://localhost:${PORT}/api/tts/eleven`);
  console.log(`🎥 Livestream Join: http://localhost:${PORT}/api/livestream/join`);
  console.log(`❤️ Health:          http://localhost:${PORT}/health`);
  console.log('='.repeat(60) + '\n');

  if (ROOM_ID) {
    pumpFunListener = new PumpFunChatListener(ROOM_ID);
    pumpFunListener.connect();
  } else {
    console.warn('⚠️ ROOM_ID not set — chat listener disabled. Set ROOM_ID in .env to enable live chat ingest.');
  }

  // Warm token cache at boot + background poller
  if (TRACKED_MINT) {
    try {
      await refreshTrackedToken({ force: true });
      console.log(`🪐 Jupiter token cache warmed for mint: ${TRACKED_MINT}`);
    } catch (e) {
      console.warn('⚠️ Initial Jupiter token fetch failed:', e?.message || e);
    }
    setInterval(async () => {
      try {
        await refreshTrackedToken({ force: false });
      } catch (e) {
        console.warn('⚠️ Jupiter token refresh failed:', e?.message || e);
      }
    }, Math.max(1000, POLL_MS));
  } else {
    console.warn('⚠️ JUPITER_TRACK_MINT not set — market context disabled until configured.');
  }

  if (!process.env.OPENAI_API_KEY) console.warn('⚠️ OPENAI_API_KEY not set — /api/cassandra/chat will return 503 until configured.');
  if (!process.env.ELEVENLABS_API_KEY) console.warn('⚠️ ELEVENLABS_API_KEY not set — /api/tts/eleven will return 503 until configured.');
});

// Graceful shutdown
process.on('SIGINT', () => {
  console.log('\n⚠️ Shutting down...');
  try { pumpFunListener?.disconnect(); } finally { process.exit(0); }
});
