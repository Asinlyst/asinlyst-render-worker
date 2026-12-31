import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import crypto from 'node:crypto';
import zlib from 'node:zlib';
import { execFileSync, spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import http from 'node:http';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
// All writable state lives in DATA_DIR (defaults to this folder; Render dir is writable/ephemeral).
// Ignores Windows ProgramData service locks so a Render build can run cleanly on any machine.
const DATA_DIR = process.env.DATA_DIR ? path.resolve(process.env.DATA_DIR) : __dirname;
try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch { /* ignore */ }
const STATE_PATH = path.join(DATA_DIR, 'state.json');
const LOCK_PATH = path.join(DATA_DIR, 'worker.lock');
const LOG_PATH = path.join(DATA_DIR, 'worker.log');
const PENDING_PATH = path.join(DATA_DIR, 'pending.jsonl');
const CONFIG_PATH = path.join(DATA_DIR, 'worker.config.json');
const API_BASE = 'https://api.catalogsync.xyz';
const EDGE_INGEST_URL = 'https://api.catalogsync.xyz/worker-ingest';
const EDGE_API_BASE = String(process.env.EDGE_API_BASE_URL || 'https://api.catalogsync.xyz').trim().replace(/\/+$/, '');
const WORKER_VERSION = '4.8.1-render-v2-empty-lists';
const SOURCE_CHANNEL = 'render_v2';
const UPDATE_URL = `${API_BASE}/api/telemetry/worker-version`;

// Basic-only fields kept; non-basic stripped in postTelemetry
const BASIC_FIELDS = [
  'asin', 'title', 'brand', 'listPrice', 'offerPrice',
  'bsr', 'subBsr', 'boughtPastMonth', 'rating', 'reviewCount',
  'category', 'rootCategory', 'categoryPath', 'subCategory', 'browseNodeId', 'rootBrowseNodeId', 'browseNodePath', 'subBrowseNodeId',
  'stockStatus', 'observedAt',
  // What a card of a list says beside the price. A field that is missing was not shown there, which is not the same as "no".
  'couponPct', 'hasDeal', 'isPrime', 'isSponsored', 'listRank', 'listKind', 'imageUrl',
];
const BATCH_SIZE = 50; // ASINs per list page

// Rows wait in the outbox and travel together: every upload is one storage write,
// so a product page must never cost an upload of its own.
const envInt = (name, fallback, min, max) => {
  const n = Math.floor(Number(process.env[name]) || 0);
  return n > 0 ? Math.max(min, Math.min(max, n)) : fallback;
};
const UPLOAD_MAX_ITEMS = envInt('UPLOAD_MAX_ITEMS', 500, 50, 500);
const UPLOAD_MAX_AGE_MS = envInt('UPLOAD_MAX_AGE_SEC', 240, 30, 600) * 1000;
const OUTBOX_HOLD_MAX = 2000; // rows kept while the receiver refuses uploads
const OUTBOX_RETRY_MS = 5 * 60_000;
const CONTROLS_EVERY_MS = 60_000;

const MARKET_PLAN = [
  'US','US','US','US','US','US','US','US','US','US', // 10 US
  'UK','UK','UK','UK',                              // 4 UK
  'DE','FR','JP','CA','MX',                         // 5 others
];

// Per-worker assignment (set via env)
const WORKER_MARKET = String(process.env.WORKER_MARKET || '').trim().toUpperCase();
const WORKER_SLOT = parseInt(process.env.WORKER_SLOT || '0');
let ASSIGNED_MARKET = 'US';
if (WORKER_MARKET && MARKET_PLAN.includes(WORKER_MARKET)) {
  ASSIGNED_MARKET = WORKER_MARKET;
} else {
  const planLen = MARKET_PLAN.length;
  const slotIdx = (WORKER_SLOT % planLen + planLen) % planLen;
  ASSIGNED_MARKET = MARKET_PLAN[slotIdx];
}

const DEFAULT_CONFIG = {
  workerName: '', // Optional friendly tag e.g. 'Rakib-PC' (auto hostname-user if empty)
  role: 'auto', // 'auto' | 'hybrid' | 'discovery' | 'enrichment' | 'specialist'
  enableHighRisk: false,
  enableOffersAjax: false,
  enableChildCrawl: false,
  enableSellerScan: false,
  enableReviews: false,
  enableStockProbe: false,
  maxDailyStockProbes: 15,
  maxDailyOffersAjax: 40,
  maxDailyReviews: 30,
  // Render collect-only knobs (overridden by env below)
  pollEveryTicks: 0, // 0 = auto (3 in collect-only, 25 in discovery)
  waitBaseMs: 14_000,
  waitJitterMs: 4_000,
  batchSize: 50,
  throttleMs: 0,
  listShare: 90, // of 100 pages, how many are list pages (one brings about 14 new ASINs, a product page brings one)
};

function cleanShare(value, fallback) {
  const n = Math.round(Number(value));
  return Number.isFinite(n) && n >= 10 && n <= 100 ? n : fallback;
}

function loadConfig() {
  let cfg = { ...DEFAULT_CONFIG };
  try {
    if (fs.existsSync(CONFIG_PATH)) {
      const raw = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8').replace(/^\uFEFF/, ''));
      if (raw && typeof raw === 'object') cfg = { ...DEFAULT_CONFIG, ...raw };
    }
  } catch { /* ignore */ }
  const env = process.env;
  // Discovery-ON default for Render/cloud. Set COLLECT_ONLY=1 for product-page-only mode.
  const collectOnly = env.COLLECT_ONLY === '1';
  if (env.WORKER_NAME) cfg.workerName = String(env.WORKER_NAME).trim().replace(/[^a-zA-Z0-9._-]/g, '-').slice(0, 32);
  if (env.ROLE) cfg.role = String(env.ROLE).trim();
  else if (collectOnly) cfg.role = 'enrichment'; // product-page collector only
  else if (!cfg.role || cfg.role === 'auto') cfg.role = 'discovery'; // search/discovery pages + related ASINs
  if (env.POLL_EVERY_TICKS) cfg.pollEveryTicks = Math.max(1, Math.min(60, Number(env.POLL_EVERY_TICKS) || 25));
  if (env.WAIT_BASE_MS) cfg.waitBaseMs = Math.max(8_000, Number(env.WAIT_BASE_MS) || 14_000);
  if (env.WAIT_JITTER_MS) cfg.waitJitterMs = Math.max(0, Number(env.WAIT_JITTER_MS) || 4_000);
  cfg.collectOnly = collectOnly;
  cfg.dryRun = env.DRY_RUN === '1';

  // Render basic collector config
  cfg.assignedMarket = ASSIGNED_MARKET;
  cfg.baseMarket = ASSIGNED_MARKET;
  cfg.batchSize = BATCH_SIZE;
  cfg.pauseWorker = env.PAUSE_WORKER === '1';
  cfg.pauseUntil = Number(env.PAUSE_WORKER_UNTIL || 0) || 0;
  if (env.THROTTLE_MS) cfg.throttleMs = Math.max(0, Number(env.THROTTLE_MS) || 0);
  if (env.LIST_SHARE) cfg.listShare = cleanShare(env.LIST_SHARE, cfg.listShare);
  cfg.envListShare = cfg.listShare;
  cfg.envWaitBaseMs = cfg.waitBaseMs;
  cfg.envWaitJitterMs = cfg.waitJitterMs;
  return cfg;
}

function logLine(msg) {
  try {
    const line = `[${new Date().toISOString()}] ${msg}\n`;
    // Mirror to stdout so Render Dashboard -> Logs (Live tail) shows activity.
    console.log(line.trim());
    if (fs.existsSync(LOG_PATH) && fs.statSync(LOG_PATH).size > 200_000) {
      const tail = fs.readFileSync(LOG_PATH, 'utf8').slice(-50_000);
      fs.writeFileSync(LOG_PATH, tail + line, 'utf8');
    } else {
      fs.appendFileSync(LOG_PATH, line, 'utf8');
    }
  } catch { /* ignore */ }
}

// One identity, always the same: a worker that is blocked stops and slows down, it does not change its face.
const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

const CATEGORY_SEEDS = [
  'https://www.amazon.com/gp/movers-and-shakers',
  'https://www.amazon.com/gp/movers-and-shakers/home-garden',
  'https://www.amazon.com/gp/movers-and-shakers/kitchen',
  'https://www.amazon.com/gp/movers-and-shakers/beauty',
  'https://www.amazon.com/gp/movers-and-shakers/pet-supplies',
  'https://www.amazon.com/gp/movers-and-shakers/toys-and-games',
  'https://www.amazon.com/gp/movers-and-shakers/electronics',
  'https://www.amazon.com/gp/movers-and-shakers/hpc',
  'https://www.amazon.com/gp/movers-and-shakers/sporting-goods',
  'https://www.amazon.com/gp/movers-and-shakers/office-products',
  'https://www.amazon.com/gp/movers-and-shakers/automotive',
  'https://www.amazon.com/gp/movers-and-shakers/baby-products',
  'https://www.amazon.com/gp/movers-and-shakers/hi',
  'https://www.amazon.com/gp/movers-and-shakers/lawn-garden',
  'https://www.amazon.com/gp/movers-and-shakers/arts-crafts',
  'https://www.amazon.com/gp/movers-and-shakers/grocery',
  'https://www.amazon.com/gp/new-releases/home-garden',
  'https://www.amazon.com/gp/new-releases/kitchen',
  'https://www.amazon.com/gp/new-releases/beauty',
  'https://www.amazon.com/gp/new-releases/pet-supplies',
  'https://www.amazon.com/gp/new-releases/hpc',
  'https://www.amazon.com/gp/new-releases/sporting-goods',
  'https://www.amazon.com/gp/new-releases/baby-products',
  'https://www.amazon.com/gp/new-releases/office-products',
  'https://www.amazon.com/gp/new-releases/automotive',
  'https://www.amazon.com/gp/new-releases/hi',
  'https://www.amazon.com/gp/most-wished-for/home-garden',
  'https://www.amazon.com/gp/most-wished-for/kitchen',
  'https://www.amazon.com/gp/most-wished-for/beauty',
  'https://www.amazon.com/gp/most-wished-for/toys-and-games',
  'https://www.amazon.com/gp/bestsellers/home-garden',
  'https://www.amazon.com/gp/bestsellers/kitchen',
  'https://www.amazon.com/gp/bestsellers/beauty',
  'https://www.amazon.com/gp/bestsellers/pet-supplies',
  'https://www.amazon.com/gp/bestsellers/toys-and-games',
  'https://www.amazon.com/gp/bestsellers/electronics',
  'https://www.amazon.com/gp/bestsellers/hpc',
  'https://www.amazon.com/gp/bestsellers/sporting-goods',
  'https://www.amazon.com/gp/bestsellers/office-products',
  'https://www.amazon.com/gp/bestsellers/baby-products',
  'https://www.amazon.com/gp/bestsellers/automotive',
  'https://www.amazon.com/gp/bestsellers/hi',
  'https://www.amazon.com/gp/bestsellers/lawn-garden',
  'https://www.amazon.com/gp/bestsellers/industrial',
  'https://www.amazon.com/gp/bestsellers/arts-crafts',
  'https://www.amazon.com/gp/bestsellers/wireless',
  'https://www.amazon.co.uk/gp/movers-and-shakers',
  'https://www.amazon.co.uk/gp/bestsellers/kitchen',
  'https://www.amazon.co.uk/gp/bestsellers/beauty',
  'https://www.amazon.co.uk/gp/bestsellers/pet-supplies',
  'https://www.amazon.de/gp/movers-and-shakers',
  'https://www.amazon.de/gp/bestsellers/kitchen',
  'https://www.amazon.de/gp/bestsellers/beauty',
  'https://www.amazon.ca/gp/movers-and-shakers',
  'https://www.amazon.ca/gp/bestsellers/kitchen',
  'https://www.amazon.ca/gp/bestsellers/home-garden',
  'https://www.amazon.ae/gp/movers-and-shakers',
  'https://www.amazon.ae/gp/bestsellers/electronics',
  'https://www.amazon.com/gp/goldbox',
  'https://www.amazon.co.uk/gp/goldbox',
  'https://www.amazon.de/gp/goldbox',
  'https://www.amazon.fr/gp/movers-and-shakers',
  'https://www.amazon.fr/gp/bestsellers/kitchen',
  'https://www.amazon.it/gp/movers-and-shakers',
  'https://www.amazon.it/gp/bestsellers/home',
  'https://www.amazon.es/gp/movers-and-shakers',
  'https://www.amazon.es/gp/bestsellers/kitchen',
  'https://www.amazon.co.jp/gp/movers-and-shakers',
  'https://www.amazon.com.mx/gp/movers-and-shakers',
  'https://www.amazon.in/gp/movers-and-shakers',
  'https://www.amazon.com.au/gp/movers-and-shakers',
  'https://www.amazon.com/gp/new-releases/toys-and-games',
  'https://www.amazon.com/gp/new-releases/electronics',
  'https://www.amazon.com/gp/new-releases/lawn-garden',
  'https://www.amazon.com/gp/new-releases/arts-crafts',
  'https://www.amazon.com/gp/most-wished-for/pet-supplies',
  'https://www.amazon.com/gp/most-wished-for/hpc',
  'https://www.amazon.com/gp/most-wished-for/sporting-goods',
  'https://www.amazon.com/gp/most-wished-for/baby-products',
];
function shuffle(arr) {
  const copy = [...arr];
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

function hashString(str) {
  let h = 0;
  const s = String(str || '');
  for (let i = 0; i < s.length; i++) h = ((h * 31) + s.charCodeAt(i)) >>> 0;
  return h;
}

/** Order used only while the shared list is away: each worker starts at another eighth of the pages. */
function ownSeedOrder(arr, workerId) {
  const bucket = hashString(workerId) % 8;
  const primary = arr.filter((_, i) => i % 8 === bucket);
  const rest = arr.filter((_, i) => i % 8 !== bucket);
  return [...shuffle(primary), ...shuffle(rest)];
}

function makeWorkerId(cfg) {
  const custom = String(cfg?.workerName || '').trim().replace(/[^a-zA-Z0-9._-]/g, '-').slice(0, 32);
  if (custom) {
    const normalized = /^rv2-/i.test(custom) ? custom.slice(4) : custom;
    return `rv2-${normalized.slice(0, 28)}`;
  }
  const host = String(os.hostname() || 'pc').replace(/[^a-zA-Z0-9._-]/g, '').slice(0, 18);
  let user = '';
  try { user = String(os.userInfo().username || '').replace(/[^a-zA-Z0-9._-]/g, '').slice(0, 9); } catch { /* ignore */ }
  const suffix = user || 'pc';
  return `rv2-${host}-${suffix}`;
}

function loadState(cfg) {
  try {
    if (fs.existsSync(STATE_PATH)) {
      const raw = JSON.parse(fs.readFileSync(STATE_PATH, 'utf8'));
      if (raw && typeof raw === 'object') {
        if (cfg?.workerName) raw.workerId = makeWorkerId(cfg);
        if (!raw.runId) raw.runId = `r-${Date.now().toString(36)}`;
        if (raw.captchaCount === undefined) raw.captchaCount = 0;
        if (raw.paused === undefined) raw.paused = false;
        if (raw.adminPauseUntil === undefined) raw.adminPauseUntil = 0;
        if (raw.adminControls === undefined) raw.adminControls = {};
        if (raw.lastError === undefined) raw.lastError = '';
        if (raw.lastHeartbeatAt === undefined) raw.lastHeartbeatAt = 0;
        if (raw.detailVisited === undefined || !raw.detailVisited || typeof raw.detailVisited !== 'object' || Array.isArray(raw.detailVisited)) raw.detailVisited = {};
        if (raw.detailAttempted === undefined || !raw.detailAttempted || typeof raw.detailAttempted !== 'object' || Array.isArray(raw.detailAttempted)) raw.detailAttempted = {};
        if (raw.detailCategoryFallbacks === undefined || !raw.detailCategoryFallbacks || typeof raw.detailCategoryFallbacks !== 'object' || Array.isArray(raw.detailCategoryFallbacks)) raw.detailCategoryFallbacks = {};
        if (!Array.isArray(raw.basicQueue)) raw.basicQueue = [];
        raw.outbox = normalizeOutbox(raw.outbox);
        raw.basicQueue = raw.basicQueue.filter((value) => /^[A-Z]{2}:[A-Z0-9]{10}$/.test(String(value || ''))).slice(0, 2500);
        if (Array.isArray(raw.discoveryQueue)) raw.discoveryQueue = raw.discoveryQueue.filter((url) => {
          try { return !new URL(url).searchParams.has('k'); } catch { return false; }
        });
        return raw;
      }
    }
  } catch { /* ignore */ }
  const workerId = makeWorkerId(cfg);
  return {
    workerId,
    ua: USER_AGENT,
    cookies: {},
    blockStreak: 0,
    lastBlockAt: 0,
    assignedRole: '',
    lastRoleCheckAt: 0,
    specialistCooldownUntil: 0,
    dailyStatsDay: new Date().toISOString().slice(0, 10),
    dailyStockProbes: 0,
    dailyOffersAjax: 0,
    dailyReviews: 0,
    queue: [],
    discoveryQueue: ownSeedOrder(CATEGORY_SEEDS, workerId),
    visited: {},
    detailVisited: {},
    detailAttempted: {},
    detailCategoryFallbacks: {},
    basicQueue: [],
    visitedUrls: {},
    seenNodes: {},
    tickCount: 0,
    collectedCount: 0,
    backoffUntil: 0,
    captchaCount: 0,
    paused: false,
    adminPauseUntil: 0,
    adminControls: {},
    runId: `r-${Date.now().toString(36)}`,
    lastError: '',
    lastHeartbeatAt: 0,
  };
}

function saveState(st) {
  try {
    const tmpPath = `${STATE_PATH}.tmp`;
    fs.writeFileSync(tmpPath, JSON.stringify(st), 'utf8');
    fs.renameSync(tmpPath, STATE_PATH);
  } catch { /* ignore */ }
}

function marketFromHost(host) {
  const h = String(host || '').toLowerCase();
  if (h.endsWith('amazon.co.uk')) return 'UK';
  if (h.endsWith('amazon.de')) return 'DE';
  if (h.endsWith('amazon.ca')) return 'CA';
  if (h.endsWith('amazon.ae')) return 'AE';
  if (h.endsWith('amazon.fr')) return 'FR';
  if (h.endsWith('amazon.it')) return 'IT';
  if (h.endsWith('amazon.es')) return 'ES';
  if (h.endsWith('amazon.co.jp')) return 'JP';
  if (h.endsWith('amazon.com.mx')) return 'MX';
  if (h.endsWith('amazon.in')) return 'IN';
  if (h.endsWith('amazon.com.au')) return 'AU';
  return 'US';
}

function hostForMarket(mkt) {
  switch (String(mkt || 'US').toUpperCase()) {
    case 'UK': return 'www.amazon.co.uk';
    case 'DE': return 'www.amazon.de';
    case 'CA': return 'www.amazon.ca';
    case 'AE': return 'www.amazon.ae';
    case 'FR': return 'www.amazon.fr';
    case 'IT': return 'www.amazon.it';
    case 'ES': return 'www.amazon.es';
    case 'JP': return 'www.amazon.co.jp';
    case 'MX': return 'www.amazon.com.mx';
    case 'IN': return 'www.amazon.in';
    case 'AU': return 'www.amazon.com.au';
    default: return 'www.amazon.com';
  }
}

function parseBuyBox(html) {
  const sellerIdM = /id="sellerProfileTriggerId"[^>]*href="[^"]*seller=([A-Z0-9]{10,16})/i.exec(html)
    || /"merchantId"\s*:\s*"([A-Z0-9]{10,16})"/i.exec(html);
  const sellerNameM = /id="sellerProfileTriggerId"[^>]*>([\s\S]{1,80}?)<\/a>/i.exec(html)
    || /offer-display-feature-name="desktop-merchant-info"[\s\S]{0,400}?<span[^>]*class="[^"]*offer-display-feature-text-message[^"]*"[^>]*>([\s\S]{1,80}?)<\/span>/i.exec(html)
    || /tabular-buybox-text[^>]*tabular-attribute-name="Sold by"[\s\S]{0,300}?<span[^>]*>([\s\S]{1,80}?)<\/span>/i.exec(html)
    || /offer-display-feature-name="desktop-merchant-info"[\s\S]{0,600}?<a[^>]*>([\s\S]{1,80}?)<\/a>/i.exec(html)
    || /Sold by[\s\S]{0,80}?<a[^>]*>([\s\S]{1,80}?)<\/a>/i.exec(html)
    || /id="merchant-info"[^>]*>([\s\S]{0,250}?)<\/div>/i.exec(html);
  let buyBoxSeller = stripHtml(sellerNameM?.[1] || '')
    .replace(/^Sold by\s+/i, '')
    .replace(/\s*and Fulfilled by Amazon.*$/i, '')
    .replace(/\s*Ships from.*$/i, '')
    .trim()
    .slice(0, 80);
  if (!buyBoxSeller && /ships from and sold by amazon/i.test(html)) buyBoxSeller = 'Amazon';
  const buyBoxSellerId = sellerIdM ? sellerIdM[1].toUpperCase() : '';
  return { buyBoxSeller, buyBoxSellerId };
}

function parseRatingBreakdown(html) {
  const out = {};
  const re = /(\d)\s+(?:stars?\s+represents?|Sterne?\s+machen|ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â©toiles?\s+reprÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â©sentent|estrellas?\s+representan|stelle?\s+rappresentano)\s+(\d{1,3})\s*%/gi;
  let m;
  while ((m = re.exec(html))) {
    const star = m[1];
    const pct = Math.min(100, Math.max(0, Number.parseInt(m[2], 10) || 0));
    if (star >= '1' && star <= '5' && out[star] === undefined) out[star] = pct;
  }
  if (Object.keys(out).length === 0) {
    const histBlock = (/id="histogramTable"[\s\S]{0,3500}?<\/table>/i.exec(html) || [])[0] || '';
    const rowRe = /(\d)\s+star[\s\S]{0,400}?(\d{1,3})\s*%/gi;
    while ((m = rowRe.exec(histBlock))) {
      const star = m[1];
      const pct = Math.min(100, Math.max(0, Number.parseInt(m[2], 10) || 0));
      if (star >= '1' && star <= '5' && out[star] === undefined) out[star] = pct;
    }
  }
  return Object.keys(out).length > 0 ? out : null;
}

function extractRanksFromText(text) {
  const ranks = [];
  const re = /(?:#|Nr\.?\s*|n[°º.]\s*)([\d,.]+)\s+(?:in|en|nel|dans)\s+([^(\n#]{2,70}?)(?=\s*(?:\(|#|Nr\.|n[°º.]|ASIN\b|Customer\b|Date\b|Manufacturer\b|$))/gi;
  let m;
  while ((m = re.exec(text)) && ranks.length < 4) {
    const r = Number.parseInt(m[1].replace(/[^\d]/g, ''), 10) || 0;
    const c = m[2].replace(/\s*\(See Top.*$/i, '').replace(/&#34;|&quot;/g, '"').replace(/\)+$/, '').trim().slice(0, 80);
    if (r > 0 && r < 50_000_000 && c && !ranks.some((x) => x.category === c)) {
      ranks.push({ rank: r, category: c });
    }
  }
  return ranks;
}

function parseBsrRanksFromBlock(blockHtml) {
  const ranks = [];
  const liRe = /<li\b[^>]*>([\s\S]{0,1200}?)<\/li>/gi;
  let lm;
  while ((lm = liRe.exec(String(blockHtml || ''))) && ranks.length < 4) {
    const text = cleanBsrHtml(lm[1]);
    const rm = /(?:#|Nr\.?\s*|n[°º.]\s*)([\d,.]+)\s+(?:in|en|nel|dans)\s+([^(\n#]{2,80}?)(?=\s*(?:\(|$))/i.exec(text);
    if (!rm) continue;
    const rank = Number.parseInt(rm[1].replace(/[^\d]/g, ''), 10) || 0;
    const category = rm[2].replace(/\s*\(See Top.*$/i, '').replace(/&#34;|&quot;/g, '"').replace(/\)+$/, '').trim().slice(0, 80);
    if (rank > 0 && rank < 50_000_000 && category && !ranks.some((x) => x.category === category)) {
      ranks.push({ rank, category });
    }
  }
  return ranks.length > 0 ? ranks : extractRanksFromText(cleanBsrHtml(blockHtml));
}

function cleanBsrHtml(raw) {
  return stripHtml(
    String(raw || '')
      .replace(/&#0*35;|&num;/gi, '#')
      .replace(/&lrm;|&rlm;|&nbsp;/gi, ' ')
  );
}

function parseSubBsr(html) {
  const labelRe = /Best Sellers Rank|Bestseller-Rang|Classement des meilleures ventes|Classifica Bestseller|Clasificaci[o\u00f3]n en los m[a\u00e1]s vendidos|\u58f2\u308c\u7b4b\u30e9\u30f3\u30ad\u30f3\u30b0/gi;
  let m;
  let guard = 0;
  let ranks = [];
  while ((m = labelRe.exec(html)) && guard < 12) {
    guard += 1;
    const afterLabel = html.slice(m.index, m.index + 9000);
    const tdM = /<\/th>\s*<td[^>]*>([\s\S]{0,4000}?)<\/td>/i.exec(afterLabel.slice(0, 1200));
    const got = parseBsrRanksFromBlock(tdM ? tdM[1] : afterLabel);
    if (got.length > 0) { ranks = got; break; }
  }
  if (ranks.length === 0) {
    const di = html.search(/Product information|Product details|prodDetails|detailBullets|productDetails/i);
    if (di >= 0) ranks = extractRanksFromText(cleanBsrHtml(html.slice(di, di + 60000)));
  }
  return {
    bsr: ranks[0]?.rank || 0,
    bsrCategory: ranks[0]?.category || '',
    subBsr: ranks[1]?.rank || 0,
    subCategory: ranks[1]?.category || '',
  };
}

function parseBadges(html) {
  const badges = [];
  if (/Amazon's\s*Choice|ac-badge-rectangle/i.test(html)) badges.push("Amazon's Choice");
  if (/p13n-best-seller-badge|#1\s+Best\s+Seller/i.test(html)) badges.push('Best Seller');
  if (/Small\s+Business\s+badge|small-business-badge/i.test(html)) badges.push('Small Business');
  if (/Climate\s+Pledge\s+Friendly/i.test(html)) badges.push('Climate Pledge');
  return badges;
}

function parsePromoFields(html, price = 0) {
  const couponM = /(?:Save|Apply)\s+(\d{1,2})%\s+(?:with\s+)?coupon|id="couponText[^"]*"[^>]*>[\s\S]{0,80}?(\d{1,2})%/i.exec(html);
  let couponPct = couponM ? (Number.parseInt(couponM[1] || couponM[2], 10) || 0) : 0;
  if (!couponPct && price > 0) {
    const dollarM = /(?:Save|Apply)\s+\$(\d+(?:\.\d{1,2})?)\s+(?:with\s+)?coupon|id="couponText[^"]*"[^>]*>[\s\S]{0,80}?\$(\d+(?:\.\d{1,2})?)/i.exec(html);
    const dOff = dollarM ? Number.parseFloat(dollarM[1] || dollarM[2]) : 0;
    if (dOff > 0 && dOff < price) couponPct = Math.min(90, Math.max(1, Math.round((dOff / price) * 100)));
  }
  const hasDeal = />\s*(?:Limited\s+time\s+deal|Lightning\s+Deal|Deal\s+of\s+the\s+Day|Black\s+Friday\s+Deal|Prime\s+Big\s+Deal)\s*</i.test(html);
  const snsM = /Subscribe\s*(?:&amp;|&)\s*Save[\s\S]{0,160}?(\d{1,2})%/i.exec(html);
  const snsPct = snsM ? (Number.parseInt(snsM[1], 10) || 0) : 0;
  return { couponPct, hasDeal, snsPct };
}

function parseDimensionsAndIds(html) {
  const dimM = /(?:Product\s+Dimensions|Package\s+Dimensions|Item\s+Dimensions)[\s\S]{0,220}?>\s*([\d.]+(?:&#34;|&quot;|["\u201d])?[LWDH]?\s*[x\u00d7]\s*[\d.]+(?:&#34;|&quot;|["\u201d])?[LWDH]?(?:\s*[x\u00d7]\s*[\d.]+(?:&#34;|&quot;|["\u201d])?[LWDH]?)?\s*(?:inches|in|cm|mm)?)(?:\s*;[^<]{0,40})?\s*</i.exec(html);
  let dimensions = dimM ? stripHtml(dimM[1]).replace(/&#34;|&quot;/g, '"').trim().slice(0, 60) : '';
  if (!dimensions) {
    const dimFallback = /(?:Product|Package|Item|Assembled\s+Product)\s+Dimensions[\s\S]{0,350}?>\s*([\d.]+[^<]{2,45}?(?:inches|in|cm|mm|"))\s*</i.exec(html);
    if (dimFallback) dimensions = stripHtml(dimFallback[1]).replace(/&#34;|&quot;/g, '"').trim().slice(0, 60);
  }
  const modelM = /(?:Item\s+model\s+number|Model\s+Number)[\s\S]{0,140}?>\s*([A-Za-z0-9][A-Za-z0-9 \-_.\/]{0,38}[A-Za-z0-9])\s*</i.exec(html);
  const modelNumber = modelM ? stripHtml(modelM[1]).slice(0, 40) : '';
  const upcM = /\b(?:UPC|EAN|GTIN|Global\s+Trade\s+Identification\s+Number)\b[\s\S]{0,140}?>\s*(\d{8,14})\s*</i.exec(html);
  const upcEan = upcM ? upcM[1] : '';
  return { dimensions, modelNumber, upcEan };
}

function parseListingMedia(html) {
  const bulletsBlock = (/id="feature-bullets"[\s\S]{0,5000}?<\/div>/i.exec(html) || [])[0]
    || (/id="productFactsDesktopExpander"[\s\S]{0,6000}?<\/ul>/i.exec(html) || [])[0]
    || '';
  const bulletCount = (bulletsBlock.match(/<li[^>]*>/gi) || []).length;
  const imgMatches = html.match(/"hiRes"\s*:\s*"https:\/\/[^"]+"/gi) || [];
  const imageCount = imgMatches.length > 0
    ? new Set(imgMatches).size
    : (html.match(/class="[^"]*imageThumbnail[^"]*"/gi) || []).length;
  const hasVideo = /"videoCount"\s*:\s*[1-9]|"videos"\s*:\s*\[\s*\{|"isVideo"\s*:\s*true|data-video-url="https:/i.test(html);
  return { bulletCount, imageCount, hasVideo };
}

function parseChildAsins(html, selfAsin) {
  const matches = html.match(/data-defaultasin="([A-Z0-9]{10})"/gi) || [];
  const jsonMatches = html.match(/"asin"\s*:\s*"([A-Z0-9]{10})"/gi) || [];
  const all = [...matches.map((x) => x.slice(-11, -1)), ...jsonMatches.map((x) => x.slice(-11, -1))]
    .map((a) => a.toUpperCase())
    .filter((a) => a !== selfAsin);
  return [...new Set(all)].slice(0, 20);
}

const stripHtml = (s) => String(s || '').replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/\s+/g, ' ').trim();
function parseBoughtCount(text) {
  const raw = String(text || '');
  const spBlock = /id="social-proofing-faceout-title-tk_bought"[\s\S]{0,400}?<\/div>/i.exec(raw)?.[0]
    || /id="social-proofing-faceout-title-tk_bought"[\s\S]{0,400}/i.exec(raw)?.[0]
    || '';
  const candidates = spBlock ? [stripHtml(spBlock), stripHtml(raw)] : [raw, stripHtml(raw)];
  for (const src of candidates) {
    const m = /(\d+(?:\.\d+)?)\s*([kKmM])?\+?\s+bought\s+in\s+past\s+month/i.exec(src);
    if (!m) continue;
    const n = Number.parseFloat(m[1]) || 0;
    const mul = m[2] ? (m[2].toLowerCase() === 'm' ? 1_000_000 : 1_000) : 1;
    return Math.round(n * mul);
  }
  return null;
}

function parseBulletTexts(html) {
  const block = (/id="feature-bullets"[\s\S]{0,6000}?<\/ul>/i.exec(html) || [])[0]
    || (/id="productFactsDesktopExpander"[\s\S]{0,6000}?<\/ul>/i.exec(html) || [])[0]
    || '';
  if (!block) return [];
  const items = [...block.matchAll(/<li[^>]*>[\s\S]{0,60}?<span[^>]*class="[^"]*a-list-item[^"]*"[^>]*>([\s\S]*?)<\/span>[\s\S]{0,40}?<\/li>/gi)];
  return items
    .map((m) => stripHtml(m[1]).replace(/&#34;|&quot;/g, '"').slice(0, 220))
    .filter((t) => t.length >= 8 && !/^make sure this fits/i.test(t))
    .slice(0, 5);
}

function parseShippingAndPrime(html) {
  const shipM = /id="(?:mir-layout-DELIVERY_BLOCK|deliveryBlockMessage)"[\s\S]{0,1500}/i.exec(html);
  const shipTxt = stripHtml(shipM?.[0] || '');
  const isPrime = /a-icon-prime|"isPrime"\s*:\s*true|"isPrimeEligible"\s*:\s*true|aria-label="Amazon Prime"|prime-badge/i.test(html)
    || /Prime\s+members|Free\s+delivery[\s\S]{0,80}?Prime/i.test(shipTxt);
  const free = /FREE\s+(?:delivery|shipping|returns)/i.test(shipTxt);
  let shippingInfo = '';
  if (isPrime && free) shippingInfo = 'Prime Free Delivery';
  else if (isPrime) shippingInfo = 'Prime';
  else if (free) shippingInfo = 'Free Delivery';
  return { isPrime, shippingInfo };
}

function parsePriceRange(html) {
  const matches = [...html.matchAll(/"priceAmount"\s*:\s*(\d+(?:\.\d{1,2})?)/gi)];
  const vals = matches
    .map((m) => Number.parseFloat(m[1]))
    .filter((n) => Number.isFinite(n) && n > 0 && n < 20000);
  if (vals.length < 2) return null;
  const min = Math.min(...vals);
  const max = Math.max(...vals);
  return max > min ? { min, max } : null;
}

function parseItemHighlights(html) {
  const block = (/id="productOverview_feature_div"[\s\S]{0,5000}?<\/table>/i.exec(html) || [])[0] || '';
  if (!block) return [];
  const rows = [...block.matchAll(/<tr[^>]*>([\s\S]*?)<\/tr>/gi)];
  const out = [];
  for (const r of rows) {
    const tds = [...r[1].matchAll(/<td[^>]*>([\s\S]*?)<\/td>/gi)].map((x) => stripHtml(x[1]));
    if (tds.length >= 2 && tds[0] && tds[1]) {
      out.push(`${tds[0]}: ${tds[1]}`.replace(/&#34;|&quot;/g, '"').slice(0, 80));
    }
    if (out.length >= 5) break;
  }
  return out;
}

function parseAvailability(html) {
  const blockA = stripHtml((/id="availability"[\s\S]{0,2000}/i.exec(html) || [])[0] || '');
  const blockB = stripHtml((/id="availabilityInsideBuyBox_feature_div"[\s\S]{0,2000}/i.exec(html) || [])[0] || '');
  const block = `${blockA} ${blockB}`.trim();
  const hay = block || html.slice(0, 120000);
  const lowM = /Only\s+(\d+)\s+left\s+in\s+stock|Nur\s+noch\s+(\d+)\s+auf\s+Lager|Il\s+ne\s+reste\s+plus\s+que\s+(\d+)|Solo\s+queda\(n\)\s+(\d+)|Disponibilit[ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â a]:\s*solo\s+(\d+)|ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â®ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¹ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â£ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â (\d+)ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â§ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¹/i.exec(hay);
  if (lowM) {
    const qty = Number.parseInt(lowM[1] || lowM[2] || lowM[3] || lowM[4] || lowM[5] || lowM[6], 10) || null;
    return { stockStatus: 'low_stock', stockQty: qty };
  }
  if (/Currently\s+unavailable|Out\s+of\s+stock|Temporarily\s+out\s+of\s+stock|Derzeit\s+nicht\s+verf[ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¼u]gbar|Actuellement\s+indisponible|No\s+disponible|Attualmente\s+non\s+disponibile|ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â§ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚ÂÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¾ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¥ÃƒÆ’Ã¢â‚¬Â¦ÃƒÂ¢Ã¢â€šÂ¬Ã…â€œÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¨ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¥ÃƒÆ’Ã¢â‚¬Â¦ÃƒÂ¢Ã¢â€šÂ¬Ã…â€œÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¨ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¥ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚ÂºÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â«ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¥ÃƒÆ’Ã¢â‚¬Â¹ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â£ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Â¦ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢/i.test(block)) {
    return { stockStatus: 'out_of_stock', stockQty: 0 };
  }
  if (/Pre-?order|This\s+item\s+will\s+be\s+released/i.test(block)) {
    return { stockStatus: 'preorder', stockQty: null };
  }
  if (/In\s+Stock|Usually\s+ships\s+within|Auf\s+Lager|En\s+stock|Disponibilit[ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â a]\s+immediata|ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¥ÃƒÆ’Ã¢â‚¬Â¦ÃƒÂ¢Ã¢â€šÂ¬Ã…â€œÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¨ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¥ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚ÂºÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â«ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â£ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚ÂÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â£ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â /i.test(block)) {
    return { stockStatus: 'in_stock', stockQty: null };
  }
  return { stockStatus: '', stockQty: null };
}
const parseNum = (s) => {
  const m = String(s || '').replace(/[^\d.,]/g, '').match(/(\d[\d,]*)(?:\.(\d{1,2}))?/);
  return m ? (Number.parseFloat(`${m[1].replace(/,/g, '')}.${m[2] || '0'}`) || 0) : 0;
};

function storeCookies(state, host, res) {
  state.cookies = state.cookies || {};
  const jar = state.cookies[host] || {};
  const rawList = typeof res.headers.getSetCookie === 'function'
    ? res.headers.getSetCookie()
    : (res.headers.get('set-cookie') ? [res.headers.get('set-cookie')] : []);
  for (const item of rawList) {
    const pair = String(item || '').split(';')[0].trim();
    const eq = pair.indexOf('=');
    if (eq > 0) {
      const name = pair.slice(0, eq).trim();
      const val = pair.slice(eq + 1).trim();
      if (val && val !== '-' && val !== '""') jar[name] = val;
    }
  }
  state.cookies[host] = jar;
}

function cookieHeader(state, host) {
  const jar = state.cookies?.[host];
  if (!jar || typeof jar !== 'object') return '';
  return Object.entries(jar).map(([k, v]) => `${k}=${v}`).join('; ');
}

/**
 * Prices and stock depend on where the parcel goes. Each shop gets a postcode of its own country, in the form that shop takes.
 * Australia asks for a postcode with its city, the Emirates and Saudi Arabia for a city.
 */
const POSTCODES = {
  US: { form: /^\d{5}$/, pool: '10001,90001,60601,77001,33101,75201,98101,30301,85001,19102,80202,02108' },
  UK: { form: /^[A-Z]{1,2}\d[A-Z\d]? ?\d[A-Z]{2}$/, pool: 'SW1A 1AA,M1 1AE,B1 1BB,LS1 4DY,G2 1DU,BS1 4DJ' },
  DE: { form: /^\d{5}$/, pool: '10115,80331,20095' },
  FR: { form: /^\d{5}$/, pool: '75001,69001,13001' },
  IT: { form: /^\d{5}$/, pool: '00118,20121,80121' },
  ES: { form: /^\d{5}$/, pool: '28001,08001,41001' },
  CA: { form: /^[A-Z]\d[A-Z] ?\d[A-Z]\d$/, pool: 'M5V 2T6,V6B 1A1,H3B 1A7' },
  MX: { form: /^\d{5}$/, pool: '06600,64000,44100' },
  JP: { form: /^\d{3}-?\d{4}$/, pool: '100-0001,530-0001,460-0002' },
  IN: { form: /^\d{6}$/, pool: '110001,400001,560001' },
  AU: { form: /^\d{4} [A-Z][A-Z .'-]{2,30}$/, pool: '2000 SYDNEY,3000 MELBOURNE,4000 BRISBANE' },
  AE: { form: /^[A-Z][A-Z .'-]{2,30}$/, pool: 'DUBAI,ABU DHABI,SHARJAH' },
  SA: { form: /^[A-Z][A-Z .'-]{2,30}$/, pool: 'RIYADH,JEDDAH,DAMMAM' },
};
const ADDRESS_RETRY_MS = 10 * 60_000; // a shop that does not take the address is not asked again before every page

/** The place in the words of that shop's own address window. */
function placeFields(market, place) {
  if (market === 'AU') return { locationType: 'POSTAL_CODE_WITH_CITY', zipCode: place.slice(0, 4), city: place.slice(5) };
  if (market === 'AE' || market === 'SA') {
    const city = place.toLowerCase().replace(/(^|[ -])[a-z]/g, (c) => c.toUpperCase());
    return { locationType: 'CITY', city, cityName: city };
  }
  return { locationType: 'LOCATION_INPUT', zipCode: place };
}

function pickDeliveryZip(state, host) {
  const market = marketFromHost(host);
  const { form, pool } = POSTCODES[market];
  const fits = (list) => (Array.isArray(list) ? list : []).map((z) => String(z || '').trim().toUpperCase()).filter((z) => form.test(z));
  const own = fits(state?.adminControls?.zipPool);
  const env = market === 'US' ? fits(String(process.env.US_ZIP_POOL || '').split(',')) : [];
  const from = own.length ? own : env.length ? env : pool.split(',');
  state.deliveryZip = state.deliveryZip && typeof state.deliveryZip === 'object' ? state.deliveryZip : {};
  const existing = String(state.deliveryZip[host] || '');
  if (form.test(existing)) return existing;
  const chosen = from[Math.floor(Math.random() * from.length)];
  state.deliveryZip[host] = chosen;
  return chosen;
}

const wantsAddress = (state, host, now = Date.now()) =>
  Boolean(POSTCODES[marketFromHost(host)]) && !state.deliveryZipSet?.[host] && now - Number(state.deliveryZipTried?.[host] || 0) >= ADDRESS_RETRY_MS;

/** For the admin: the postcode the shop took, or '' when it took none. */
function deliveryOf(state, market = ASSIGNED_MARKET) {
  const host = hostForMarket(market);
  return { market, zip: state.deliveryZipSet?.[host] ? String(state.deliveryZip?.[host] || '') : '', asks: Boolean(POSTCODES[market]), tried: Boolean(state.deliveryZipTried?.[host]) };
}

async function ensureDeliveryAddress(state, host, warmupHtml = '') {
  if (!/(?:^|\.)amazon\.[a-z.]{2,6}$/i.test(String(host || ''))) return false;
  state.deliveryZipSet = state.deliveryZipSet && typeof state.deliveryZipSet === 'object' ? state.deliveryZipSet : {};
  if (state.deliveryZipSet[host]) return true;
  if (!wantsAddress(state, host)) return false;
  (state.deliveryZipTried ||= {})[host] = Date.now();
  const zip = pickDeliveryZip(state, host);
  const csrf = /name="anti-csrftoken-a2z"\s+value="([^"]+)"/i.exec(warmupHtml)?.[1]
    || /"anti-csrftoken-a2z"\s*:\s*"([^"]+)"/i.exec(warmupHtml)?.[1]
    || /id="glowValidationToken"[^>]*value="([^"]+)"/i.exec(warmupHtml)?.[1]
    || '';
  const body = new URLSearchParams({
    ...placeFields(marketFromHost(host), zip),
    deviceType: 'web',
    storeContext: 'generic',
    pageType: 'Gateway',
    actionSource: 'glow',
  });
  const ctrl = new AbortController();
  const t = setTimeout(() => ctrl.abort(), 15_000);
  try {
    const res = await fetch(`https://${host}/portal-migration/hz/glow/address-change?actionSource=glow`, {
      method: 'POST',
      headers: {
        'User-Agent': USER_AGENT,
        'Content-Type': 'application/x-www-form-urlencoded',
        'Accept': 'text/html,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.9',
        'Origin': `https://${host}`,
        'Referer': `https://${host}/`,
        'X-Requested-With': 'XMLHttpRequest',
        ...(cookieHeader(state, host) ? { 'Cookie': cookieHeader(state, host) } : {}),
        ...(csrf ? { 'anti-csrftoken-a2z': csrf } : {}),
      },
      body: body.toString(),
      signal: ctrl.signal,
    });
    storeCookies(state, host, res);
    const text = await res.text();
    const ok = res.ok && /"isValidAddress"\s*:\s*1|"isAddressUpdated"\s*:\s*1/i.test(text);
    if (ok) {
      state.deliveryZipSet[host] = Date.now();
      logLine(`ADDRESS_SET host=${host} zip=${zip}`);
    }
    return ok;
  } catch {
    return false;
  } finally {
    clearTimeout(t);
  }
}

async function fetchAmazon(url, state) {
  const u = new URL(url);
  const host = u.hostname;
  state.ua = USER_AGENT; // an older saved state may still hold another one
  const ctrl = new AbortController();
  const t = setTimeout(() => ctrl.abort(), 14000);
  try {
    const headers = {
      'User-Agent': state.ua,
      'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
      'Accept-Language': 'en-US,en;q=0.9',
      'Referer': `https://${host}/`,
      'Sec-Ch-Ua': '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
      'Sec-Ch-Ua-Mobile': '?0',
      'Sec-Ch-Ua-Platform': '"Windows"',
      'Sec-Fetch-Dest': 'document',
      'Sec-Fetch-Mode': 'navigate',
      'Sec-Fetch-Site': 'same-origin',
      'Upgrade-Insecure-Requests': '1',
    };
    const ck = cookieHeader(state, host);
    if (ck) headers['Cookie'] = ck;

    const res = await fetch(url, { headers, signal: ctrl.signal });
    storeCookies(state, host, res);

    if (res.status === 429 || res.status === 503) return { blocked: true, status: res.status, html: '' };
    if (!res.ok) return { blocked: false, status: res.status, html: '' };
    const html = await res.text();
    if (!html || /validateCaptcha|Type the characters you see|sorry, we just need to make sure you're not a robot/i.test(html)) {
      state.captchaCount = Number(state.captchaCount || 0) + 1;
      state.lastError = `captcha:${host}`;
      return { blocked: true, status: 'captcha', html: '' };
    }
    return { blocked: false, status: res.status, html };
  } catch (err) {
    return { blocked: false, status: err?.name || 'err', html: '' };
  } finally {
    clearTimeout(t);
  }
}

function parseMainPrice(html) {
  // Prefer actual DOM containers (never JSON script strings like {"dtu":"corePriceDisplay_desktop_feature_div"})
  const containers = [
    /id="corePriceDisplay_desktop_feature_div"[\s\S]{0,6000}/i.exec(html)?.[0],
    /id="corePrice_desktop"[\s\S]{0,5000}/i.exec(html)?.[0],
    /id="apex_desktop"[\s\S]{0,5000}/i.exec(html)?.[0],
    /id="desktop_buybox"[\s\S]{0,5000}/i.exec(html)?.[0],
    /id="olpLinkWidget_feature_div"[\s\S]{0,2500}/i.exec(html)?.[0],
  ].filter(Boolean);

  for (const box of containers) {
    // 1. Best: a-price-whole + a-price-fraction (preserves decimal point even when a-offscreen drops it!)
    const wf = /class="a-price-whole"[^>]*>\s*([\d,]+)[\s\S]{0,160}?class="a-price-fraction"[^>]*>\s*(\d{2})/i.exec(box);
    if (wf) {
      const val = Number.parseFloat(`${wf[1].replace(/,/g, '')}.${wf[2]}`);
      if (Number.isFinite(val) && val > 0 && val < 20000) return +val.toFixed(2);
    }
    // 2. Fallback: a-offscreen INSIDE main container ONLY if it has a decimal point
    const off = /class="a-price[^"]*"[\s\S]{0,200}?class="a-offscreen"[^>]*>\s*[$ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¹ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¥]?\s*([\d,]+\.\d{2})\s*</i.exec(box);
    if (off) {
      const val = Number.parseFloat(off[1].replace(/,/g, ''));
      if (Number.isFinite(val) && val > 0 && val < 20000) return +val.toFixed(2);
    }
  }
  // 3. Last fallback: structured JSON priceAmount
  const jm = /"priceAmount"\s*:\s*(\d+(?:\.\d{1,2})?)/i.exec(html);
  if (jm) {
    const val = Number.parseFloat(jm[1]);
    if (Number.isFinite(val) && val > 0 && val < 20000) return +val.toFixed(2);
  }
  return 0;
}

function parseListPrice(html) {
  const coreRaw = /id="corePriceDisplay_desktop_feature_div"[\s\S]{0,6000}/i.exec(html)?.[0]
    || /id="corePrice_desktop"[\s\S]{0,6000}/i.exec(html)?.[0]
    || /id="corePrice_feature_div"[\s\S]{0,6000}/i.exec(html)?.[0]
    || '';
  if (!coreRaw) return 0;
  const core = coreRaw
    .replace(/<svg\b[\s\S]*?<\/svg>/gi, ' ')
    .replace(/<script\b[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style\b[\s\S]*?<\/style>/gi, ' ');
  const m = /class="basisPrice"[\s\S]{0,300}?class="a-offscreen"[^>]*>\s*[$\u00a3\u20ac\u20b9\u00a5]\s*([\d,]+\.\d{2})\s*</i.exec(core)
    || /data-a-strike="true"[\s\S]{0,200}?class="a-offscreen"[^>]*>\s*[$\u00a3\u20ac\u20b9\u00a5]\s*([\d,]+\.\d{2})\s*</i.exec(core);
  if (!m) return 0;
  const val = Number.parseFloat(m[1].replace(/,/g, ''));
  return Number.isFinite(val) && val > 0 && val < 20000 ? +val.toFixed(2) : 0;
}
// The menu of a list page names its parents and its brothers and sisters before its own children. With twelve links the
// children were often never reached, so their products were never found.
const LINKS_PER_PAGE = 100;
function extractCategoryNodes(html, origin) {
  const seen = new Set();
  const nodes = [];
  const bsRe = /\/(?:gp\/bestsellers|zgbs)\/([a-z0-9-]+)\/(\d{5,14})\b/gi;
  let m;
  while ((m = bsRe.exec(html)) && nodes.length < LINKS_PER_PAGE) {
    const dept = m[1].toLowerCase();
    const id = m[2];
    if (/^(books|digital-text|kindle|audible|movies-tv|music|gift-cards|magazines|mobile-apps)$/.test(dept)) continue;
    if (!seen.has(id)) {
      seen.add(id);
      nodes.push({ nodeId: id, url: `${origin}/gp/bestsellers/${dept}/${id}` });
    }
  }
  const bcBlock = /id="wayfinding-breadcrumbs_feature_div"[\s\S]{0,4000}/i.exec(html)?.[0] || '';
  const refBlock = /id="s-refinements"[\s\S]{0,12000}/i.exec(html)?.[0] || '';
  const nodeRe = /[?&]node=(?:%3A|:)?(\d{5,14})\b|[?&]rh=n(?:%3A|:)(\d{5,14})\b/gi;
  const linkRe = /href="([^"]+)"/gi;
  for (const src of [bcBlock, refBlock]) {
    let link;
    while ((link = linkRe.exec(src)) && nodes.length < LINKS_PER_PAGE) {
      const normalizedLink = link[1].replace(/&amp;/gi, '&');
      nodeRe.lastIndex = 0;
      m = nodeRe.exec(normalizedLink);
      if (!m) continue;
      const id = m[1] || m[2];
      if (!seen.has(id)) {
        seen.add(id);
        nodes.push({ nodeId: id, url: `${origin}/s?rh=n%3A${id}&s=exact-aware-popularity-rank` });
      }
    }
  }
  return nodes;
}

/** Which list this is: 'best', 'new', 'movers', 'wished', 'gifts' or 'search'. */
function listKindOf(u) {
  const p = u.pathname.toLowerCase();
  return /bestsellers|zgbs/.test(p) ? 'best' : /new-releases/.test(p) ? 'new' : /movers-and-shakers/.test(p) ? 'movers' : /most-wished/.test(p) ? 'wished' : /most-gifted/.test(p) ? 'gifts' : 'search';
}

/** The numbers "#12" that the shop prints beside each card. They stand before their card or inside it; the first one tells which. */
function rankBadges(html) {
  const all = [...html.matchAll(/class="[^"]*zg-bdg-text[^"]*"[^>]*>\s*#([\d,]{1,6})/gi)].map((x) => [x.index, Number(x[1].replace(/,/g, ''))]);
  if (all.length === 0) return null;
  const cards = [...html.matchAll(/data-asin="[A-Z0-9]{10}"/gi)].map((x) => x.index);
  const before = all[0][0] < cards[0];
  return (at) => {
    const i = cards.indexOf(at);
    const [from, to] = before ? [i > 0 ? cards[i - 1] : 0, at] : [at, cards[i + 1] ?? html.length];
    return all.find(([p]) => p > from && p < to)?.[1] || 0;
  };
}

/** "Save 15% with coupon" or "Save $5.00 with coupon", also when the words stand in separate tags. */
function couponOf(chunk, price) {
  const at = chunk.search(/coupon/i);
  if (at < 0) return 0;
  const text = stripHtml(chunk.slice(Math.max(0, at - 700), at + 700)).replace(/\s+/g, ' ');
  const m = /(?:Save|Apply)\s+(?:an?\s+extra\s+)?(?:(\d{1,2})\s?%|\$\s?(\d+(?:\.\d{1,2})?))\s+(?:with\s+|on\s+)?(?:a\s+|the\s+)?coupon/i.exec(text);
  if (!m) return 0;
  if (m[1]) return Number(m[1]);
  const off = Number(m[2]);
  return off > 0 && off < price ? Math.max(1, Math.min(90, Math.round((off / price) * 100))) : 0;
}

/** The product picture of a card in its full size: the shop puts the size between two dots, which only makes it longer. */
function cardImage(chunk) {
  const m = /https:\/\/(?:m\.media-amazon|images-[a-z]{2,3}\.ssl-images-amazon)\.com\/images\/I\/([A-Za-z0-9%+_-]{8,24})\.[^"\s]*?(jpg|png|webp)/i.exec(chunk);
  return m ? `https://m.media-amazon.com/images/I/${m[1]}.${m[2].toLowerCase()}` : '';
}

/** On a search page the chosen department stands in bold in the menu, among links to its parents and children. */
function chosenDepartment(block) {
  if (!block) return '';
  const end = block.search(/<\/ul>/i);
  let name = '';
  for (const m of (end > 0 ? block.slice(0, end) : block).matchAll(/class="[^"]*\b(?:a-text-bold|puis-bold-weight-text)\b[^"]*"[^>]*>([\s\S]{1,300}?)<\/span>/gi)) {
    const text = stripHtml(m[1]).replace(/\s+/g, ' ').trim();
    if (isRealCategoryLabel(text) && !/^(?:categor(?:y|ies)|see more)$/i.test(text)) name = text.slice(0, 80);
  }
  return name;
}

const NODE_NAMES_MAX = 6000;
/** Every menu names the categories it links to. Remembered, so a list that does not say its own name still gets one. */
function readNodeNames(html, ownId, ownName) {
  const names = {};
  const menus = [/id="wayfinding-breadcrumbs_feature_div"[\s\S]{0,4000}/i, /id="departments"[\s\S]{0,12000}/i, /id="zg_browseRoot"[\s\S]{0,20000}|id="zg-left-col"[\s\S]{0,20000}|class="[^"]*zg-browse-(?:root|group)[\s\S]{0,20000}/i];
  for (const re of menus) {
    const block = re.exec(html)?.[0];
    if (!block) continue;
    for (const m of block.matchAll(/<a\b[^>]*href="([^"]{5,900})"[^>]*>([\s\S]{1,400}?)<\/a>/gi)) {
      const href = m[1].replace(/&amp;/gi, '&');
      const id = (/\/(?:bestsellers|zgbs|new-releases|movers-and-shakers|most-wished-for)\/[a-z0-9-]+\/(\d{5,14})\b/i.exec(href) || /[?&]node=(\d{5,14})\b/i.exec(href) || /[?&](?:rh|bbn)=n(?:%3A|:)(\d{5,14})\b/i.exec(href) || [])[1];
      const text = stripHtml(m[2]).replace(/\s+/g, ' ').replace(/^[\u2039<\s]+/, '').trim();
      if (id && text.length <= 80 && isRealCategoryLabel(text) && !/^see\b|top\s+100|^clear\b/i.test(text)) names[id] ||= text;
    }
  }
  if (ownId && ownName) names[ownId] = ownName;
  return names;
}

function learnNodeNames(state, names) {
  state.nodeNames = state.nodeNames && typeof state.nodeNames === 'object' ? state.nodeNames : {};
  for (const [id, name] of Object.entries(names || {})) state.nodeNames[id] = name;
  const ids = Object.keys(state.nodeNames);
  if (ids.length > NODE_NAMES_MAX) for (const id of ids.slice(0, ids.length - NODE_NAMES_MAX)) delete state.nodeNames[id];
}

const ISBN10_PATTERN = /^[0-9]{9}[0-9X]$/;
const NON_FBA_CATEGORY = /^(books|kindle store|kindle ebooks?|audible.*|digital music|movies & tv|prime video|apps & games|gift cards|magazine subscriptions|amazon devices)(\s*>|$)|\b(kindle store|kindle ebooks?|audible audiobooks?)\b/i;
const NON_FBA_TITLE = /\[(dvd|blu-ray|4k|vhs|audio\s*cd|cd|vinyl|mp3|kindle|paperback|hardcover|audiobook)\]|\b(kindle edition|audible audiobook|audio cd|blu-ray|a memoir of)\b/i;
const NON_FBA_PATH = /\/(?:books|kindle-store|digital-text|audible|ebooks?|gift-cards|magazines|mobile-apps)(?:\/|$|\?)/i;

// Placeholder / keyword-derived labels that must never be stored as a real category.
const PLACEHOLDER_CATEGORY_RE = /^(?:search\s*:.*|best\s*sellers?|amazon\s*best\s*sellers?|results?|departments?|see\s+all|any\s+department)$/i;
const LIST_HEADING_RE = /^(?:amazon\s+)?(?:hot\s+)?(?:best\s*sellers|new\s+releases|most\s+wished\s+for|movers\s*(?:&|and)\s*shakers)(?:\s*(?:in|:)\s*(?:best\s+)?|\s*$)/i;
function isRealCategoryLabel(raw) {
  const s = stripHtml(raw).replace(/\s+/g, ' ').trim();
  if (s.length < 2 || s.length > 120) return false;
  if (PLACEHOLDER_CATEGORY_RE.test(s)) return false;
  if (/^Search:/i.test(s)) return false;
  return true;
}

function isNonFbaSkip({ asin = '', category = '', title = '', url = '' } = {}) {
  if (asin && ISBN10_PATTERN.test(String(asin).trim().toUpperCase())) return true;
  if (category && NON_FBA_CATEGORY.test(String(category).trim())) return true;
  if (title && NON_FBA_TITLE.test(String(title).trim())) return true;
  if (url && NON_FBA_PATH.test(String(url))) return true;
  return false;
}

// Halal/business scanning filters (approach B: core blacklist + contextual phrases).
const HALAL_STRICT = String(process.env.HALAL_STRICT ?? '1') !== '0';
const MIN_PRICE_CENTS = Math.max(0, Number(process.env.MIN_PRICE_CENTS ?? 100) || 0);
const MAX_PRICE_CENTS = Math.max(1, Number(process.env.MAX_PRICE_CENTS ?? 1_000_000) || 1_000_000);
const FRESH_TTL_MS = 24 * 3600 * 1000;

const HALAL_CORE_RE = new RegExp([
  '\\b(?:wine(?!\\s*(?:red|colou?r|tone))|beer(?:s)?|whisk(?:e)?y|vodka|rum|tequila|champagne|brandy|liquor|bourbon|scotch|alcoholic|cocktail shaker|beer mug|champagne flute|beer glass(?:es)?)\\b',
  '\\b(?:pork|bacon|lard|prosciutto|pepperoni|salami|carmine)\\b',
  '\\b(?:cigarette(?:s)?|cigar(?:s)?|tobacco|vape|vaping|e-cigarette(?:s)?|e-cig|nicotine|bong(?:s)?|cannabis|marijuana|thc|cbd(?: oil)?|rolling papers?|ashtray(?:s)?|hookah(?:s)?|shisha)\\b',
  '\\b(?:sex toys?|vibrator(?:s)?|dildo(?:s)?|erotic|erotica|porn(?:ography)?|nsfw|bdsm|bondage|fetish|adult novelty|stripper|butt plug|masturbator|fleshlight)\\b',
  '\\b(?:casino|roulette|blackjack|slot machines?|gambling|lottery|tarot|ouija|witchcraft|spell casting|horoscope|astrology|palm reading)\\b',
  '\\b(?:statue of (?:buddha|jesus|ganesh|shiva|krishna|mary|hanuman|lakshmi|vishnu)|buddha statue|hindu god|jesus statue|mary statue|religious statues?|pagan|sacrificial)\\b',
].join('|'), 'i');

const HALAL_CONTEXT_RE = new RegExp([
  '\\b(?:hip flask|liquor flask|whiskey flask|whisky flask|alcohol flask|pocket flask|flask with funnel)\\b',
  '\\b(?:gin glasses?|gin and tonic|gin & tonic|gin bottle|dry gin|london dry gin|gin set|sloe gin)\\b',
  '\\b(?:sake sets?|sake cups?|sake bottles?|sake glasses?|sake warmer|japanese sake|junmai|daiginjo|honjozo)\\b',
  '\\b(?:hard cider|alcoholic cider|cider making|home brew cider|homebrew cider)\\b',
  '\\b(?:cigar lighter|pipe lighter|torch lighter|butane lighter|jet lighter|windproof lighter|lighter fluid|lighter refill|electric lighter|flint lighter)\\b',
  '\\b(?:prayer altar|home altar|altar cloth(?:s)?|altar candles?|altar set|altar table|altar kit|altar bells?|buddhist altar|church altar)\\b',
  '\\b(?:buddha idol|hindu idol|idol statue|idol figurine|religious idol|ganesh idol|idol worship|prayer statue)\\b',
  '\\bham\\b(?!\\s+(?:radio|antenna|transceiver|operator|club|repeater))',
  '\\b(?:poker chips?|poker cards?|poker set|poker table|poker game|texas holdem|strip poker)\\b',
  '\\b(?:rosary beads?|rosary necklace|rosary bracelet|prayer beads|tasbih|crucifix necklace|crucifix pendant|wall crucifix|crucifix set)\\b',
  '\\b(?:sexy lingerie|erotic lingerie|explicit lingerie|seductive lingerie)\\b',
  '\\b(?:weed grinder|weed pipe|weed stash|weed edibles|smoking weed)\\b',
].join('|'), 'i');

const HALAL_CATEGORY_RE = /(beer,?\s*wine\s*&\s*spirits|alcoholic beverages?|wine making|beer brewing|home\s*brew|bar\s*&\s*wine tools|\bwine\b|\bbeer\b|\bwhisk(?:e)?y\b|\bvodka\b|\bliquor\b|\bchampagne\b|\btobacco\b|\bcigars?\b|\bhookah|\bvaping\b|\be-?cigarette|\badult novelty|\bsexual wellness|\berotica\b|\bcasino\b|\bgambling\b|\bpoker\b|\bpork\b|\bbacon\b|\bham\b|\bgelatin|\breligious (?:statues?|figurines?|items?)|statues?\s*&\s*figurines?|\btarot\b|\bastrology\b|\bhoroscope\b|\boccult\b|\bspirits\b)/i;

function isHalalBlocked({ title = '', bullets = [], description = '', category = '', categoryPath = '' } = {}) {
  if (!HALAL_STRICT) return false;
  const catText = `${category || ''} ${categoryPath || ''}`.trim();
  if (catText && HALAL_CATEGORY_RE.test(catText)) return true;
  const bulletText = Array.isArray(bullets) ? bullets.join(' ') : String(bullets || '');
  let text = [title, bulletText, description].filter(Boolean).join(' \n ').toLowerCase();
  if (!text) return false;
  text = text.replace(/\balcohol[- ]free\b/g, '');
  if (HALAL_CORE_RE.test(text)) return true;
  if (HALAL_CONTEXT_RE.test(text)) return true;
  if (/\bgelatin(?:e|es)?\b/.test(text) && !/\b(?:halal|vegan|plant[- ]based|vegetarian|agar[- ]agar|pectin)\b/.test(text)) return true;
  if (/\brennet\b/.test(text) && !/\b(?:vegetable|microbial|plant[- ]based|vegetarian|non[- ]animal)\b[\s\w-]{0,20}\brennet\b/.test(text)) return true;
  return false;
}

function isPriceInBounds(price) {
  const cents = Math.round((Number(price) || 0) * 100);
  if (!(cents > 0)) return true;
  return cents >= MIN_PRICE_CENTS && cents <= MAX_PRICE_CENTS;
}

function isMarketPinned(market, state) {
  const pin = String(state?.adminControls?.marketPin || '').toUpperCase();
  if (!pin) return true;
  return String(market || '').toUpperCase() === pin;
}

function isFreshAsin(asin, state, now = Date.now()) {
  const t = Number(state?.visited?.[asin] || 0);
  return !t || now - t >= FRESH_TTL_MS;
}

/** Every one of these lists answers only "was it within 24 hours?", so older entries are dead weight. */
function pruneSeen(state, now = Date.now()) {
  const cutoff = now - FRESH_TTL_MS;
  for (const name of ['visited', 'deadAsins', 'seenNodes', 'detailVisited', 'detailAttempted']) {
    const map = state?.[name];
    for (const k of Object.keys(map || {})) if (Number(map[k] || 0) < cutoff) delete map[k];
  }
  const urlCutoff = now - 7 * FRESH_TTL_MS;
  for (const k of Object.keys(state?.visitedUrls || {})) if (state.visitedUrls[k] < urlCutoff) delete state.visitedUrls[k];
}

function detailStateKey(asin, market = 'US') {
  return `${String(market || 'US').toUpperCase()}:${String(asin || '').toUpperCase()}`;
}

function isFreshDetailAsin(asin, state, now = Date.now(), market = 'US') {
  const t = Number(state?.detailVisited?.[detailStateKey(asin, market)] || 0);
  return !t || now - t >= FRESH_TTL_MS;
}

const DETAIL_RETRY_MS = 24 * 60 * 60 * 1000;
const DELTA_SKIP_TTL_MS = 24 * 60 * 60 * 1000;
const LAST_POSTED_MAX = 5000;

function shouldSkipDeltaPost(item, state, now = Date.now(), market = 'US') {
  if (!item?.asin || !state?.lastPosted) return false;
  const prev = state.lastPosted[detailStateKey(item.asin, market)];
  if (!prev || !prev.t || now - Number(prev.t) >= DELTA_SKIP_TTL_MS) return false;
  const curNode = String(item.browseNodeId || '').trim();
  const curCat = String(item.category || '').trim();
  const curPrice = Number(item.offerPrice ?? item.price ?? 0) || 0;
  const curBsr = Number(item.bsr || 0) || 0;
  const curRev = Number(item.reviewCount || 0) || 0;
  const curStock = String(item.stockStatus || '').trim();
  const curBought = item.boughtPastMonth === null || item.boughtPastMonth === undefined ? null : Number(item.boughtPastMonth);
  if (curNode && !prev.n) return false;
  if (curCat && !prev.c) return false;
  if (item.couponPct !== undefined && Number(item.couponPct) !== Number(prev.k || 0)) return false;
  if (item.hasDeal !== undefined && Boolean(item.hasDeal) !== Boolean(prev.d)) return false;
  if (curBought !== null && (prev.m === null || prev.m === undefined)) return false;
  if (curStock !== String(prev.s || '')) return false;
  const prevP = Number(prev.p || 0) || 0;
  if (curPrice !== prevP) {
    if (prevP <= 0 || curPrice <= 0) return false;
    if (Math.abs(curPrice - prevP) / prevP > 0.05) return false;
  }
  const prevB = Number(prev.b || 0) || 0;
  if (curBsr !== prevB) {
    if (prevB <= 0 || curBsr <= 0) return false;
    if (Math.abs(curBsr - prevB) / prevB > 0.10) return false;
  }
  const prevR = Number(prev.r || 0) || 0;
  if (curRev !== prevR) {
    if (prevR <= 0 || curRev <= 0) return false;
    if (Math.abs(curRev - prevR) / prevR > 0.02) return false;
  }
  return true;
}

function recordLastPosted(item, state, now = Date.now(), market = 'US') {
  if (!item?.asin) return;
  state.lastPosted = state.lastPosted && typeof state.lastPosted === 'object' ? state.lastPosted : {};
  const key = detailStateKey(item.asin, market);
  state.lastPosted[key] = {
    p: Number(item.offerPrice ?? item.price ?? 0) || 0,
    b: Number(item.bsr || 0) || 0,
    r: Number(item.reviewCount || 0) || 0,
    s: String(item.stockStatus || '').trim(),
    n: String(item.browseNodeId || '').trim(),
    c: String(item.category || '').trim(),
    ...(Number(item.couponPct) > 0 ? { k: Number(item.couponPct) } : {}),
    ...(item.hasDeal ? { d: 1 } : {}),
    m: item.boughtPastMonth === null || item.boughtPastMonth === undefined ? null : Number(item.boughtPastMonth),
    t: now,
  };
  const keys = Object.keys(state.lastPosted);
  if (keys.length > LAST_POSTED_MAX) {
    for (let i = 0; i < keys.length - LAST_POSTED_MAX; i++) delete state.lastPosted[keys[i]];
  }
}
function hasRequiredBasicDetails(product) {
  return Boolean(String(product?.brand || '').trim())
    && Boolean(String(product?.category || '').trim())
    && Number(product?.bsr) > 0;
}

function hasCatalogCategory(item) {
  return Boolean(String(item?.category || '').trim());
}

function isCatalogItemEligible(item) {
  return Boolean(item?.asin);
}

function applyDetailCategoryFallback(product, state, market = 'US') {
  if (!product || String(product.category || '').trim()) return product;
  const key = detailStateKey(product.asin, market);
  const fallback = state?.detailCategoryFallbacks?.[key];
  if (!fallback || typeof fallback !== 'object') return product;
  return {
    ...product,
    category: String(fallback.category || '').trim(),
    ...(String(product.rootCategory || '').trim() || !fallback.rootCategory ? {} : { rootCategory: String(fallback.rootCategory).trim() }),
    ...(String(product.categoryPath || '').trim() || !fallback.categoryPath ? {} : { categoryPath: String(fallback.categoryPath).trim() }),
    ...(String(product.browseNodeId || '').trim() || !fallback.browseNodeId ? {} : { browseNodeId: String(fallback.browseNodeId).trim() }),
  };
}

function shouldCollectBasicDetail(asin, state, now = Date.now(), market = 'US') {
  const key = detailStateKey(asin, market);
  const deadAt = Number(state?.deadAsins?.[key] || state?.deadAsins?.[asin] || 0);
  if (deadAt && now - deadAt < FRESH_TTL_MS) return false;
  if (!isFreshDetailAsin(asin, state, now, market)) return false;
  const attemptedAt = Number(state?.detailAttempted?.[key] || 0);
  return !attemptedAt || now - attemptedAt >= DETAIL_RETRY_MS;
}

function enqueueDetailAsins(queue, items, market, state, now = Date.now(), maxItems = 2500) {
  const existing = Array.isArray(queue) ? queue : [];
  const cap = Math.max(0, Math.floor(Number(maxItems) || 0));
  const queued = new Set(existing.map((value) => String(value || '')));
  const additions = [];
  state.detailCategoryFallbacks = state.detailCategoryFallbacks && typeof state.detailCategoryFallbacks === 'object'
    ? state.detailCategoryFallbacks
    : {};
  for (const item of Array.isArray(items) ? items : []) {
    const asin = String(item?.asin || '').trim().toUpperCase();
    if (!/^[A-Z0-9]{10}$/.test(asin) || !shouldCollectBasicDetail(asin, state, now, market)) continue;
    const key = `${String(market || 'US').toUpperCase()}:${asin}`;
    const category = String(item?.category || '').trim();
    if (category) {
      state.detailCategoryFallbacks[key] = {
        category: category.slice(0, 80),
        rootCategory: String(item?.rootCategory || '').trim().slice(0, 80),
        categoryPath: String(item?.categoryPath || '').trim().slice(0, 220),
        browseNodeId: String(item?.browseNodeId || '').trim().slice(0, 14),
        capturedAt: now,
      };
      const keys = Object.keys(state.detailCategoryFallbacks);
      if (keys.length > 5000) delete state.detailCategoryFallbacks[keys[0]];
    }
    if (queued.has(key)) continue;
    queued.add(key);
    additions.push(key);
  }
  return [...additions, ...existing].slice(0, cap);
}

function parseDescriptionText(html) {
  const block = (/id="productDescription"[\s\S]{0,8000}?<\/div>/i.exec(html) || [])[0]
    || (/id="bookDescription_feature_div"[\s\S]{0,6000}?<\/div>/i.exec(html) || [])[0]
    || '';
  return stripHtml(block).slice(0, 3000);
}

function parsePage(url, html) {

  const u = new URL(url);
  const market = marketFromHost(u.hostname);
  const dpMatch = /\/(?:dp|gp\/product)\/([A-Z0-9]{10})/i.exec(u.pathname);
  const asinMatches = html.match(/\/dp\/([A-Z0-9]{10})/gi) || [];
  const discoveredAsins = [...new Set(asinMatches.map((m) => m.slice(-10).toUpperCase()))]
    .filter((a) => !ISBN10_PATTERN.test(a))
    .slice(0, 80);

  if (!dpMatch) {
    if (u.searchParams.has('k')) {
      return { market, discoveredAsins: [], discoveredNodes: [], nextPageUrl: '', batchItems: [], product: null };
    }
    // "Best Sellers in Closet Rods" is the list, "Closet Rods" is the category.
    const h1 = stripHtml((/<h1[^>]*>([\s\S]*?)<\/h1>/i.exec(html) || [])[1] || '').slice(0, 120).replace(LIST_HEADING_RE, '');
    // Real category comes from the page breadcrumb (or department H1), never from the search keyword.
    const listBcBlock = (/id="wayfinding-breadcrumbs_feature_div"[\s\S]{0,3000}/i.exec(html) || [])[0] || '';
    const listBcLinks = [...listBcBlock.matchAll(/<a[^>]*>([\s\S]*?)<\/a>/gi)]
      .map((x) => stripHtml(x[1]).replace(/\s+/g, ' ').trim())
      .filter((t) => isRealCategoryLabel(t));
    const listCategoryPath = listBcLinks.join(' > ').slice(0, 220);
    const listRootCategory = (listBcLinks[0] || '').slice(0, 80);
    const deptBlock = listBcLinks.length ? '' : (/id="departments"[\s\S]{0,12000}/i.exec(html) || [])[0] || '';
    const isDeptPage = /\/(?:gp\/(?:bestsellers|new-releases)|zgbs)\//i.test(u.pathname);
    const listCategory = listBcLinks.length
      ? listBcLinks[listBcLinks.length - 1].slice(0, 80)
      : (isDeptPage && isRealCategoryLabel(h1) ? h1.slice(0, 80) : chosenDepartment(deptBlock));
    const nodeParam = (u.searchParams.get('node') || '').trim()
      || ((/(?:^|[?&])rh=n(?:%3A|:)(\d{5,14})\b/i.exec(u.search) || [])[1] || '')
      || ((/\/(?:gp\/(?:bestsellers|new-releases)|zgbs)\/[a-z0-9-]+\/(\d{5,14})\b/i.exec(u.pathname) || [])[1] || '');
    const listBrowseNodeId = /^\d{5,14}$/.test(nodeParam) ? nodeParam : '';
    if (isNonFbaSkip({ category: listCategory, url: u.pathname })) {
      return { market, discoveredAsins: [], discoveredNodes: [], nextPageUrl: '', batchItems: [], product: null };
    }

    const batchItems = [];
    const seen = new Set();
    const listKind = listKindOf(u);
    const isSearch = listKind === 'search';
    const badges = rankBadges(html);
    const firstPage = (Number(u.searchParams.get('page') || u.searchParams.get('pg') || '1') || 1) === 1;
    let place = 0;
    const cardRe = /data-asin="([A-Z0-9]{10})"([\s\S]{0,14000}?)(?=data-asin="[A-Z0-9]{10}"|$)/gi;
    let m;
    while ((m = cardRe.exec(html)) && batchItems.length < 50) {
      const a = m[1].toUpperCase();
      if (seen.has(a)) continue;
      const isSponsored = /Sponsored|puis-sponsored-label/i.test(m[2].slice(0, 900));
      if (!isSponsored) place += 1; // paid places do not count
      if (ISBN10_PATTERN.test(a)) continue;
      const chunk = m[2];
      const tM = /<h2[^>]*class="[^"]*a-text-normal[^"]*"[^>]*>[\s\S]{0,200}?<span[^>]*>([\s\S]*?)<\/span>/i.exec(chunk)
        || /<span[^>]*class="[^"]*a-text-normal[^"]*"[^>]*>([\s\S]*?)<\/span>/i.exec(chunk)
        || /<a[^>]*class="[^"]*a-link-normal[^"]*"[^>]*>[\s\S]{0,200}?<h2[^>]*>[\s\S]{0,150}?<span[^>]*>([\s\S]*?)<\/span>/i.exec(chunk)
        || /<span[^>]*class="[^"]*p13n-sc-truncate[^"]*"[^>]*>([\s\S]*?)<\/span>/i.exec(chunk)
        || /<div[^>]*class="[^"]*p13n-sc-truncate[^"]*"[^>]*>([\s\S]*?)<\/div>/i.exec(chunk)
        || /<div[^>]*class="[^"]*line-clamp[^\"]*"[^>]*>([\s\S]*?)<\/div>/i.exec(chunk)
        || /<span[^>]*class="[^"]*line-clamp[^"]*"[^>]*>([\s\S]*?)<\/span>/i.exec(chunk);
      const title = stripHtml(tM?.[1] || '').slice(0, 160);
      if (!title || title.length < 4 || isNonFbaSkip({ title })) continue;
      if (isHalalBlocked({ title, category: listCategory })) continue;
      seen.add(a);
      const wholeM = /class="a-price-whole"[^>]*>([\d,]+)/i.exec(chunk);
      const fracM = /class="a-price-fraction"[^>]*>(\d{2})/i.exec(chunk);
      const explicitPriceM = /class="[^"]*p13n-sc-price[^"]*"[^>]*>\s*([^<]+)/i.exec(chunk);
      const offscreenPriceM = /class="a-offscreen"[^>]*>\s*([^<]+)/i.exec(chunk);
      let price = 0;
      if (wholeM && fracM) {
        // Amazon may expose malformed screen-reader text (e.g. "$7355") beside
        // correct visible whole/fraction spans ($73.55); trust the structured pair.
        price = parseNum(`${wholeM[1]}.${fracM[1]}`);
      } else if (explicitPriceM) {
        price = parseNum(explicitPriceM[1]);
      } else if (offscreenPriceM && /[$£€¥₹]\s*[\d,]+\.\d{2}/.test(offscreenPriceM[1])) {
        // Accept offscreen prices only when the currency and decimal separator
        // make the minor units explicit. Integer-only text such as "$7355" is ambiguous.
        price = parseNum(offscreenPriceM[1]);
      }
      const rM = /(\d(?:\.\d)?)\s*(?:out of|de|von)\s*5/i.exec(chunk);
      const rating = rM ? Number.parseFloat(rM[1]) : 0;
      const revCardM = /aria-label="([\d,]+)\s+(?:ratings?|reviews?)"/i.exec(chunk)
        || /aria-label="[\d.]+\s+out of\s+5\s+stars?,\s*([\d,]+)\s+ratings?"/i.exec(chunk)
        || /class="a-size-base s-underline-text"[^>]*>\s*\(?([\d,]+)\)?/i.exec(chunk)
        || /a-icon-star[\s\S]{0,450}?<span[^>]*>\s*\(?([\d,]+)\)?\s*<\/span>/i.exec(chunk);
      const reviewCount = revCardM ? (Number.parseInt(revCardM[1].replace(/,/g, ''), 10) || 0) : 0;
      const isPrime = /a-icon-prime|aria-label="(?:Amazon )?Prime/i.test(chunk);
      const hasDeal = /Limited\s+time\s+deal|Lightning\s+Deal|Deal\s+of\s+the\s+Day/i.test(chunk);
      const couponPct = couponOf(chunk, price);
      const listRank = badges ? badges(m.index) : firstPage && !isSponsored ? place : 0;
      const imageUrl = cardImage(chunk);
      const boughtPastMonth = parseBoughtCount(chunk);
      if (price > 0 && !isPriceInBounds(price)) continue;
      batchItems.push({
        asin: a, rank: batchItems.length + 1, title, price, rating, reviewCount,
        ...(listCategory ? { category: listCategory } : {}),
        ...(listCategoryPath ? { categoryPath: listCategoryPath, rootCategory: listRootCategory } : {}),
        ...(listBrowseNodeId ? { browseNodeId: listBrowseNodeId } : {}),
        boughtPastMonth,
        // Only a search card has a place for all of these; a bestseller card without one has said nothing.
        ...(isSearch ? { hasDeal, couponPct, isSponsored } : { ...(hasDeal ? { hasDeal } : {}), ...(couponPct > 0 ? { couponPct } : {}) }),
        ...(isPrime ? { isPrime } : {}),
        ...(listRank > 0 ? { listRank, listKind } : {}),
        ...(imageUrl ? { imageUrl } : {}),
      });
    }

    const discoveredNodes = extractCategoryNodes(html, u.origin);
    const curPage = Number(u.searchParams.get('page') || '1') || 1;
    let nextPageUrl = '';
    if (!dpMatch && curPage < 3 && batchItems.length >= 20) {
      if (u.searchParams.has('rh') || u.searchParams.has('node')) {
        const nextU = new URL(u.toString());
        nextU.searchParams.set('page', String(curPage + 1));
        nextPageUrl = nextU.toString();
      }
    } else if (!dpMatch && isDeptPage && !u.searchParams.has('pg') && batchItems.length >= 25) {
      nextPageUrl = `${u.origin}${u.pathname}?pg=2`;
    }
    return { market, discoveredAsins, discoveredNodes, nextPageUrl, batchItems, product: null, nodeId: listBrowseNodeId, nodeNames: readNodeNames(html, listBrowseNodeId, listCategory) };
  }

  const asin = dpMatch[1].toUpperCase();
  const title = stripHtml((/<span[^>]*id="productTitle"[^>]*>([\s\S]*?)<\/span>/i.exec(html) || [])[1] || '').slice(0, 200);
  const bylineFull = (/<(?:a|span|div)[^>]*id="bylineInfo"[^>]*>[\s\S]*?<\/(?:a|span|div)>/i.exec(html) || [])[0] || '';
  const bylineInnerRaw = (/<(?:a|span|div)[^>]*id="bylineInfo"[^>]*>([\s\S]*?)<\/(?:a|span|div)>/i.exec(bylineFull) || [])[1] || '';
  const bylineInner = bylineInnerRaw.replace(/<(style|script)[^>]*>[\s\S]*?<\/\1>/gi, ' ');
  const bylineTextRaw = stripHtml(bylineInner);
  const bylineText = /[{};]|max-height|^\.[a-z0-9_-]+/i.test(bylineTextRaw) ? '' : bylineTextRaw;
  const logoBrandM = /id="brandLogoBylineLink"[\s\S]{0,700}?<img[^>]*(?:alt|title)="([^"]+)"/i.exec(html)
    || /<img[^>]*class="[^"]*premium-logoByLine-brand-logo[^"]*"[^>]*(?:alt|title)="([^"]+)"/i.exec(html);
  const logoBrand = logoBrandM ? stripHtml(logoBrandM[1]).replace(/^Visit the\s+|\s+Store$/gi, '').trim() : '';
  const storeSlugM = /href="[^"]*\/stores\/([^\/"?#]+)/i.exec(bylineFull)
    || /aria-label="Visit the\s+([^"]+?)\s+Store"/i.exec(bylineFull);
  let storeBrand = '';
  if (storeSlugM && storeSlugM[1]) {
    try { storeBrand = decodeURIComponent(storeSlugM[1]).replace(/[-_+]+/g, ' ').trim(); } catch { storeBrand = storeSlugM[1].replace(/[-_+]+/g, ' ').trim(); }
    if (/^(?:page|node|store|brand|home)$/i.test(storeBrand)) storeBrand = '';
  }
  const metaBrandM = /data-brand="([^"]+)"/i.exec(html)
    || /"brand"\s*:\s*\{\s*"@type"\s*:\s*"Brand"\s*,\s*"name"\s*:\s*"([^"]+)"/i.exec(html);
  const metaBrand = metaBrandM ? stripHtml(metaBrandM[1]).trim() : '';
  const isBrandRegistered = /^Visit the\s+.+\s+Store$/i.test(bylineText)
    || /href="[^"]*\/stores\//i.test(bylineFull)
    || /id="brandLogoBylineLink"/i.test(html)
    || /id="aplusBrandStory_feature_div"[^>]*>[\s\S]{40,}?<div/i.test(html);
  const rawBrand = bylineText || logoBrand || storeBrand || metaBrand || ''
    || (/<tr[^>]*class="[^"]*\bpo-brand\b[^"]*"[^>]*>[\s\S]{0,200}?<\/td>\s*<td[^>]*>([\s\S]*?)<\/td>/i.exec(html) || [])[1]
    || (/<th[^>]*>\s*Brand\s*<\/th>\s*<td[^>]*>([\s\S]*?)<\/td>/i.exec(html) || [])[1]
    || '';
  const brand = stripHtml(rawBrand)
    .replace(/^Visit the\s+|\s+Store$|^Brand:\s*/gi, '')
    .slice(0, 100);
  const rawMfg = (/<th[^>]*>\s*Manufacturer\s*<\/th>\s*<td[^>]*>([\s\S]*?)<\/td>/i.exec(html) || [])[1]
    || (/>\s*Manufacturer\s*(?::|&#8207;|\s)*<\/span>\s*<span[^>]*>([\s\S]*?)<\/span>/i.exec(html) || [])[1]
    || '';
  const manufacturer = stripHtml(rawMfg).slice(0, 100);
  const rawOrigin = (/<th[^>]*>\s*(?:Country\s+of\s+Origin|Made\s+in)\s*<\/th>\s*<td[^>]*>([\s\S]*?)<\/td>/i.exec(html) || [])[1]
    || (/>\s*(?:Country\s+of\s+Origin|Made\s+in)\s*(?::|&#8207;|\s)*<\/span>\s*<span[^>]*>([\s\S]*?)<\/span>/i.exec(html) || [])[1]
    || '';
  const countryOfOrigin = stripHtml(rawOrigin).slice(0, 60);
  const bcBlock = (/<div[^>]*id="wayfinding-breadcrumbs_feature_div"[^>]*>([\s\S]{0,3000}?)<\/div>/i.exec(html) || [])[1] || '';
  const bcLinks = [...bcBlock.matchAll(/<a[^>]*>([\s\S]*?)<\/a>/gi)].map((x) => stripHtml(x[1]).replace(/\s+/g, ' ').trim()).filter((t) => isRealCategoryLabel(t));
  const bcNodeIds = [...bcBlock.replace(/&amp;/gi, '&').matchAll(/[?&]node=(\d{4,15})/gi)].map((x) => x[1]);
  const browseNodeId = bcNodeIds.length ? bcNodeIds[bcNodeIds.length - 1] : '';
  const rootBrowseNodeId = bcNodeIds.length ? bcNodeIds[0] : '';
  const browseNodePath = bcNodeIds.length ? bcNodeIds.join(' > ').slice(0, 160) : '';
  const bsrSectionIdx = html.search(/Best Sellers Rank/i);
  const bsrSectionSlice = bsrSectionIdx >= 0 ? html.slice(bsrSectionIdx, bsrSectionIdx + 2500) : '';
  const bsrNodeIds = [...bsrSectionSlice.matchAll(/\/gp\/bestsellers\/[^/"'?]+\/(\d{4,15})/gi)].map((x) => x[1]);
  const subBrowseNodeId = bsrNodeIds.length > 0 ? bsrNodeIds[0] : '';
  let category = bcLinks.length ? bcLinks[bcLinks.length - 1].slice(0, 80) : '';
  const categoryPath = bcLinks.length ? bcLinks.join(' > ').slice(0, 220) : '';
  const price = parseMainPrice(html);
  const listPrice = parseListPrice(html);
  const acrBlock = /id="averageCustomerReviews"[\s\S]{0,1800}/i.exec(html)?.[0] || '';
  const popTitle = /id="acrPopover"[^>]*title="([^"]+)"/i.exec(html)?.[1] || '';
  const rM = /(\d(?:\.\d)?)\s+(?:out of|de|von)\s+5/i.exec(popTitle)
    || /(\d(?:\.\d)?)\s+(?:out of|de|von)\s+5/i.exec(acrBlock)
    || /(\d(?:\.\d)?)\s+(?:out of|de|von)\s+5/i.exec(html);
  const rating = rM ? Number.parseFloat(rM[1]) : 0;
  const revM = /id="acrCustomerReviewText"[^>]*>\s*\(?\s*([\d,]+)/i.exec(html)
    || /([\d,]+)\s+(?:global\s+)?ratings?/i.exec(html);
  const reviewCount = revM ? Number.parseInt(revM[1].replace(/,/g, ''), 10) : 0;
  const { bsr, bsrCategory, subBsr, subCategory } = parseSubBsr(html);
  // Strict category sources: exact breadcrumb (with browseNodeId) or BSR rank labels only.
  // NO <title> suffix fallback and never synthesize a category or categoryPath.
  if (!category && subCategory && isRealCategoryLabel(subCategory)) category = subCategory.slice(0, 80);
  if (!category && bsrCategory && isRealCategoryLabel(bsrCategory)) category = bsrCategory.slice(0, 80);
  let rootCategory = bcLinks.length ? bcLinks[0].slice(0, 80) : '';
  if (!rootCategory) {
    if (bsrCategory && isRealCategoryLabel(bsrCategory)) rootCategory = bsrCategory.slice(0, 80);
    else if (category) rootCategory = category.slice(0, 80);
  }
  // Render V2 strict basic-only mode: skip heavy detail regexes to save CPU, RAM, and bandwidth.
  const buyBoxSeller = '';
  const buyBoxSellerId = '';
  const ratingBreakdown = null;
  const badges = '';
  // Not read on product pages here, so nothing is claimed about them.
  const couponPct = undefined;
  const hasDeal = undefined;
  const snsPct = 0;
  const dimensions = '';
  const modelNumber = '';
  const upcEan = '';
  const bulletCount = 0;
  const imageCount = 0;
  const hasVideo = false;
  const childAsins = [];
  const isAmazon1P = false;
  const isFba = false;
  const hasAplus = false;
  const imageUrl = '';

  let weightLbs = 0;
  const wtM = /(?:Item Weight|Package Weight|Weight)[\s\S]{0,140}?>\s*([\d.,]+)\s*(pounds?|lbs?|ounces?|oz|kilograms?|kg|grams?|g)\b/i.exec(html);
  if (wtM) {
    const wVal = Number.parseFloat(wtM[1].replace(/,/g, '')) || 0;
    const unit = wtM[2].toLowerCase();
    if (/^(oz|ounce)/.test(unit)) weightLbs = +(wVal / 16).toFixed(2);
    else if (/^(kg|kilogram)/.test(unit)) weightLbs = +(wVal * 2.20462).toFixed(2);
    else if (/^(g|gram)/.test(unit)) weightLbs = +(wVal * 0.00220462).toFixed(2);
    else weightLbs = +wVal.toFixed(2);
  }
  const sizeTier = weightLbs > 0 ? (weightLbs <= 1 ? 'Small Standard' : weightLbs <= 20 ? 'Large Standard' : 'Oversize') : '';
  const offM = /(?:New|Other\s+sellers)\s*\((\d+)\)/i.exec(html);
  const sellerCount = offM ? Math.min(499, Math.max(1, Number.parseInt(offM[1], 10))) : 0; // 0 = the page does not say
  const dfaM = /(?:Date First Available|Publication date|Release date)[\s\S]{0,260}?([A-Za-z]+\s+\d{1,2},\s+\d{4}|\d{1,2}\s+[A-Za-z]+\s+\d{4})/i.exec(html)
    || /"Date First Available"\s*:\s*"([^"]{6,32})"/i.exec(html)
    || /dateFirstAvailable[\s\S]{0,120}?([A-Za-z]+\s+\d{1,2},\s+\d{4}|\d{1,2}\s+[A-Za-z]+\s+\d{4})/i.exec(html);
  const listingAge = dfaM ? stripHtml(dfaM[1]).trim().slice(0, 48) : '';
  const varCount = Math.max(1, (html.match(/data-defaultasin="[A-Z0-9]{10}"/gi) || []).length, childAsins.length);
  const { stockStatus, stockQty } = parseAvailability(html);
  const boughtPastMonth = parseBoughtCount(html);
  const bulletTexts = [];
  const descriptionText = '';
  const isPrime = undefined;
  const shippingInfo = '';
  const priceRange = '';
  const itemHighlights = [];
  const finalDimensions = '';
  const finalBrand = brand;
  const basic = { asin, title, brand: finalBrand, offerPrice: price, listPrice, bsr, subBsr, boughtPastMonth, rating, reviewCount,
    category, rootCategory, categoryPath, subCategory, browseNodeId, rootBrowseNodeId, browseNodePath, subBrowseNodeId, stockStatus };
  const isFrequentlyReturned = /Frequently\s+returned\s+item/i.test(html);
  const parentAsin = ((/"parentAsin"\s*:\s*"([A-Z0-9]{10})"/i.exec(html) || [])[1] || '').toUpperCase();
  const partNumber = stripHtml(
    (/<th[^>]*>\s*Part\s+Number\s*<\/th>\s*<td[^>]*>([\s\S]*?)<\/td>/i.exec(html) || [])[1]
    || (/>\s*Part\s+Number\s*(?::|&#8207;|\s)*<\/span>\s*<span[^>]*>([\s\S]*?)<\/span>/i.exec(html) || [])[1]
    || ''
  ).slice(0, 60);
  const shipsFrom = stripHtml(
    (/id="fulfillerInfoFeature_feature_div"[\s\S]{0,400}?class="[^"]*offer-display-feature-text-message[^"]*"[^>]*>([\s\S]*?)<\/span>/i.exec(html) || [])[1]
    || (isAmazon1P ? 'Amazon.com' : '')
  ).slice(0, 80);
  const ppuM = /id="corePriceDisplay_desktop_feature_div"[\s\S]{0,2000}?\(\s*(\$[\d,.]+\s*\/\s*[A-Za-z0-9 ]{1,20})\s*\)/i.exec(html);
  const pricePerUnit = ppuM ? stripHtml(ppuM[1]).slice(0, 32) : '';
  const unitHl = itemHighlights.find((x) => /^(?:Unit Count|Number of Items):\s*/i.test(x));
  const unitCount = stripHtml(
    (/<th[^>]*>\s*Unit\s+Count\s*<\/th>\s*<td[^>]*>([\s\S]*?)<\/td>/i.exec(html) || [])[1]
    || (unitHl ? unitHl.split(':').slice(1).join(':').trim() : '')
  ).slice(0, 40);

  const discoveredNodes = extractCategoryNodes(html, u.origin);
  return {
    market,
    discoveredAsins: discoveredAsins.filter((a) => a !== asin),
    discoveredNodes,
    nextPageUrl: '',
    batchItems: [],
    product: title ? {
      ...basic,
      asin, parentAsin, title, brand: finalBrand, manufacturer, countryOfOrigin, isBrandRegistered,
      category, rootCategory, categoryPath, description: descriptionText, browseNodeId, rootBrowseNodeId, browseNodePath, subBrowseNodeId, price, pricePerUnit, unitCount, listPrice, bsr, subBsr, subCategory,
      buyBoxSeller, buyBoxSellerId, shipsFrom, rating, reviewCount, ratingBreakdown,
      sellerCount, isAmazon1P, isFba, isPrime, shippingInfo, hasAplus, imageUrl, weightLbs, dimensions: finalDimensions, sizeTier,
      listingAge, variationCount: varCount, childAsins, priceRange, badges, isFrequentlyReturned, couponPct, hasDeal, snsPct,
      bulletCount, bulletTexts, imageCount, hasVideo, itemHighlights, modelNumber, partNumber, upcEan,
      stockStatus, stockQty, boughtPastMonth,
    } : null,
  };
}

const PENDING_MAX_BYTES = 10_000_000; // about 80 full uploads
const PENDING_DESTINATION = 'r2_edge_only';
function pendingWorkerId(obj) {
  const p = obj?.payload && typeof obj.payload === 'object' ? obj.payload : obj;
  return String(p?.workerId || p?.row?.workerId || obj?.workerId || '').trim();
}
function enqueuePending(payload, status = 0) {
  try {
    if (fs.existsSync(PENDING_PATH) && fs.statSync(PENDING_PATH).size > PENDING_MAX_BYTES) return;
    const now = new Date().toISOString();
    const record = {
      destination: PENDING_DESTINATION,
      attempts: 1,
      firstAt: now,
      lastAt: now,
      lastStatus: Number(status) || 0,
      payload,
    };
    fs.appendFileSync(PENDING_PATH, `${JSON.stringify(record)}\n`, 'utf8');
  } catch { /* ignore */ }
}

async function fetchWithTimeout(url, options = {}, ms = 8000) {
  const ctrl = new AbortController();
  const t = setTimeout(() => ctrl.abort(), ms);
  try {
    return await fetch(url, { ...options, signal: ctrl.signal });
  } finally {
    clearTimeout(t);
  }
}

function buildEdgeAuthHeaders(bodyStr = '', workerId = '') {
  const wid = String(workerId || '').trim().slice(0, 80);
  const secret = String(process.env.WORKER_SECRET || '').trim();
  const headers = {};
  if (wid) headers['X-Worker-Id'] = wid;
  if (secret && wid) {
    const ts = String(Date.now());
    const sig = crypto.createHmac('sha256', secret).update(`${ts}.${bodyStr}`).digest('hex');
    headers['X-Timestamp'] = ts;
    headers['X-Signature'] = sig;
  }
  return headers;
}

// Compatibility exports stay inert: Render v2 never touches the shared PC queue.
async function completeEdgeQueueJob(claim, status = 'ok') {
  return false;
}

async function claimEdgeQueueJobs(state, now) {
  return 0;
}

// ---------- Shared work list ----------
// All RV2 workers draw list pages and ASINs from one list on the Edge: 20 pages at a time, and an ASIN that any
// worker took in the last 24 hours is skipped by everyone. When the list does not answer, this worker carries on
// with its own memory, exactly as before, and tries again ten minutes later.
const BOARD_URL = `${EDGE_API_BASE}/render-v2/board`;
const BOARD_RETRY_MS = 10 * 60_000;
const BOARD_IDLE_MS = 5 * 60_000;
const BOARD_NEW_PAGES_MAX = 300; // ten list pages can name as many categories
const BOARD_ASINS_MAX = 400; // the Edge reads no more than this in one question

function boardOf(state) {
  if (!state.board || typeof state.board !== 'object') state.board = {};
  const b = state.board;
  if (!Array.isArray(b.results)) b.results = [];
  if (!Array.isArray(b.newPages)) b.newPages = [];
  if (!Array.isArray(b.pages)) b.pages = [];
  return b;
}

const boardUsable = (state, now = Date.now()) => process.env.SHARED_LIST !== '0' && Number(boardOf(state).offUntil || 0) <= now;
const boardHolds = (state) => Number(boardOf(state).packId || 0) > 0;

async function boardCall(state, body) {
  const b = boardOf(state);
  if (!boardUsable(state)) return null;
  const market = b.packId ? b.market : ASSIGNED_MARKET;
  const newPages = b.newPages.slice(0, BOARD_NEW_PAGES_MAX);
  const text = JSON.stringify({ market, packId: b.packId || 0, newPages, ...body });
  try {
    const res = await fetchWithTimeout(BOARD_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Encoding': 'gzip', ...buildEdgeAuthHeaders(text, state.workerId) },
      body: zlib.gzipSync(text),
    }, 10_000);
    const json = res.ok ? await res.json() : null;
    if (!json?.ok || !Array.isArray(json.fresh)) throw new Error(`HTTP ${res.status}`);
    b.newPages = b.newPages.slice(newPages.length);
    b.lastOkAt = Date.now();
    return json;
  } catch (err) {
    b.offUntil = Date.now() + BOARD_RETRY_MS;
    logLine(`BOARD away (${String(err?.message || err).slice(0, 80)}): own memory for ${BOARD_RETRY_MS / 60_000}m`);
    return null;
  }
}

/** Reports the finished pages and draws the next ones. False when the shared list is not answering. */
async function boardNextPages(state) {
  const b = boardOf(state);
  let res = await boardCall(state, { wantPages: true, results: b.results });
  if (res?.needSeeds) {
    b.packId = 0;
    b.results = [];
    b.newPages = [...rehostSeeds(CATEGORY_SEEDS, ASSIGNED_MARKET), ...b.newPages].slice(0, BOARD_NEW_PAGES_MAX);
    res = await boardCall(state, { wantPages: true });
  }
  if (!res) return false;
  b.results = [];
  b.packId = Number(res.packId) || 0;
  b.pages = Array.isArray(res.pages) ? res.pages : [];
  b.market = ASSIGNED_MARKET;
  state.discoveryQueue = [...b.pages];
  b.idleUntil = b.pages.length > 0 ? 0 : Date.now() + BOARD_IDLE_MS;
  logLine(b.pages.length > 0 ? `BOARD pack=${b.packId} pages=${b.pages.length}` : 'BOARD every known page was read recently, waiting for the next one');
  return true;
}

/** Hands unfinished pages back at once (block, pause, stop, other market) so another worker can take them. */
async function boardRelease(state) {
  const b = boardOf(state);
  if (!boardHolds(state)) return;
  await listFlush(state, { force: true });
  await boardCall(state, { release: true, results: b.results });
  b.packId = 0;
  b.pages = [];
  b.results = [];
  state.discoveryQueue = [];
}

/** Asks which of these ASINs nobody took in the last 24 hours, and marks the others as done here too. */
async function boardTakeAsins(state, market, asins, now) {
  const b = boardOf(state);
  if (!boardHolds(state) || b.market !== market || asins.length === 0) return;
  const res = await boardCall(state, { asins });
  if (!Array.isArray(res?.fresh)) return;
  const mine = new Set(res.fresh);
  for (const asin of asins) {
    if (mine.has(asin)) continue;
    state.visited[asin] = now;
    state.detailVisited[detailStateKey(asin, market)] = now;
    b.skipped = Number(b.skipped || 0) + 1;
  }
}

function boardBookPage(state, url, freshCount) {
  const b = boardOf(state);
  if (b.pages.includes(url) && !b.results.some((x) => x.u === url)) b.results.push({ u: url, f: freshCount });
}

// ---------- List pages wait for each other ----------
// Asking the shared list after every page costs one request and up to 50 row writes a page. Up to ten pages wait here
// (two minutes at most) and are asked about together. They live in memory only: after a crash nobody has booked them,
// so the shared list hands the same pages out again.
const LIST_WAIT_PAGES = envInt('LIST_WAIT_PAGES', 10, 1, 20);
const LIST_WAIT_ASINS = 350;
const LIST_WAIT_MS = 120_000;
const listWaits = new WeakMap();

const asinsOnPage = (parsed) => [...parsed.batchItems.map((it) => it.asin), ...parsed.discoveredAsins].filter(Boolean);

async function listArrived(state, url, parsed, now = Date.now()) {
  if (!boardHolds(state) || !boardUsable(state) || boardOf(state).market !== parsed.market) {
    fileListPage(state, url, parsed, now, true);
    return;
  }
  const wait = listWaits.get(state) || { at: now, asins: 0, pages: [] };
  wait.pages.push({ url, parsed });
  wait.asins += asinsOnPage(parsed).length;
  listWaits.set(state, wait);
  await listFlush(state, { now });
}

function listDue(state, now = Date.now()) {
  const wait = listWaits.get(state);
  return Boolean(wait) && (wait.pages.length >= LIST_WAIT_PAGES || wait.asins >= LIST_WAIT_ASINS || now - wait.at >= LIST_WAIT_MS);
}

/** Asks about every waiting page at once, then files them in the order they were read. */
async function listFlush(state, { force = false, now = Date.now() } = {}) {
  const wait = listWaits.get(state);
  if (!wait || (!force && !listDue(state, now))) return 0;
  listWaits.delete(state);
  const byMarket = new Map();
  for (const { parsed } of wait.pages) {
    if (!byMarket.has(parsed.market)) byMarket.set(parsed.market, new Set());
    for (const a of asinsOnPage(parsed)) if (isFreshAsin(a, state, now)) byMarket.get(parsed.market).add(a);
  }
  for (const [market, asins] of byMarket) {
    const list = [...asins];
    for (let i = 0; i < list.length; i += BOARD_ASINS_MAX) await boardTakeAsins(state, market, list.slice(i, i + BOARD_ASINS_MAX), now);
  }
  for (const { url, parsed } of wait.pages) fileListPage(state, url, parsed, now, true);
  return wait.pages.length;
}

/** 'bestsellers/3744461', 'new-releases/kitchen/289742', 's/n:12899361 p2': enough to see in the log which lists are worth their visit. */
function listName(url) {
  const u = new URL(url);
  const n = (/n:(\d+)/.exec(u.searchParams.get('rh') || '') || [])[1];
  const p = u.searchParams.get('pg') || u.searchParams.get('page');
  return `${u.pathname.replace(/^\/(?:gp\/)?/, '').replace(/\/ref=.*$/, '').slice(0, 60)}${n ? `/n:${n}` : ''}${p ? ` p${p}` : ''}`;
}

/** Puts what one page showed into the outbox and the queues. */
function fileListPage(state, targetUrl, parsed, now, isList) {
  // Smart Priority /dp/ Queue: items with boughtPastMonth > 0 or reviewCount >= 50 go FIRST
  const priorityKeys = parsed.batchItems
    .filter((it) => it.asin && (it.boughtPastMonth > 0 || it.reviewCount >= 50))
    .map((it) => `${parsed.market}:${it.asin}`)
    .filter((k) => {
      const a = k.split(':')[1];
      return isFreshAsin(a, state, now) && !state.queue.includes(k);
    });
  const freshAsins = parsed.discoveredAsins
    .map((a) => `${parsed.market}:${a}`)
    .filter((k) => {
      const a = k.split(':')[1];
      return isFreshAsin(a, state, now) && !state.queue.includes(k) && !priorityKeys.includes(k);
    });
  state.queue = [...priorityKeys, ...state.queue, ...freshAsins].slice(0, 2500);
  state.seenNodes = state.seenNodes || {};
  for (const node of (parsed.discoveredNodes || [])) {
    if (!node?.nodeId || !node?.url) continue;
    if (isNonFbaSkip({ url: node.url, category: node.name || '' })) continue;
    if (state.seenNodes[node.nodeId] && now - state.seenNodes[node.nodeId] < 24 * 3600 * 1000) continue;
    if (boardHolds(state)) {
      const b = boardOf(state);
      if (b.newPages.length >= 2000) continue; // no room now: it is found again on the next page that names it
      state.seenNodes[node.nodeId] = now;
      if (!b.newPages.includes(node.url)) b.newPages.push(node.url);
      continue;
    }
    state.seenNodes[node.nodeId] = now;
    if (!state.discoveryQueue.includes(node.url)) {
      const isChildBestseller = /\/gp\/bestsellers\/[^/]+\/\d{5,14}\b/i.test(node.url);
      state.discoveryQueue.splice(isChildBestseller ? 0 : Math.min(3, state.discoveryQueue.length), 0, node.url);
    }
  }
  if (state.discoveryQueue.length > 900) state.discoveryQueue = state.discoveryQueue.slice(0, 900);

  learnNodeNames(state, parsed.nodeNames);
  const ownName = parsed.nodeId ? state.nodeNames[parsed.nodeId] : '';
  if (ownName && parsed.batchItems.some((it) => !it.category)) {
    // The rules for whole categories hold for a name that was learned later, too.
    if (isNonFbaSkip({ category: ownName })) parsed.batchItems = [];
    parsed.batchItems = parsed.batchItems.map((it) => (it.category ? it : { ...it, category: ownName })).filter((it) => !isHalalBlocked({ title: it.title, category: it.category }));
  }

  let batchFresh = 0;
  if (parsed.batchItems.length > 0 && isMarketPinned(parsed.market, state)) {
    const freshBatchItems = parsed.batchItems.filter((it) => isCatalogItemEligible(it) && isFreshAsin(it.asin, state, now) && isPriceInBounds(it.price) && !shouldSkipDeltaPost(it, state, now, parsed.market));
    const detailCandidates = parsed.batchItems.filter((it) => !hasCatalogCategory(it) || isPriceInBounds(it.price));
    const batchAsinKeys = new Set(detailCandidates.map((it) => `${parsed.market}:${it.asin}`));
    state.queue = state.queue.filter((key) => !batchAsinKeys.has(String(key)));
    state.basicQueue = enqueueDetailAsins(state.basicQueue, detailCandidates, parsed.market, state, now, 2500);
    batchFresh = outboxAdd(state, parsed.market, freshBatchItems, now);
    logLine(`BATCH ${parsed.market} ${listName(targetUrl)} shown=${parsed.batchItems.length} items=${freshBatchItems.length} new=${batchFresh} waiting=${state.outbox.rows.length}`);
  }
  if (isList) boardBookPage(state, targetUrl, batchFresh);
  // Yield-based pagination: queue page 2/3 whenever current page yields >= 1 fresh item
  if (parsed.nextPageUrl && batchFresh >= 1 && !state.discoveryQueue.includes(parsed.nextPageUrl)) {
    state.discoveryQueue.splice(Math.min(1, state.discoveryQueue.length), 0, parsed.nextPageUrl);
  }
}

async function postToEndpoint(bodyStr, workerId = '') {
  // Hard R2-only policy: Render v2 sends to the Edge worker and nowhere else.
  // There is NO Vercel/Supabase fallback. Edge failures stay in the pending spool.
  const edgeHeaders = {
    'Content-Type': 'application/json',
    'Content-Encoding': 'gzip',
    ...buildEdgeAuthHeaders(bodyStr, workerId),
  };
  const edgeBody = zlib.gzipSync(bodyStr);
  return fetchWithTimeout(EDGE_INGEST_URL, {
    method: 'POST',
    headers: edgeHeaders,
    body: edgeBody,
  }, 15_000);
}
async function flushPending(maxItems = 5) {
  try {
    if (!fs.existsSync(PENDING_PATH)) return 0;
    const lines = fs.readFileSync(PENDING_PATH, 'utf8').split('\n').filter(Boolean);
    if (lines.length === 0) return 0;
    const batch = lines.slice(0, maxItems);
    const rest = lines.slice(maxItems);
    let sent = 0;
    const failed = [];
    for (const line of batch) {
      let obj = null;
      try { obj = JSON.parse(line); } catch { obj = null; }
      // Legacy spool lines are bare payloads; wrapped lines carry destination + retry metadata.
      const isWrapped = obj && obj.payload && typeof obj.payload === 'object' && Object.prototype.hasOwnProperty.call(obj, 'destination');
      const payloadObj = isWrapped ? obj.payload : obj;
      const payloadLine = isWrapped ? JSON.stringify(payloadObj) : line;
      let status = 0;
      try {
        const r = await postToEndpoint(payloadLine, pendingWorkerId(obj));
        if (r.ok) { sent += 1; continue; }
        status = r.status;
      } catch { /* network failure: keep for retry */ }
      const now = new Date().toISOString();
      const next = {
        destination: PENDING_DESTINATION,
        attempts: (Number(obj?.attempts) || 0) + 1,
        firstAt: obj?.firstAt || obj?.lastAt || now,
        lastAt: now,
        lastStatus: Number(status) || 0,
        payload: payloadObj,
      };
      failed.push(JSON.stringify(next));
    }
    const remaining = [...failed, ...rest];
    if (remaining.length > 0) fs.writeFileSync(PENDING_PATH, `${remaining.join('\n')}\n`, 'utf8');
    else fs.unlinkSync(PENDING_PATH);
    return sent;
  } catch {
    return 0;
  }
}

async function postTelemetry(payload, bufferOnFail = true) {
  let safePayload = payload;
  try {
    if (process.env.DRY_RUN === '1') {
      logLine(`DRY_RUN skip POST kind=${payload?.kind || '?'} asin=${payload?.asin || '-'} market=${payload?.marketplace || '-'}`);
      return { dryRun: true };
    }
    // Render basic lane: keep only basic fields from payload + batch items
    const stripped = { ...payload };
    // For catalog_batch: strip non-basic from each item
    if (Array.isArray(stripped.items)) {
      stripped.items = stripped.items.map((it) => pickBasic({ ...it, marketplace: stripped.marketplace || it.marketplace }));
    } else if (stripped.kind === 'product') {
      // Render basic lane: keep only basic fields plus routing metadata
      const keepMeta = new Set(['kind', 'sourceChannel', 'workerId', 'workerVersion', 'workerRole', 'marketplace']);
      for (const k of Object.keys(stripped)) {
        if (!keepMeta.has(k) && !BASIC_FIELDS.includes(k)) delete stripped[k];
      }
    }
    safePayload = stripped;
    // All Render v2 payload kinds are Edge/R2-only. No Vercel/Supabase route exists for this worker.
    const r = await postToEndpoint(JSON.stringify(stripped), stripped?.workerId || '');
    if (r.ok) {
      globalThis.__lastTelemetryErr = '';
      return await r.json().catch(() => ({}));
    }
    globalThis.__lastTelemetryErr = `http_${r.status}`;
    logLine(`TELEMETRY_ERR kind=${stripped?.kind || '?'} status=${r.status}`);
    if (bufferOnFail && (r.status >= 429 || r.status >= 500)) enqueuePending(stripped, r.status);
    return null;
  } catch (err) {
    globalThis.__lastTelemetryErr = String(err?.message || err || 'err').slice(0, 120);
    logLine(`TELEMETRY_ERR kind=${safePayload?.kind || '?'} err=${globalThis.__lastTelemetryErr}`);
    if (bufferOnFail) enqueuePending(safePayload, 0);
    return null;
  }
}

// ---------- Outbox: many rows, one upload ----------

function normalizeOutbox(raw) {
  const rows = Array.isArray(raw?.rows)
    ? raw.rows.filter((r) => /^[A-Z]{2}$/.test(String(r?.market || '')) && /^[A-Z0-9]{10}$/.test(String(r?.item?.asin || '')))
    : [];
  return { rows, firstAt: rows.length > 0 ? Number(raw?.firstAt) || Date.now() : 0, retryAt: 0 };
}

/** Adds rows. The same ASIN seen twice before an upload becomes one row; newer non-empty fields win. */
function outboxAdd(state, market, items, now = Date.now()) {
  if (!state.outbox || !Array.isArray(state.outbox.rows)) state.outbox = normalizeOutbox(null);
  const box = state.outbox;
  const mkt = String(market || 'US').toUpperCase();
  const at = new Map(box.rows.map((r, i) => [`${r.market}:${r.item.asin}`, i]));
  let added = 0;
  for (const it of Array.isArray(items) ? items : []) {
    const asin = String(it?.asin || '').trim().toUpperCase();
    if (!/^[A-Z0-9]{10}$/.test(asin)) continue;
    const item = pickBasic({ ...it, asin, observedAt: new Date(now).toISOString() });
    const key = `${mkt}:${asin}`;
    if (at.has(key)) {
      const row = box.rows[at.get(key)];
      row.item = { ...row.item, ...item };
    } else {
      at.set(key, box.rows.length);
      box.rows.push({ market: mkt, item });
      added += 1;
    }
    if (state.visited && typeof state.visited === 'object') state.visited[asin] = now;
    recordLastPosted(item, state, now, mkt);
  }
  if (box.rows.length > 0 && !box.firstAt) box.firstAt = now;
  return added;
}

function outboxDue(state, now = Date.now()) {
  const box = state?.outbox;
  if (!box?.rows?.length || Number(box.retryAt || 0) > now) return false;
  return box.rows.length >= UPLOAD_MAX_ITEMS || now - Number(box.firstAt || 0) >= UPLOAD_MAX_AGE_MS;
}

/**
 * Uploads everything waiting, one request per market and at most UPLOAD_MAX_ITEMS rows each.
 * Network and server errors: postTelemetry has already put the rows in pending.jsonl.
 * A refusal (for example a revoked key): rows stay here and are tried again in 5 minutes.
 * One upload runs at a time, so a stop signal can wait for the one already on its way.
 */
let uploadRunning = Promise.resolve();
function outboxFlush(state, options = {}) {
  uploadRunning = uploadRunning.then(() => outboxFlushNow(state, options));
  return uploadRunning;
}

async function outboxFlushNow(state, { force = false, now = Date.now(), post = postTelemetry } = {}) {
  const box = state?.outbox;
  if (!box?.rows?.length || (!force && !outboxDue(state, now))) return { sent: 0, uploads: 0 };
  // Full loads go; what is left over waits for the next one instead of costing an upload of its own.
  const young = !force && now - Number(box.firstAt || 0) < UPLOAD_MAX_AGE_MS;
  const whole = young ? Math.floor(box.rows.length / UPLOAD_MAX_ITEMS) * UPLOAD_MAX_ITEMS : box.rows.length;
  const rows = box.rows.slice(0, whole);
  const rest = box.rows.slice(whole);
  state.outbox = { rows: rest, firstAt: rest.length > 0 ? now : 0, retryAt: 0 };
  const groups = new Map();
  for (const r of rows) {
    if (!groups.has(r.market)) groups.set(r.market, []);
    groups.get(r.market).push(r);
  }
  const refused = [];
  let sent = 0;
  let uploads = 0;
  for (const [market, list] of groups) {
    for (let i = 0; i < list.length; i += UPLOAD_MAX_ITEMS) {
      const chunk = list.slice(i, i + UPLOAD_MAX_ITEMS);
      uploads += 1;
      const res = await post({
        kind: 'catalog_batch',
        sourceChannel: SOURCE_CHANNEL,
        workerId: state.workerId,
        workerVersion: WORKER_VERSION,
        marketplace: market,
        items: chunk.map((r) => r.item),
      });
      if (res) sent += chunk.length;
      else if (/^http_4(?!29)/.test(String(globalThis.__lastTelemetryErr || ''))) refused.push(...chunk);
    }
  }
  if (refused.length > 0) {
    const kept = [...refused, ...state.outbox.rows].slice(-OUTBOX_HOLD_MAX);
    for (const r of refused.slice(0, Math.max(0, refused.length + rest.length - kept.length))) delete state.visited?.[r.item.asin];
    state.outbox = { rows: kept, firstAt: Number(box.firstAt) || now, retryAt: now + OUTBOX_RETRY_MS };
  }
  state.uploadCount = Number(state.uploadCount || 0) + uploads;
  if (sent > 0) {
    state.collectedCount = Number(state.collectedCount || 0) + sent;
    state.lastUploadAt = now;
  }
  logLine(`UPLOAD rows=${rows.length} sent=${sent} requests=${uploads} held=${refused.length} total=${state.collectedCount}`);
  return { sent, uploads };
}

/**
 * A blocked line often gets a normal looking page with no product on it. One such page is nothing, four in a row are a
 * block: reading on only makes the pause longer that follows. Right after a block, two are enough.
 */
const EMPTY_PAGES_MAX = 4;
function isSilentBlock(state, { blocked, html }, isList) {
  if (blocked || !html) return false;
  const shows = isList ? /data-asin="[A-Z0-9]{10}"|\/dp\/[A-Z0-9]{10}/i.test(html) : /id="productTitle"/i.test(html);
  state.emptyStreak = shows ? 0 : Number(state.emptyStreak || 0) + 1;
  if (state.emptyStreak < (state.blockStreak ? 2 : EMPTY_PAGES_MAX)) return false;
  state.emptyStreak = 0;
  return true;
}

/**
 * Small categories have lists without a single product, and they stand side by side: four of them look like a block.
 * One page that always has products tells which it is. Without products there, it is a block and the worker rests as before.
 */
async function lineIsFree(state, host) {
  await sleep(2500 + Math.floor(Math.random() * 1500));
  const { blocked, html } = await fetchAmazon(`https://${host}/gp/bestsellers`, state);
  return !blocked && /data-asin="[A-Z0-9]{10}"|\/dp\/[A-Z0-9]{10}/i.test(html || '');
}

/** What a page came to: as it is, or blocked. */
async function judgePage(state, got, isList, host) {
  if (!isSilentBlock(state, got, isList)) return got;
  if (!(await lineIsFree(state, host))) return { blocked: true, status: 'no_product', html: '' };
  state.blockStreak = 0;
  logLine('EMPTY_LISTS the shop still shows products elsewhere, going on');
  return got;
}

async function sendHeartbeat(state, cfg) {
  state.toldPlace = deliveryOf(state, state.adminControls?.marketPin || ASSIGNED_MARKET).zip;
  try {
    await postTelemetry({
      kind: 'heartbeat',
      sourceChannel: SOURCE_CHANNEL,
      workerId: state.workerId,
      workerVersion: WORKER_VERSION,
      marketplace: ASSIGNED_MARKET,
      status: state.paused ? 'paused' : 'running',
      ...(Number(state.backoffUntil || 0) > Date.now() ? { restUntil: new Date(state.backoffUntil).toISOString() } : {}),
      runId: state.runId,
      collected: Number(state.collectedCount) || 0,
      captchas: Number(state.captchaCount) || 0,
      delivery: deliveryOf(state, state.adminControls?.marketPin || ASSIGNED_MARKET),
      lastError: String(state.lastError || '').slice(0, 160),
    }, false);
  } catch { /* heartbeat failures never stop collection */ }
}

function rehostSeeds(seeds, market) {
  const host = hostForMarket(market);
  return seeds.map((u) => {
    try { const x = new URL(u); x.hostname = host; return x.toString(); } catch { return u; }
  });
}

function applyMarketPin(state, pin) {
  if (!pin) return;
  ASSIGNED_MARKET = pin;
  const host = hostForMarket(pin);
  const keepOrRehost = (arr) =>
    arr
      .map((k) => String(k || ''))
      .filter((s) => {
        if (!s) return false;
        const i = s.indexOf(':');
        if (i <= 0) return true;
        return s.slice(0, i).toUpperCase() === pin.toUpperCase();
      });
  try {
    if (Array.isArray(state?.queue)) {
      state.queue = keepOrRehost(state.queue);
    }
    if (Array.isArray(state?.basicQueue)) {
      const before = state.basicQueue.length;
      state.basicQueue = keepOrRehost(state.basicQueue);
      const dropped = before - state.basicQueue.length;
      if (dropped > 0) logLine(`PIN_PURGE basicQueue dropped=${dropped} kept=${state.basicQueue.length} marketPin=${pin}`);
    }
    if (Array.isArray(state?.discoveryQueue)) {
      state.discoveryQueue = state.discoveryQueue.map((u) => {
        try {
          const x = new URL(u);
          x.hostname = host;
          return x.toString();
        } catch { return u; }
      });
    }
  } catch { /* ignore */ }
}

const EDGE_CONTROLS_URL = `${EDGE_INGEST_URL.replace(/\/worker-ingest\/?$/, '')}/controls/render-v2/`;

// Admin controls poll: Edge R2 control file (render-v2/controls/<workerId>.json).
// Render v2 is R2/Edge-only: no Vercel/Supabase fallback for controls.
async function refreshAdminControls(state, cfg) {
  try {
    const wid = encodeURIComponent(String(state.workerId || '').trim());
    if (!wid) return;
    const headers = buildEdgeAuthHeaders('', state.workerId);
    const sr = await fetchWithTimeout(`${EDGE_CONTROLS_URL}${wid}.json`, { headers }, 8000);
    if (!sr.ok) return;
    const sj = await sr.json().catch(() => null);
    const c = sj?.controls || sj;
    if (!c || typeof c !== 'object') return;
    if (c.pauseUntil !== undefined) state.adminPauseUntil = Number(c.pauseUntil) || 0;
    const ac = state.adminControls || {};
    if (c.disabled !== undefined) ac.disabled = c.disabled === true;
    if (c.marketPin !== undefined) ac.marketPin = c.marketPin ? String(c.marketPin).toUpperCase() : null;
    if (c.batchSize !== undefined) ac.batchSize = Number(c.batchSize) > 0 ? Number(c.batchSize) : null;
    if (c.throttleMs !== undefined) ac.throttleMs = Number(c.throttleMs) > 0 ? Number(c.throttleMs) : null;
    if (c.listShare !== undefined) ac.listShare = cleanShare(c.listShare, null);
    if (c.zipPool !== undefined) {
      // Which of them fit the shop is decided when one is picked.
      const list = (Array.isArray(c.zipPool) ? c.zipPool : String(c.zipPool || '').split(/[,;]+/))
        .map((z) => String(z || '').trim())
        .filter((z) => /^[A-Z0-9][A-Z0-9 .'-]{1,34}[A-Z0-9]$/i.test(z));
      const nextPool = list.length ? [...new Set(list)].slice(0, 20) : null;
      const prevKey = Array.isArray(ac.zipPool) ? ac.zipPool.join(',') : '';
      const nextKey = nextPool ? nextPool.join(',') : '';
      ac.zipPool = nextPool;
      if (prevKey !== nextKey && state.deliveryZipSet) {
        for (const h of Object.keys(state.deliveryZipSet)) delete state.deliveryZipSet[h];
        if (state.deliveryZip) for (const h of Object.keys(state.deliveryZip)) delete state.deliveryZip[h];
        state.deliveryZipTried = {};
      }
    }
    ac.updatedAt = c.updatedAt || null;
    state.adminControls = ac;
    if (cfg) {
      cfg.batchSize = ac.batchSize ? Math.max(10, Math.min(100, ac.batchSize)) : BATCH_SIZE;
      cfg.listShare = ac.listShare || cfg.envListShare || DEFAULT_CONFIG.listShare;
      const jitter = Number(cfg.waitJitterMs) || 0;
      if (ac.throttleMs) cfg.waitBaseMs = Math.max(1_000, Math.min(60_000, ac.throttleMs));
      else if (cfg.envWaitBaseMs) cfg.waitBaseMs = cfg.envWaitBaseMs;
      cfg.waitJitterMs = ac.throttleMs ? Math.min(jitter, 4_000) : (cfg.envWaitJitterMs !== undefined ? cfg.envWaitJitterMs : jitter);
    }
    const desiredMarket = ac.marketPin || (cfg && cfg.baseMarket) || '';
    if (desiredMarket) applyMarketPin(state, desiredMarket);
    if (ac.disabled === true) {
      logLine('ADMIN_DISABLED hard stop requested via Edge control file; exiting');
      await boardRelease(state);
      await outboxFlush(state, { force: true });
      saveState(state);
      try { fs.unlinkSync(LOCK_PATH); } catch { /* ignore */ }
      await sleep(500);
      process.exit(0);
    }
  } catch { /* ignore */ }
}

// Render basic lane: keep only basic fields; marketplace-agnostic fields are per-market
function pickBasic(item) {
  const out = {};
  for (const k of BASIC_FIELDS) {
    if (item[k] !== undefined && item[k] !== null && item[k] !== '') out[k] = item[k];
  }
  // Search cards carry `price`; edge catalog requires offerPrice (or price) to accept a row
  if (out.offerPrice === undefined && Number(item.price) > 0) out.offerPrice = Number(item.price);
  return out;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function resolveEffectiveRole(cfg, state) {
  if (cfg.role && cfg.role !== 'auto') return cfg.role;
  if (state.assignedRole && ['discovery', 'enrichment', 'hybrid', 'specialist'].includes(state.assignedRole)) {
    if (state.assignedRole === 'specialist' && (!cfg.enableHighRisk || Number(state.specialistCooldownUntil || 0) > Date.now())) {
      return 'enrichment';
    }
    return state.assignedRole;
  }
  // Safe default before server auto-role assignment: Enrichment-Heavy Hybrid (25% search / 75% /dp/)
  return 'hybrid';
}

function shouldFetchDiscovery(role, tickCount, queueLen, listShare = DEFAULT_CONFIG.listShare) {
  if (queueLen === 0) return true;
  // Real breadcrumb/browse-node data only lands on /dp/ product pages, so keep the
  // detail side of the mix heavy enough that the /dp/ queue actually drains.
  if (role === 'enrichment') return tickCount % 20 === 0; // 5% discovery, 95% /dp/
  // Evenly spread: at 90 every tenth page is a product page. Worker V2 reads the product pages of what is found here.
  if (role === 'discovery') return Math.floor((tickCount * listShare) / 100) > Math.floor(((tickCount - 1) * listShare) / 100);
  // 'hybrid' (Enrichment-Heavy default): 10% discovery, 90% /dp/
  return tickCount % 10 === 0;
}


async function maybeSelfUpdate(state) {
  // On Render (or in collect-only mode) never self-update: Render manages restarts/redeploys.
  if (process.env.RENDER || process.env.COLLECT_ONLY === '1') return;
  const now = Date.now();
  if (now - Number(state.lastUpdateCheckAt || 0) < 15 * 60 * 1000) return;
  state.lastUpdateCheckAt = now;
  saveState(state);
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), 8000);
    const res = await fetch(`${UPDATE_URL}?current=${WORKER_VERSION}`, { signal: ctrl.signal });
    clearTimeout(t);
    if (!res.ok) return;
    const meta = await res.json().catch(() => null);
    if (!meta || !meta.version || meta.version === WORKER_VERSION || !meta.url) return;
    const dl = await fetch(meta.url);
    if (!dl.ok) return;
    const code = await dl.text();
    if (!code || code.length < 5000) return;
    if (meta.sha256) {
      const hash = crypto.createHash('sha256').update(code, 'utf8').digest('hex');
      if (hash.toLowerCase() !== String(meta.sha256).toLowerCase()) return;
    }
    const newPath = path.join(__dirname, 'worker.mjs.new');
    fs.writeFileSync(newPath, code, 'utf8');
    execFileSync(process.execPath, ['--check', newPath], { stdio: 'ignore' });
    fs.renameSync(newPath, path.join(__dirname, 'worker.mjs'));
    logLine(`AUTO_UPDATE applied ${WORKER_VERSION} -> ${meta.version}, respawning worker`);
    try { fs.unlinkSync(LOCK_PATH); } catch { /* ignore */ }
    try {
      const child = spawn(process.execPath, [path.join(__dirname, 'worker.mjs')], {
        cwd: __dirname,
        detached: true,
        stdio: 'ignore',
        windowsHide: true,
      });
      child.unref();
    } catch { /* fallback to watchdog */ }
    process.exit(0);
  } catch { /* ignore silently */ }
}

let liveState = null;
let liveCfg = null;

function startHealthServer() {
  const port = Number(process.env.PORT || 0);
  if (!port) return;
  const server = http.createServer((req, res) => {
    const pathname = String(req.url || '/').split('?')[0];
    if (pathname === '/' || pathname === '/health') {
      const s = liveState || {};
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        ok: true,
        mode: liveCfg?.collectOnly === false ? 'full' : 'collect-only',
        workerId: s.workerId || '',
        role: liveCfg?.role || '',
        market: ASSIGNED_MARKET,
        tickCount: Number(s.tickCount || 0),
        queue: Array.isArray(s.queue) ? s.queue.length : 0,
        outbox: Array.isArray(s.outbox?.rows) ? s.outbox.rows.length : 0,
        uploads: Number(s.uploadCount || 0),
        lastUploadAt: Number(s.lastUploadAt || 0),
        visited: Object.keys(s.visited || {}).length,
        collectedCount: Number(s.collectedCount || 0),
        pauseWorker: Boolean(liveCfg?.pauseWorker),
        paused: Boolean(s.paused) || Number(s.adminPauseUntil || 0) > Date.now() || s.adminControls?.disabled === true,
        adminPauseUntil: Number(s.adminPauseUntil || 0),
        adminDisabled: s.adminControls?.disabled === true,
        adminMarketPin: s.adminControls?.marketPin || null,
        version: WORKER_VERSION,
        sharedList: s.board ? { on: Number(s.board.offUntil || 0) <= Date.now() && Number(s.board.packId || 0) > 0, pagesLeft: Array.isArray(s.discoveryQueue) ? s.discoveryQueue.length : 0, skipped: Number(s.board.skipped || 0) } : null,
        batchSize: Number(liveCfg?.batchSize || BATCH_SIZE),
        throttleMs: Number(liveCfg?.waitBaseMs || 0),
        heartbeatTick: Number(s.heartbeatTick || 0),
        captchas: Number(s.captchaCount || 0),
        delivery: deliveryOf(s, s.adminControls?.marketPin || ASSIGNED_MARKET),
        runId: s.runId || '',
        lastError: s.lastError || '',
        lastTelemetryErr: String(globalThis.__lastTelemetryErr || ''),
        lastBlockAt: Number(s.lastBlockAt || 0),
        backoffUntil: Number(s.backoffUntil || 0),
        dryRun: Boolean(liveCfg?.dryRun),
        uptimeSec: Math.round(process.uptime()),
      }));
      return;
    }
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('not found');
  });
  server.on('error', (err) => logLine(`HEALTH server error: ${err?.message || err}`));
  server.listen(port, '0.0.0.0', () => logLine(`HEALTH server listening on :${port}`));
}

async function main() {
  const cfg = loadConfig();
  try {
    if (fs.existsSync(LOCK_PATH)) {
      const oldPid = Number(fs.readFileSync(LOCK_PATH, 'utf8').trim());
      if (oldPid && oldPid !== process.pid) {
        try { process.kill(oldPid, 0); return; } catch { /* old process dead */ }
      }
    }
    fs.writeFileSync(LOCK_PATH, String(process.pid), 'utf8');
  } catch { /* ignore */ }
  const state = loadState(cfg);
  liveState = state;
  liveCfg = cfg;
  startHealthServer();
  // The host sends SIGTERM before it stops or restarts the service: send what is waiting first.
  let stopping = false;
  const stop = async (signal) => {
    if (stopping) return;
    stopping = true;
    logLine(`STOP ${signal} outbox=${state.outbox?.rows?.length || 0}`);
    const sendAll = async () => {
      await listFlush(state, { force: true }); // its rows go into the outbox first
      await Promise.all([outboxFlush(state, { force: true }), boardRelease(state)]);
    };
    await Promise.race([sendAll(), sleep(10_000)]);
    saveState(state);
    try { fs.unlinkSync(LOCK_PATH); } catch { /* ignore */ }
    process.exit(0);
  };
  process.on('SIGTERM', () => { void stop('SIGTERM'); });
  process.on('SIGINT', () => { void stop('SIGINT'); });
  logLine(`BOOT mode=${cfg.collectOnly ? 'COLLECT_ONLY' : 'FULL'} workerId=${state.workerId} role=${cfg.role} market=${ASSIGNED_MARKET} pollEvery=${cfg.pollEveryTicks} dryRun=${cfg.dryRun}`);
  // Load dashboard controls immediately on boot so disabled/pause/market pin apply before the first request.
  await refreshAdminControls(state, cfg);
  while (true) {
    const now = Date.now();

    // Admin controls: env PAUSE_WORKER=1, PAUSE_WORKER_UNTIL (epoch ms), dashboard pause deadline, or disabled flag
    const adminDisabled = state.adminControls?.disabled === true;
    const pausedNow = Boolean(cfg.pauseWorker)
      || adminDisabled
      || (Number(cfg.pauseUntil) || 0) > now
      || (Number(state.adminPauseUntil) || 0) > now;
    if (pausedNow) {
      if (!state.paused || state.pausedReason !== (adminDisabled ? 'disabled' : 'paused')) {
        state.paused = true;
        state.pausedReason = adminDisabled ? 'disabled' : 'paused';
        await outboxFlush(state, { force: true });
        await boardRelease(state);
        saveState(state);
        logLine(`PAUSED by admin env=${cfg.pauseWorker ? 'PAUSE_WORKER' : adminDisabled ? 'DISABLED' : 'deadline'} until=${Math.max(Number(cfg.pauseUntil) || 0, Number(state.adminPauseUntil) || 0)}`);
        await sendHeartbeat(state, cfg);
      }
      state.heartbeatTick = Number(state.heartbeatTick || 0) + 1;
      if (state.heartbeatTick % 5 === 0) await sendHeartbeat(state, cfg);
      await sleep(60_000);
      await refreshAdminControls(state, cfg);
      continue;
    }
    if (state.paused) {
      state.paused = false;
      state.pausedReason = '';
      saveState(state);
      logLine('RESUMED by admin');
      await sendHeartbeat(state, cfg);
    }
    // Read the Edge control file (pause, disabled, market pin, speed) once a minute, not on every page:
    // 20 workers asking on every page would use the whole free daily request allowance.
    if (now - Number(state.lastControlsAt || 0) >= CONTROLS_EVERY_MS) {
      state.lastControlsAt = now;
      await refreshAdminControls(state, cfg);
    }

    if (listDue(state, now)) await listFlush(state, { now });
    if (outboxDue(state, now)) await outboxFlush(state, { now });

    if (Number(state.backoffUntil || 0) > now) {
      await sleep(Math.min(60_000, state.backoffUntil - now));
      continue;
    }

    // The shop takes the address a little after the start: the admin hears it then, not five minutes later.
    if (now - Number(state.lastHeartbeatAt || 0) >= 300_000 || deliveryOf(state, state.adminControls?.marketPin || ASSIGNED_MARKET).zip !== (state.toldPlace ?? '')) {
      state.lastHeartbeatAt = now;
      await sendHeartbeat(state, cfg);
    }

    state.tickCount = Number(state.tickCount || 0) + 1;

    // Every 80 requests, take a natural 2-minute human break
    if (state.tickCount % 80 === 0) {
      await listFlush(state, { force: true });
      await outboxFlush(state, { force: true });
      saveState(state);
      await sleep(120_000);
    }

    const todayIso = new Date().toISOString().slice(0, 10);
    if (state.dailyStatsDay !== todayIso) {
      state.dailyStatsDay = todayIso;
      state.dailyStockProbes = 0;
      state.dailyOffersAjax = 0;
      state.dailyReviews = 0;
    }

    const effectiveRole = resolveEffectiveRole(cfg, state);

    // Drop records that are past the 24-hour rule so memory and state.json stay small
    if (!process.env.RENDER && !process.env.WORKER_DISABLE_SELF_UPDATE && state.tickCount % 30 === 2) await maybeSelfUpdate(state);
    if (state.tickCount % 100 === 0) {
      pruneSeen(state, now);
    }

    let targetUrl = '';
    let isBasicDetail = false;
    let detailPage = ''; // the product this turn opens
    const pendingAsins = state.queue.length + state.basicQueue.length;
    let doDiscovery = !cfg.collectOnly && shouldFetchDiscovery(effectiveRole, state.tickCount, pendingAsins, cfg.listShare);
    if (doDiscovery) {
      if (boardHolds(state) && boardOf(state).market !== ASSIGNED_MARKET) await boardRelease(state);
      // The last pages of this turn may still wait for their answer, and bring their own next pages.
      if (!state.discoveryQueue.length) await listFlush(state, { force: true });
      if (boardUsable(state) && (!state.discoveryQueue.length || !boardHolds(state))) {
        const idle = Number(boardOf(state).idleUntil || 0) > now;
        if (!idle) await boardNextPages(state);
        if (idle || (boardUsable(state) && !state.discoveryQueue.length)) {
          if (!pendingAsins) { await sleep(30_000); continue; }
          doDiscovery = false; // no list page is due anywhere: read a waiting product page instead
        }
      }
    }
    if (doDiscovery) {
      if (!state.discoveryQueue.length) boardOf(state).packId = 0;
      if (!state.discoveryQueue.length) state.discoveryQueue = ownSeedOrder(rehostSeeds(CATEGORY_SEEDS, ASSIGNED_MARKET), state.workerId);
      targetUrl = state.discoveryQueue.shift();
    } else {
      if (!state.queue.length && !state.basicQueue.length) {
        // Collect-only: no local ASINs are available; wait for the next control cycle.
        saveState(state);
        await sleep(5_000);
        continue;
      }
      isBasicDetail = state.basicQueue.length > 0;
      const raw = String((isBasicDetail ? state.basicQueue : state.queue).shift() || '');
      const [mPart, aPart] = raw.includes(':') ? raw.split(':') : ['US', raw];
      if (!/^[A-Z]{2}$/.test(mPart) || !/^[A-Z0-9]{10}$/.test(aPart)) continue;
      if (isBasicDetail && !shouldCollectBasicDetail(aPart, state, now, mPart)) continue;
      if (!isMarketPinned(mPart, state)) {
        const cj = state.claimedJobs?.[`${mPart}:${aPart}`];
        if (cj) { await completeEdgeQueueJob(cj, 'skip'); delete state.claimedJobs[`${mPart}:${aPart}`]; }
        logLine(`PIN skip ${raw} (marketPin=${state.adminControls?.marketPin})`);
        continue;
      }
      targetUrl = `https://${hostForMarket(mPart)}/dp/${aPart}`;
      detailPage = detailStateKey(aPart, mPart);
    }

    const activeClaim = (() => {
      const { pathname } = new URL(targetUrl);
      const m = /\/(?:dp|gp\/product)\/([A-Z0-9]{10})/i.exec(pathname);
      if (!m) return null;
      const a = m[1].toUpperCase();
      const mk = marketFromHost(new URL(targetUrl).hostname);
      return state.claimedJobs?.[`${mk}:${a}`] || null;
    })();
    const claimKey = activeClaim ? `${activeClaim.market}:${activeClaim.asin}` : '';
    let claimStatus = activeClaim ? 'error' : '';

    // Warm up host cookies once if empty before hitting /dp/ pages
    const targetHost = new URL(targetUrl).hostname;
    if (!cookieHeader(state, targetHost)) {
      const warm = await fetchAmazon(`https://${targetHost}/gp/bestsellers`, state);
      if (!warm.blocked && warm.html) await ensureDeliveryAddress(state, targetHost, warm.html);
      await sleep(2500 + Math.floor(Math.random() * 2000));
    } else if (wantsAddress(state, targetHost)) {
      await ensureDeliveryAddress(state, targetHost);
    }

    const got = await fetchAmazon(targetUrl, state);
    const { blocked, status, html } = await judgePage(state, got, doDiscovery, targetHost);
    if (blocked) {
      state.blockStreak = Number(state.blockStreak || 0) + 1;
      state.lastBlockAt = Date.now();
      if (state.cookies?.[targetHost]) delete state.cookies[targetHost];
      if (state.deliveryZipSet?.[targetHost]) delete state.deliveryZipSet[targetHost];
      if (state.deliveryZip?.[targetHost]) delete state.deliveryZip[targetHost];
      if (state.deliveryZipTried?.[targetHost]) delete state.deliveryZipTried[targetHost];
      const waitMs = state.blockStreak === 1
        ? 5 * 60_000 + Math.floor(Math.random() * 30_000)
        : state.blockStreak === 2
          ? 20 * 60_000 + Math.floor(Math.random() * 60_000)
          : state.blockStreak === 3
            ? 60 * 60_000 + Math.floor(Math.random() * 120_000)
            : Math.min(6 * 60 * 60_000, 2 * 60 * 60_000 * (state.blockStreak - 2));
      state.lastError = `block:${status}:streak=${state.blockStreak}:wait=${Math.round(waitMs / 60_000)}m`;
      state.backoffUntil = Date.now() + waitMs;
      if (activeClaim) claimStatus = 'captcha';
      await boardRelease(state);
      logLine(`BLOCK (${status}) on ${targetUrl} | streak=${state.blockStreak} | wait=${Math.round(waitMs / 1000)}s`);
      await outboxFlush(state, { force: true });
      saveState(state);
      await sendHeartbeat(state, cfg); // tells the admin how long it rests
      continue;
    }

    if (html) {
      if (!state.emptyStreak) state.blockStreak = 0; // only a page with products says the line is free again
      state.netErrStreak = 0;
      const parsed = parsePage(targetUrl, html);
      if (isBasicDetail && parsed.product) {
        parsed.product = applyDetailCategoryFallback(parsed.product, state, parsed.market);
      }
      if (doDiscovery) await listArrived(state, targetUrl, parsed, now);
      else fileListPage(state, targetUrl, parsed, now, false);
      await flushPending(3);
      if (parsed.product && hasCatalogCategory(parsed.product) && !isNonFbaSkip({ asin: parsed.product.asin, category: parsed.product.category, title: parsed.product.title })
        && isMarketPinned(parsed.market, state)
        && shouldCollectBasicDetail(parsed.product.asin, state, now, parsed.market)
        && isPriceInBounds(parsed.product.price)
        && !shouldSkipDeltaPost(parsed.product, state, now, parsed.market)
        && !isHalalBlocked({
          title: parsed.product.title,
          bullets: parsed.product.bulletTexts,
          description: parsed.product.description,
          category: parsed.product.category,
          categoryPath: parsed.product.categoryPath,
        })) {
        // Optional High-Risk Child Variation Crawl (OFF by default)
        if (cfg.enableHighRisk && cfg.enableChildCrawl && Array.isArray(parsed.product.childAsins)) {
          for (const ca of parsed.product.childAsins.slice(0, 3)) {
            const key = `${parsed.market}:${ca}`;
            if (!state.visited[ca] && !state.queue.includes(key)) state.queue.push(key);
          }
        }
        outboxAdd(state, parsed.market, [parsed.product], now);
        const detailKey = detailStateKey(parsed.product.asin, parsed.market);
        if (hasRequiredBasicDetails(parsed.product)) {
          state.detailVisited[detailKey] = now;
          delete state.detailAttempted[detailKey];
        } else {
          state.detailAttempted[detailKey] = now;
        }
        if (activeClaim) claimStatus = 'ok';
        logLine(`PRODUCT[${effectiveRole}] ${parsed.market}:${parsed.product.asin} price=${parsed.product.price || 0} bsr=${parsed.product.bsr || 0} sub=${parsed.product.subBsr || 0} node=${parsed.product.browseNodeId || '-'} cat="${parsed.product.category || '-'}" rating=${parsed.product.rating || 0} rev=${parsed.product.reviewCount || 0} bought=${parsed.product.boughtPastMonth ?? 'null'} stock=${parsed.product.stockStatus || '-'}`);
      } else if (parsed.product) {
        // Filtered items are marked to prevent repeated attempts; missing basics remain retryable.
        if (!hasCatalogCategory(parsed.product)) {
          state.detailAttempted[detailStateKey(parsed.product.asin, parsed.market)] = now;
        }
        if (isNonFbaSkip({ asin: parsed.product.asin, category: parsed.product.category, title: parsed.product.title })
          || !isPriceInBounds(parsed.product.price)
          || isHalalBlocked({ title: parsed.product.title, category: parsed.product.category, categoryPath: parsed.product.categoryPath })) {
          state.deadAsins = state.deadAsins || {};
          state.deadAsins[detailStateKey(parsed.product.asin, parsed.market)] = now;
        }
        if (isNonFbaSkip({ asin: parsed.product.asin, category: parsed.product.category, title: parsed.product.title })
          || !isPriceInBounds(parsed.product.price)
          || isHalalBlocked({ title: parsed.product.title, category: parsed.product.category, categoryPath: parsed.product.categoryPath })) {
          state.detailAttempted[detailStateKey(parsed.product.asin, parsed.market)] = now;
        }
        if (activeClaim) claimStatus = 'ok';
      } else if (isBasicDetail) {
        state.detailAttempted[detailPage] = now;
      } else if (activeClaim) {
        // Page fetched fine but skipped (halal / non-FBA / price / not fresh): do not retry on the queue.
        claimStatus = 'ok';
      }
    } else {
      if (doDiscovery && typeof status === 'number') boardBookPage(state, targetUrl, 0);
      if (isBasicDetail && status !== 404 && status >= 400 && !['TypeError', 'AbortError', 'err'].includes(status)) {
        state.detailAttempted[detailPage] = now;
      }
      if (status === 404) {
        const deadM = /\/dp\/([A-Z0-9]{10})/i.exec(targetUrl);
        if (deadM) {
          const da = deadM[1].toUpperCase();
          state.visited[da] = now;
          if (!state.deadAsins) state.deadAsins = {};
          state.deadAsins[detailStateKey(da, marketFromHost(new URL(targetUrl).hostname))] = now;
          state.detailAttempted[detailStateKey(da, marketFromHost(new URL(targetUrl).hostname))] = now;
          const deadKeys = Object.keys(state.deadAsins);
          if (deadKeys.length > 5000) delete state.deadAsins[deadKeys[0]];
        }
        if (activeClaim) claimStatus = 'ok'; // dead ASIN: drop from queue
      }
      if (status === 'TypeError' || status === 'AbortError' || status === 'err') {
        state.netErrStreak = Number(state.netErrStreak || 0) + 1;
        if (state.netErrStreak >= 3) {
          logLine(`NET_CIRCUIT_OPEN streak=${state.netErrStreak} pause=120s`);
          saveState(state);
          await sleep(120_000);
          continue;
        }
      }
      logLine(`EMPTY (${status}) on ${targetUrl}`);
    }

    if (activeClaim) {
      const finalStatus = claimStatus || 'error';
      await completeEdgeQueueJob(activeClaim, finalStatus);
      if (state.claimedJobs?.[claimKey]) delete state.claimedJobs[claimKey];
    }

    await outboxFlush(state);
    saveState(state);
    // Adaptive Auto-Throttle: 40-52s if a block occurred in the last 10 mins, else env-configurable (default 14-18s)
    const recentBlock = (Date.now() - Number(state.lastBlockAt || 0)) < 10 * 60 * 1000;
    const baseWait = recentBlock ? 40_000 : (Number(cfg.waitBaseMs) || 14_000);
    const jitter = recentBlock ? 12_000 : (Number(cfg.waitJitterMs) || 4_000);
    await sleep(baseWait + Math.floor(Math.random() * jitter));
  }
}

const __workerEntry = process.argv[1] ? path.resolve(process.argv[1]) : '';
if (__workerEntry && __workerEntry.toLowerCase() === fileURLToPath(import.meta.url).toLowerCase()) {
  void main().catch((err) => {
    logLine(`FATAL: ${err?.message || err}`);
    process.exit(1);
  });
}

export {
  isHalalBlocked,
  isPriceInBounds,
  isMarketPinned,
  isFreshAsin,
  isFreshDetailAsin,
  detailStateKey,
  shouldCollectBasicDetail,
  hasRequiredBasicDetails,
  hasCatalogCategory,
  isCatalogItemEligible,
  applyDetailCategoryFallback,
  enqueueDetailAsins,
  shouldSkipDeltaPost,
  recordLastPosted,
  parsePage,
  extractCategoryNodes,
  ensureDeliveryAddress,
  deliveryOf,
  learnNodeNames,
  pickBasic,
  normalizeOutbox,
  outboxAdd,
  outboxDue,
  outboxFlush,
  pruneSeen,
  UPLOAD_MAX_ITEMS,
  UPLOAD_MAX_AGE_MS,
  shouldFetchDiscovery,
  isSilentBlock,
  judgePage,
  listArrived,
  listDue,
  listFlush,
  CATEGORY_SEEDS,
  claimEdgeQueueJobs,
  completeEdgeQueueJob,
};

