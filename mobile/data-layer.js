/**
 * Offline data layer for the Drehem Visualizer PWA.
 *
 * Intercepts fetch() calls to /api/* and serves pre-computed static
 * JSON files from data/.  Tablet annotations are chunked by 3-digit
 * ID prefix and cached in memory after first load.
 *
 * Include this BEFORE app.js.
 */

const _originalFetch = window.fetch.bind(window);
const _chunkCache = {};
let _chunksManifest = null;
let _indexCache = null;

window.fetch = async function (url, opts) {
  const path = typeof url === 'string' ? url : url.url;
  if (path.includes('/api/')) {
    return _handleApi(path);
  }
  return _originalFetch(url, opts);
};

function _jsonResponse(data) {
  return new Response(JSON.stringify(data), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  });
}

async function _loadJson(path) {
  const res = await _originalFetch(path);
  if (!res.ok) throw new Error(`Failed to load ${path}: ${res.status}`);
  return res.json();
}

async function _ensureManifest() {
  if (!_chunksManifest) {
    _chunksManifest = await _loadJson('data/chunks.json');
  }
  return _chunksManifest;
}

async function _ensureIndex() {
  if (!_indexCache) {
    _indexCache = await _loadJson('data/index.json');
  }
  return _indexCache;
}

function _findChunkPrefix(tabletId) {
  return tabletId.substring(0, 3);
}

async function _loadChunk(prefix) {
  if (_chunkCache[prefix]) return _chunkCache[prefix];
  try {
    const data = await _loadJson(`data/tablets/${prefix}.json`);
    _chunkCache[prefix] = data;
    return data;
  } catch (e) {
    console.warn(`Chunk ${prefix} not found`);
    _chunkCache[prefix] = {};
    return {};
  }
}

async function _loadTablet(tabletId) {
  const prefix = _findChunkPrefix(tabletId);
  const chunk = await _loadChunk(prefix);
  return chunk[tabletId] || null;
}

async function _handleApi(path) {
  const clean = path.replace(/.*\/api\//, '');

  if (clean === 'index') {
    const data = await _ensureIndex();
    return _jsonResponse(data);
  }

  if (clean === 'stats') {
    const data = await _loadJson('data/stats.json');
    return _jsonResponse(data);
  }

  if (clean.startsWith('tablet/')) {
    const id = clean.split('/')[1];
    const data = await _loadTablet(id);
    if (data) return _jsonResponse(data);
    return new Response('Not found', { status: 404 });
  }

  if (clean.startsWith('random')) {
    const index = await _ensureIndex();
    const pick = index[Math.floor(Math.random() * index.length)];
    const data = await _loadTablet(pick.id);
    if (data) return _jsonResponse(data);
    return new Response('Not found', { status: 404 });
  }

  if (clean === 'timeline') {
    const data = await _loadJson('data/timeline.json');
    return _jsonResponse(data);
  }

  if (clean.startsWith('animals_timeline')) {
    const data = await _loadJson('data/animals.json');
    return _jsonResponse(data);
  }

  if (clean.startsWith('recipients_timeline')) {
    const params = new URLSearchParams(clean.includes('?') ? clean.split('?')[1] : '');
    const lens = params.get('lens') || 'deity';
    const filemap = {
      deity: 'data/recipients_deity.json',
      destcat: 'data/recipients_destcat.json',
      destination: 'data/recipients_destination.json',
    };
    const file = filemap[lens] || filemap.deity;
    const data = await _loadJson(file);
    return _jsonResponse(data);
  }

  if (clean.startsWith('animals_cell')) {
    const params = new URLSearchParams(clean.includes('?') ? clean.split('?')[1] : '');
    const animal = params.get('animal') || '';
    const period = params.get('period') || '';
    const gran = params.get('granularity') || 'year';

    const timeline = await _loadJson('data/animals.json');
    const row = (timeline.animals || []).find(a => a.name === animal);
    if (!row) return _jsonResponse({ animal, period, granularity: gran, total_count: 0, total_tablets: 0, tablets: [] });

    const key = gran === 'month' ? period : period;
    const cells = gran === 'month' ? (row.by_month || {}) : (row.by_period || {});
    const tabletIds = cells[key] ? (cells[key].tablets || []) : [];

    const tablets = [];
    for (const tid of tabletIds.slice(0, 50)) {
      const t = await _loadTablet(typeof tid === 'string' ? tid : tid.id);
      if (t) {
        const entry = typeof tid === 'string'
          ? { id: tid, count: 0 }
          : tid;
        tablets.push({
          id: entry.id || tid,
          designation: t.designation || '',
          count: entry.count || 0,
          transaction_type: t.extraction?.transaction_type || '',
        });
      }
    }

    return _jsonResponse({
      animal,
      period,
      granularity: gran,
      total_count: tablets.reduce((s, t) => s + (t.count || 0), 0),
      total_tablets: tablets.length,
      tablets,
    });
  }

  console.warn('Unhandled API route:', clean);
  return new Response('Not found', { status: 404 });
}

/**
 * Pre-download all tablet chunks for full offline use.
 * Calls progressCb(loaded, total) after each chunk.
 * Returns total bytes fetched (approximate, from Content-Length headers).
 */
async function downloadAllChunks(progressCb) {
  const manifest = await _ensureManifest();
  const prefixes = Object.keys(manifest);
  const total = prefixes.length;
  let loaded = 0;

  for (const prefix of prefixes) {
    if (!_chunkCache[prefix]) {
      await _loadChunk(prefix);
    }
    loaded++;
    if (progressCb) progressCb(loaded, total);
  }

  if ('caches' in self) {
    const cache = await caches.open('drehem-v3');
    for (const prefix of prefixes) {
      const url = new URL(`data/tablets/${prefix}.json`, location.href).href;
      const existing = await cache.match(url);
      if (!existing) {
        const res = await _originalFetch(`data/tablets/${prefix}.json`);
        if (res.ok) await cache.put(url, res);
      }
    }
  }

  return total;
}
