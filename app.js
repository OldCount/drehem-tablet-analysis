const API = '';
let tabletIndex = [], filteredIndex = [], currentTabletId = null, currentData = null;
let currentFilterIdx = -1, activeRoleFilters = new Set(), filterTx = '', filterConf = '';
let corpusStats = null;
let timelineData = null;
let animalsData = null;
let isolatedCategory = null;
let currentLang = 'en';

// Pinned tablets (persisted via localStorage)
let pinnedTablets = JSON.parse(localStorage.getItem('pinnedTablets') || '[]');

function savePins() {
  localStorage.setItem('pinnedTablets', JSON.stringify(pinnedTablets));
  renderPinnedList();
}

function togglePin(id) {
  const idx = pinnedTablets.indexOf(id);
  if (idx >= 0) pinnedTablets.splice(idx, 1);
  else pinnedTablets.push(id);
  savePins();
  // Re-render current tablet to update button state
  if (currentData && currentData.tablet_id === id) {
    renderTablet(currentData);
    renderPanel(currentData);
  }
}

function renderPinnedList() {
  const section = document.getElementById('pinnedSection');
  const list = document.getElementById('pinnedList');
  if (!pinnedTablets.length) { section.style.display = 'none'; return; }
  section.style.display = '';
  list.innerHTML = pinnedTablets.map(id => {
    const info = tabletIndex.find(t => t.id === id);
    const label = info ? `${info.designation || ''}` : '';
    return `<div class="pinned-item" onclick="Router.goto({view:'tablet',id:'${id}'})">
          <span class="pin-id">P${id}</span>
          <span style="font-size:10px;color:var(--text-dim);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(label)}</span>
          <span class="pin-remove" onclick="event.stopPropagation();togglePin('${id}')">&times;</span>
        </div>`;
  }).join('');
}

const ROLE_LABELS = {
  numeral: 'Numeral', animal: 'Animal', qualifier: 'Qualifier', person: 'Person',
  transaction: 'Transaction', month: 'Month', deity: 'Deity', role_marker: 'Role Marker',
  summary_marker: 'Total', structural_keyword: 'Structural', damage: 'Damaged',
  measure: 'Non-Animal', title: 'Title', year_text: 'Year Name', glossary_term: 'Glossary Term'
};

const ROLE_COLORS_NORMAL = {
  numeral: '#ff9f43', animal: '#00d68f', qualifier: '#85e0c8', person: '#c084fc',
  transaction: '#ff6b81', month: '#4bcffa', deity: '#ffd32a', role_marker: '#22d3ee',
  summary_marker: '#f7b731', damage: '#5a5a6a', measure: '#8899aa', structural_keyword: '#4a9eff',
  title: '#f0abfc', year_text: '#a3a3a3', glossary_term: '#b2bec3'
};

const ROLE_COLORS_CB = {
  numeral: '#e69f00', animal: '#0072b2', qualifier: '#56b4e9', person: '#cc79a7',
  transaction: '#d55e00', month: '#009e73', deity: '#f0e442', role_marker: '#38bdf8',
  summary_marker: '#e69f00', damage: '#888', measure: '#999', structural_keyword: '#4a9eff',
  title: '#cc79a7', year_text: '#aaa', glossary_term: '#adb5bd'
};

let ROLE_COLORS = ROLE_COLORS_NORMAL;
const LEGEND_ROLES = ['numeral', 'animal', 'qualifier', 'person', 'title', 'transaction', 'month', 'deity', 'role_marker', 'summary_marker', 'structural_keyword', 'damage', 'measure', 'glossary_term'];

// router
// Hash-based history routing. Every drill-in (year, month, animal cell,
// tablet) lives in the URL, so back/forward traverse the navigation
// history within timelines as well as between tablets.
//   #t/<id>                          tablet view
//   #stats                           corpus stats
//   #tl, #tl/o/<name>, #tl/p/<period>             officials timeline
//   #an, #an/a/<name>, #an/p/<period>/<gran>      animals timeline
//   #an/c/<animal>/<period>/<gran>                cell drill-down
//   bare P<digits>                   legacy tablet route (kept for old links)
const Router = {
  parse(hash) {
    const h = (hash || '').replace(/^#/, '');
    if (!h) return { view: 'home' };
    if (/^P?\d+$/i.test(h)) return { view: 'tablet', id: h.replace(/^P/i, '') };
    const parts = h.split('/').map(s => { try { return decodeURIComponent(s); } catch (e) { return s; } });
    switch (parts[0]) {
      case 't': return parts[1] ? { view: 'tablet', id: parts[1] } : { view: 'home' };
      case 'stats': return { view: 'stats' };
      case 'tl':
        if (parts[1] === 'o' && parts[2]) return { view: 'tl-official', name: parts[2] };
        if (parts[1] === 'p' && parts[2]) return { view: 'tl-period', period: parts[2] };
        return { view: 'tl' };
      case 'an':
        if (parts[1] === 'a' && parts[2]) return { view: 'an-animal', name: parts[2] };
        if (parts[1] === 'p' && parts[2]) return { view: 'an-period', period: parts[2], gran: parts[3] || 'year' };
        if (parts[1] === 'c' && parts[2] && parts[3]) return { view: 'an-cell', animal: parts[2], period: parts[3], gran: parts[4] || 'year' };
        return { view: 'an' };
    }
    return { view: 'home' };
  },
  encode(s) {
    const e = encodeURIComponent;
    switch (s.view) {
      case 'home': return '';
      case 'tablet': return `t/${e(s.id)}`;
      case 'stats': return 'stats';
      case 'tl': return 'tl';
      case 'tl-official': return `tl/o/${e(s.name)}`;
      case 'tl-period': return `tl/p/${e(s.period)}`;
      case 'an': return 'an';
      case 'an-animal': return `an/a/${e(s.name)}`;
      case 'an-period': return `an/p/${e(s.period)}/${s.gran || 'year'}`;
      case 'an-cell': return `an/c/${e(s.animal)}/${e(s.period)}/${s.gran || 'year'}`;
    }
    return '';
  },
  goto(state, opts) {
    const target = '#' + this.encode(state);
    if (opts && opts.replace) history.replaceState(state, '', target);
    else if (window.location.hash !== target) history.pushState(state, '', target);
    this.apply(state);
  },
  async apply(state) {
    const app = document.getElementById('app');
    const inAnimals = app && app.classList.contains('animals-mode');
    const inTimeline = app && app.classList.contains('timeline-mode') && !inAnimals;
    switch (state.view) {
      case 'home':
        if (app) app.classList.remove('timeline-mode', 'animals-mode');
        currentTabletId = null;
        { const main = document.getElementById('mainContent'); if (main) main.innerHTML = ''; }
        break;
      case 'tablet':
        if (currentTabletId !== state.id) await loadTablet(state.id);
        break;
      case 'stats':
        renderCorpusStats();
        break;
      case 'tl':
        if (!inTimeline) await renderTimelineView();
        tlSelectOfficial(null);
        break;
      case 'tl-official':
        if (!inTimeline) await renderTimelineView();
        tlSelectOfficial(state.name);
        break;
      case 'tl-period':
        if (!inTimeline) await renderTimelineView();
        tlShowPeriodSummary(state.period);
        break;
      case 'an':
        if (!inAnimals) await renderAnimalsView();
        avSelectAnimal(null);
        break;
      case 'an-animal':
        if (!inAnimals) await renderAnimalsView();
        avSelectAnimal(state.name);
        break;
      case 'an-period':
        if (!inAnimals) await renderAnimalsView();
        avShowPeriodSummary(state.period, state.gran);
        break;
      case 'an-cell':
        if (!inAnimals) await renderAnimalsView();
        avShowCellDrilldown(state.animal, state.period, state.gran);
        break;
    }
  },
};
window.addEventListener('popstate', () => Router.apply(Router.parse(window.location.hash)));

// init
async function loadIndex() {
  try {
    const [iRes, sRes] = await Promise.all([fetch(`${API}/api/index`), fetch(`${API}/api/stats`)]);
    tabletIndex = await iRes.json();
    corpusStats = await sRes.json();
    applyFilters();
    renderPinnedList();
    const ws = document.getElementById('welcomeStats');
    if (ws && corpusStats) {
      ws.innerHTML = `
            <div class="welcome-stat"><div class="ws-value">${corpusStats.total_tablets.toLocaleString()}</div><div class="ws-label">Tablets</div></div>
            <div class="welcome-stat"><div class="ws-value">${corpusStats.total_animals.toLocaleString()}</div><div class="ws-label">Animals</div></div>
            <div class="welcome-stat"><div class="ws-value">${Math.round((corpusStats.by_confidence.high || 0) / corpusStats.total_tablets * 100)}%</div><div class="ws-label">High Confidence</div></div>
          `;
    }
    Router.apply(Router.parse(window.location.hash));
  } catch (e) {
    document.getElementById('tabletList').innerHTML = '<p style="color:#ff6b81;padding:10px;">Server not running? Start with: python tablet_visualizer.py</p>';
  }
}

// filtering
function applyFilters() {
  let q = document.getElementById('searchInput').value.toLowerCase().trim();
  if (q.startsWith('p')) q = q.substring(1); // Standardize search queries starting with P
  filteredIndex = tabletIndex.filter(t => {
    if (filterTx && t.tx !== filterTx) return false;
    if (filterConf && t.confidence !== filterConf) return false;
    if (q) return t.id.includes(q) || (t.designation || '').toLowerCase().includes(q);
    return true;
  });
  document.getElementById('sidebarCount').textContent = `${filteredIndex.length} tablets`;
  renderTabletList();
}

function renderTabletList() {
  const list = document.getElementById('tabletList');
  const show = filteredIndex.slice(0, 150);
  list.innerHTML = show.map(t => `
        <div class="tablet-item ${t.id === currentTabletId ? 'active' : ''}" data-id="${t.id}">
          <div class="tid"><span class="confidence-dot ${t.confidence}"></span>P${t.id}</div>
          <div class="meta">${t.tx || '—'} · ${t.animals} · ${t.date || '—'}</div>
        </div>`).join('');
  if (filteredIndex.length > 150) list.innerHTML += `<div style="padding:6px;color:var(--text-dim);font-size:10px;text-align:center;">150 of ${filteredIndex.length}</div>`;
  list.querySelectorAll('.tablet-item').forEach(el => el.addEventListener('click', () => Router.goto({ view: 'tablet', id: el.dataset.id })));
}

// tablet loading
async function loadTablet(id) {
  // restore 3-pane layout when coming back from a full-width view
  const app = document.getElementById('app');
  app.classList.remove('timeline-mode');
  app.classList.remove('animals-mode');
  currentTabletId = id;
  currentFilterIdx = filteredIndex.findIndex(t => t.id === id);
  document.getElementById('mainContent').innerHTML = `<div class="loading"><div class="spinner"></div> Loading tablet...</div>`;
  renderTabletList();
  try {
    const res = await fetch(`${API}/api/tablet/${id}`);
    currentData = await res.json();
    renderTablet(currentData);
    renderPanel(currentData);
  } catch (e) {
    document.getElementById('mainContent').innerHTML = `<div class="empty-state"><p>Failed to load P${id}</p></div>`;
  }
}

// main render
function renderTablet(data) {
  const main = document.getElementById('mainContent');
  const ext = data.extraction;
  activeRoleFilters.clear();
  isolatedCategory = null;
  clearConnectionLine();

  let html = `<div class="fade-in">`;
  html += `<div class="tablet-header fade-in">
        <h2>P${data.tablet_id}</h2>
        <span class="badge ${ext.confidence}">${ext.confidence}</span>
        ${ext.preservation != null ? `<span style="font-size:12px;color:var(--text-dim);">${Math.round(ext.preservation * 100)}% preserved</span>` : ''}
      </div>`;

  const cdliUrl = `https://cdli.mpiwg-berlin.mpg.de/artifacts/${data.tablet_id}`;
  html += `<div class="tablet-links">`;
  if (data.designation) html += `<span class="designation">${esc(data.designation)}</span>`;
  if (data.date_of_origin) {
    // FIXME: breaks on tablets that only carry a year (some Ibbi-Suen
    // material). Falls back to the raw string when split() under-fills.
    const dp = data.date_of_origin.split('.');
    const dateDisplay = dp.length >= 4
      ? `${dp[0].replace('-', ' ')} year ${parseInt(dp[1]) || '?'}, month ${parseInt(dp[2]) || '?'}${parseInt(dp[3]) ? ', day ' + parseInt(dp[3]) : ''}`
      : data.date_of_origin;
    html += `<span class="designation" title="${esc(data.date_of_origin)}">${esc(dateDisplay)}</span>`;
  }
  html += `<button class="btn small" onclick="copyText()" style="font-size:10px;padding:3px 6px;">Copy Text</button>`;
  const isPinned = pinnedTablets.includes(data.tablet_id);
  html += `<button class="btn small btn-pin${isPinned ? ' is-pinned' : ''}" onclick="togglePin('${data.tablet_id}')" style="font-size:10px;padding:3px 6px;">${isPinned ? 'Unpin' : 'Pin'}</button>`;
  html += `<a href="${cdliUrl}" target="_blank">CDLI &#8599;</a>`;
  if (currentFilterIdx >= 0) html += `<span class="designation" style="margin-left:auto;opacity:0.5;">${currentFilterIdx + 1} / ${filteredIndex.length}</span>`;
  html += `</div>`;

  html += `<details class="photo-panel"><summary>Tablet photos (CDLI)</summary><div class="photo-grid">
        <img src="https://cdli.earth/dl/photo/P${data.tablet_id}.jpg" onerror="this.style.display='none'" onclick="openImg(this.src)" loading="lazy" />
        <img src="https://cdli.earth/dl/lineart/P${data.tablet_id}.jpg" onerror="this.style.display='none'" onclick="openImg(this.src)" loading="lazy" />
      </div></details>`;

  // Plain-language summary
  if (data.summary) {
    const summaryText = currentLang === 'nl' ? data.summary.nl : data.summary.en;
    html += `<div class="tablet-summary fade-in" id="tabletSummary">
          <svg class="summary-icon" viewBox="0 0 24 24" fill="none" stroke="var(--gold)" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8Z"/><path d="M14 2v6h6"/><path d="M8 13h8"/><path d="M8 17h6"/></svg>
          <div class="summary-text">${esc(summaryText)}</div>
        </div>`;
  }

  // Legend
  html += `<div class="legend" id="legend">`;
  for (const role of LEGEND_ROLES) {
    html += `<div class="legend-item" data-role="${role}"><div class="legend-dot" style="background:${ROLE_COLORS[role] || '#888'};"></div>${ROLE_LABELS[role]}</div>`;
  }
  html += `</div>`;

  // Transliteration
  html += `<div class="transliteration" id="transliteration">`;
  let lastSection = '';
  let animIdx = 0;
  for (const line of data.lines) {
    if (line.section !== lastSection) {
      html += `<span class="section-divider cascade-enter" style="animation-delay:${animIdx * 40}ms">${line.section.replace('_', ' ')}</span>`;
      lastSection = line.section;
      animIdx++;
    }
    if (line.type === 'metadata' || (line.tokens.length === 1 && ['section_header', 'metadata', 'damage_note', 'ruling'].includes(line.tokens[0].role))) {
      html += `<span class="t-line cascade-enter" style="animation-delay:${animIdx * 40}ms"><span class="token role-${line.tokens[0].role} cascade-color" style="animation-delay:${animIdx * 40 + 600}ms">${esc(line.raw)}</span></span>`;
      animIdx++;
      continue;
    }
    let lc = 't-line cascade-enter';
    if (line.type === 'summary') lc += ' summary-line';
    if (line.type === 'date' || line.type === 'year') lc += ' date-line';
    if (line.type === 'transaction') lc += ' transaction-line';
    if (line.section === 'left_edge') lc += ' left-edge-line';
    const lineIdx = line.line_idx != null ? line.line_idx : '';
    html += `<span class="${lc}" data-lidx="${lineIdx}" style="animation-delay:${animIdx * 40}ms">`;
    // Detect suffix-wrap patterns: ki...(-ta), mu/PN...(-sze3), giri3...PN
    const toks = line.tokens;
    let ti = 0;
    while (ti < toks.length) {
      const tok = toks[ti];
      const r = tok.role || 'text';
      const tl = currentLang === 'nl' ? (tok.nl || tok.en || '') : (tok.en || '');
      if (r === 'line_number') { html += `<span class="token role-line_number cascade-color" style="animation-delay:${animIdx * 40 + 600}ms">${esc(tok.text)}</span>`; ti++; continue; }

      // Check for ki + person(s) + -ta pattern
      const tcl = (tok.detail || '').toLowerCase();
      const isKi = r === 'role_marker' && tok.text.replace(/[\[\]]/g, '').toLowerCase() === 'ki';
      const isGiri3 = r === 'role_marker' && tok.text.replace(/[\[\]]/g, '').toLowerCase() === 'giri3';
      const isMaszkim = r === 'role_marker' && tok.text.replace(/[\[\]]/g, '').toLowerCase() === 'maszkim';
      if (isKi || isGiri3 || isMaszkim) {
        // Scan ahead for person tokens and closing suffix
        let endIdx = ti + 1;
        let hasPerson = false;
        let closingSuffix = null;
        while (endIdx < toks.length) {
          const nr = toks[endIdx].role || 'text';
          const nd = (toks[endIdx].detail || '').toLowerCase();
          if (nr === 'person' || nr === 'person_part' || nr === 'title') { hasPerson = true; endIdx++; }
          else if (nr === 'role_marker' && (nd === 'source_suffix' || nd === 'destination_suffix')) { closingSuffix = nd; endIdx++; break; }
          else break;
        }
        if (hasPerson && (closingSuffix || isGiri3 || isMaszkim)) {
          // Collect person name(s) from the wrapped tokens
          const personNames = [];
          for (let pi = ti + 1; pi < endIdx; pi++) {
            if (toks[pi].role === 'person' || toks[pi].role === 'person_part') {
              personNames.push(toks[pi].text.replace(/[\[\]]/g, ''));
            }
          }
          const pnStr = personNames.join(' ') || 'PN';
          const label = isKi ? (closingSuffix === 'destination_suffix' ? `to ${pnStr}` : `from ${pnStr}`)
            : isGiri3 ? `via ${pnStr}`
              : `commissioner: ${pnStr}`;
          const wrapClass = closingSuffix === 'destination_suffix' ? 'suffix-wrap-group wrap-destination' : 'suffix-wrap-group';
          html += `<span class="${wrapClass}" data-wrap-label="${esc(label)}">`;
          for (let wi = ti; wi < endIdx; wi++) {
            const wt = toks[wi];
            const wr = wt.role || 'text';
            const wtl = currentLang === 'nl' ? (wt.nl || wt.en || '') : (wt.en || '');
            html += `<span class="token-wrap${wt.damaged ? ' has-damage' : ''}" data-role="${wr}" data-en="${esc(wt.en || '')}" data-nl="${esc(wt.nl || '')}" data-detail="${esc(wt.detail || '')}" data-text="${esc(wt.text)}">`;
            if (wt.damaged) html += `<span class="damage-indicator"></span>`;
            html += `<span class="token role-${wr} cascade-color" style="animation-delay:${animIdx * 40 + 600}ms">${esc(wt.text)}</span>`;
            if (wtl && !['text', 'unknown', 'damage', 'damage_note', 'ruling', 'metadata', 'section_header', 'line_number', 'year_text'].includes(wr)) {
              html += `<span class="token-tl cascade-color" style="animation-delay:${animIdx * 40 + 600}ms">${esc(wtl)}</span>`;
            }
            html += `</span>`;
          }
          html += `</span>`;
          ti = endIdx;
          continue;
        }
      }

      html += `<span class="token-wrap${tok.damaged ? ' has-damage' : ''}" data-role="${r}" data-en="${esc(tok.en || '')}" data-nl="${esc(tok.nl || '')}" data-detail="${esc(tok.detail || '')}" data-text="${esc(tok.text)}">`;
      if (tok.damaged) html += `<span class="damage-indicator"></span>`;
      html += `<span class="token role-${r} cascade-color" style="animation-delay:${animIdx * 40 + 600}ms">${esc(tok.text)}</span>`;
      if (tl && !['text', 'unknown', 'damage', 'damage_note', 'ruling', 'metadata', 'section_header', 'line_number', 'year_text'].includes(r)) {
        html += `<span class="token-tl cascade-color" style="animation-delay:${animIdx * 40 + 600}ms">${esc(tl)}</span>`;
      }
      html += `</span>`;
      ti++;
    }
    html += `</span>`;
    animIdx++;
  }
  html += `</div></div>`;
  main.innerHTML = html;
  main.scrollTop = 0;

  main.querySelectorAll('.token-wrap[data-role]').forEach(el => {
    el.addEventListener('mouseenter', handleTokenHover);
    el.addEventListener('mouseleave', handleTokenLeave_v2);
  });
  document.querySelectorAll('#legend .legend-item').forEach(el => {
    el.addEventListener('click', () => toggleRoleFilter(el.dataset.role));
  });
}

// right panel
function renderPanel(data) {
  const panel = document.getElementById('rightPanel');
  const ext = data.extraction;
  let html = `<div class="fade-in">`;

  // stat cards
  const edgeMatch = ext.edge_total > 0 && ext.edge_total === ext.total_animals;
  const edgeBadge = ext.edge_total > 0
    ? `<span style="font-size:9px;color:${edgeMatch ? 'var(--c-animal)' : 'var(--c-transaction)'};opacity:0.7;margin-left:2px;">${edgeMatch ? '&#10003;' : '&#x2260;'}${ext.edge_total}</span>`
    : '';
  // Date display: show translated month name
  const MONTH_EN = { 1: 'I', 2: 'II', 3: 'III', 4: 'IV', 5: 'V', 6: 'VI', 7: 'VII', 8: 'VIII', 9: 'IX', 10: 'X', 11: 'XI', 12: 'XII' };
  const monthNum = ext.month_number || null;
  const dateStr = monthNum
    ? `Month ${MONTH_EN[monthNum] || monthNum}${ext.day ? ', Day ' + ext.day : ''}`
    : (ext.month ? ext.month + (ext.day ? ' D' + ext.day : '') : '—');

  html += `<h3>Extraction</h3><div class="stat-grid">
        <div class="stat-card fade-in" data-hover="animals" style="position:relative;">
          <div class="label">Animals${edgeBadge}</div>
          <div class="value" style="color:var(--c-animal);">${ext.total_animals}</div>
          ${buildAnimalPopup(ext)}
        </div>
        <div class="stat-card fade-in"><div class="label">Transaction</div><div class="value" style="color:var(--c-transaction);font-size:12px;">${ext.transaction_type || '—'}</div></div>
        <div class="stat-card fade-in"><div class="label">Date</div><div class="value" style="font-size:11px;color:var(--c-month);">${dateStr}</div></div>
        <div class="stat-card fade-in"><div class="label">Confidence</div><div class="value" style="font-size:12px;color:${ext.confidence === 'high' ? 'var(--c-animal)' : ext.confidence === 'medium' ? 'var(--c-deity)' : 'var(--c-transaction)'};">${ext.confidence}</div></div>
      </div>`;

  // Persons
  if (ext.persons?.length) {
    html += `<h3>Persons (${ext.persons.length})</h3><div class="extraction-list">`;
    const bureauColors = { C: '#4a9eff', D: '#ff9f43', S: '#00d68f', X: '#ff6b81' };
    for (const p of ext.persons) {
      const bb = p.bureau ? `<span style="background:${bureauColors[p.bureau] || 'var(--text-dim)'}22;color:${bureauColors[p.bureau] || 'var(--text-dim)'};border:1px solid ${bureauColors[p.bureau] || 'var(--text-dim)'}44;padding:1px 6px;border-radius:8px;font-size:9px;font-weight:600;margin-left:4px;">${p.bureau} · ${p.office}</span>` : '';
      html += `<div class="extraction-item" data-drill="person" data-person="${esc(p.name)}">
            <div class="label">${p.role}${bb}</div>
            <div class="value" style="color:var(--c-person);">${p.name}${p.title ? ' <span style="color:var(--c-title);font-weight:400;font-size:11px;">(' + p.title + ')</span>' : ''}</div>
            ${p.normalized && p.normalized !== p.name ? `<div style="font-size:10px;color:var(--text-dim);">&rarr; ${p.normalized}</div>` : ''}
            ${p.explanation ? `<div class="explanation">${p.explanation}</div>` : ''}
          </div>`;
    }
    html += `</div>`;
  }

  // Animal groups (grouped by animal type)
  if (ext.animals?.length) {
    const groups = groupAnimals(ext.animals);
    html += `<h3>Animals (${ext.animals.length} entries, ${ext.total_animals} total)</h3>`;
    html += `<div class="extraction-list" id="animalGroups">`;
    for (const g of groups) {
      const tl = currentLang === 'nl' ? (g.nl || g.en || '') : (g.en || '');
      html += `<div class="animal-group" data-animal="${esc(g.animal)}" data-indices="${g.indices.join(',')}">
            <div class="animal-group-header">
              <span class="animal-group-count">${g.totalCount}</span>
              <span class="animal-group-name">${g.animal}</span>
              <span class="animal-group-translation">${tl ? '(' + tl + ')' : ''}</span>
              <span class="animal-group-chevron">&#9656;</span>
            </div>
            <div class="animal-group-details">`;
      for (const entry of g.entries) {
        const etl = currentLang === 'nl' ? (entry.nl || entry.en || '') : (entry.en || '');
        const lineInfo = findLineForAnimal(data, entry.originalIdx);
        html += `<div class="animal-subrow" data-aidx="${entry.originalIdx}">
              <span class="animal-subrow-count">${entry.count}${entry.damaged ? '*' : ''}</span>
              <span class="animal-subrow-name">${entry.animal}</span>
              <span class="animal-subrow-quals">${entry.qualifiers.join(', ') || ''}</span>
              <span class="animal-subrow-line">${lineInfo}</span>
            </div>`;
      }
      html += `</div></div>`;
    }
    html += `</div>`;
  }

  // Divine recipients
  if (ext.divine_recipients?.length && ext.divine_recipients.join('')) {
    html += `<h3>Divine Recipients</h3>`;
    const translated = ext.divine_recipients_translated;
    if (translated?.length) {
      for (const d of translated) {
        const trans = currentLang === 'nl' ? (d.nl || d.en) : (d.en || d.name);
        html += `<div class="extraction-item"><div class="value" style="color:var(--c-deity);">${esc(d.name)}</div>`;
        if (trans && trans !== d.name) html += `<div class="item-sub">${esc(trans)}</div>`;
        html += `</div>`;
      }
    } else {
      const divStr = Array.isArray(ext.divine_recipients) ? ext.divine_recipients.join(', ') : ext.divine_recipients;
      if (divStr) html += `<div class="extraction-item"><div class="value" style="color:var(--c-deity);">${divStr}</div></div>`;
    }
  }
  if (ext.destination) html += `<h3>Destination</h3><div class="extraction-item"><div class="value">${ext.destination}</div></div>`;
  if (ext.year) html += `<h3>Year Name</h3><div class="extraction-item"><div class="value" style="font-size:10px;">${ext.year}</div></div>`;

  if (data.issues?.length) {
    html += `<h3>Issues (${data.issues.length})</h3>`;
    for (const iss of data.issues) {
      html += `<div class="issue-item ${iss.severity}"><div class="issue-type">${iss.severity}: ${iss.type}</div><div class="issue-msg">${iss.message}</div></div>`;
    }
  }

  html += `</div>`;
  panel.innerHTML = html;
  wireUpPanelEvents(data);
}

function buildAnimalPopup(ext) {
  if (!ext.animals?.length) return '';
  const groups = groupAnimals(ext.animals);
  let html = `<div class="animal-popup" id="animalPopup">`;
  for (const g of groups) {
    const tl = currentLang === 'nl' ? (g.nl || g.en || '') : (g.en || '');
    html += `<div class="animal-popup-row">
          <span class="animal-popup-count">${g.totalCount}</span>
          <span class="animal-popup-name">${g.animal}</span>
          <span class="animal-popup-tl">${tl || ''}</span>
        </div>`;
  }
  html += `</div>`;
  return html;
}

function groupAnimals(animals) {
  const map = new Map();
  animals.forEach((a, i) => {
    const key = a.animal;
    if (!map.has(key)) {
      map.set(key, { animal: key, totalCount: 0, en: a.en || '', nl: a.nl || '', entries: [], indices: [] });
    }
    const g = map.get(key);
    g.totalCount += a.count;
    g.entries.push({ ...a, originalIdx: i });
    g.indices.push(i);
  });
  return [...map.values()].sort((a, b) => b.totalCount - a.totalCount);
}

function findLineForAnimal(data, aidx) {
  for (const line of data.lines) {
    const match = (line.links || []).some(l => l.target === 'animals' && l.index === aidx);
    if (match) {
      const lnTok = line.tokens.find(t => t.role === 'line_number');
      return lnTok ? `line ${lnTok.text.replace('.', '').replace("'", '')}` : '';
    }
  }
  return '';
}

function wireUpPanelEvents(data) {
  const panel = document.getElementById('rightPanel');

  // Animal total card: hover shows popup
  const animalCard = panel.querySelector('[data-hover="animals"]');
  if (animalCard) {
    const popup = animalCard.querySelector('.animal-popup');
    animalCard.addEventListener('mouseenter', () => {
      hoverCategory('animals');
      if (popup) popup.classList.add('visible');
    });
    animalCard.addEventListener('mouseleave', () => {
      clearHoverCategory();
      if (popup) popup.classList.remove('visible');
    });
    animalCard.addEventListener('click', () => {
      if (popup) popup.classList.remove('visible');
      isolateCategory('animals', null, `Animal lines · ${data.extraction.total_animals} total`);
    });
  }

  // Transaction card
  panel.querySelectorAll('.stat-card').forEach(el => {
    const label = el.querySelector('.label')?.textContent;
    if (label === 'Transaction') {
      el.addEventListener('mouseenter', () => hoverCategory('transaction'));
      el.addEventListener('mouseleave', clearHoverCategory);
      el.addEventListener('click', () => isolateCategory('transaction', null, 'Transaction lines'));
    }
    if (label === 'Date') {
      el.addEventListener('mouseenter', () => hoverCategory('date'));
      el.addEventListener('mouseleave', clearHoverCategory);
      el.addEventListener('click', () => isolateCategory('date', null, 'Date lines'));
    }
  });

  // Person items
  panel.querySelectorAll('[data-drill="person"]').forEach(el => {
    const name = el.dataset.person;
    el.addEventListener('mouseenter', () => hoverCategory('person', name));
    el.addEventListener('mouseleave', clearHoverCategory);
    el.addEventListener('click', () => isolateCategory('person', name, `Person: ${name}`));
    el.addEventListener('dblclick', () => drillPerson(name));
  });

  // Animal groups: click to expand, hover to highlight
  panel.querySelectorAll('.animal-group').forEach(el => {
    const indices = el.dataset.indices.split(',').map(Number);
    el.addEventListener('click', (e) => {
      // Don't toggle if clicking a subrow
      if (e.target.closest('.animal-subrow')) return;
      el.classList.toggle('expanded');
    });
    el.addEventListener('mouseenter', () => {
      if (!el.classList.contains('expanded')) {
        // Highlight all lines for this animal group
        hoverAnimalGroup(indices);
      }
    });
    el.addEventListener('mouseleave', () => {
      if (!el.classList.contains('expanded')) {
        clearHoverCategory();
        clearLineHighlights();
      }
    });
  });

  // Animal subrows: hover highlights specific line
  panel.querySelectorAll('.animal-subrow').forEach(el => {
    const aidx = parseInt(el.dataset.aidx);
    el.addEventListener('mouseenter', () => {
      highlightAnimalLine(aidx);
    });
    el.addEventListener('mouseleave', () => {
      clearLineHighlights();
    });
    el.addEventListener('click', (e) => {
      e.stopPropagation();
      const a = data.extraction.animals[aidx];
      if (a) isolateCategory('animal-row', aidx, `${a.count}× ${a.animal}`);
    });
  });
}

// hover: tooltip + connection line
function handleTokenHover(e) {
  const el = e.currentTarget;
  const role = el.dataset.role;
  const en = el.dataset.en;
  const nl = el.dataset.nl;
  const detail = el.dataset.detail;
  const text = el.dataset.text;

  const tt = document.getElementById('tooltip');
  tt.querySelector('.tt-role').textContent = ROLE_LABELS[role] || role;
  tt.querySelector('.tt-role').style.color = ROLE_COLORS[role] || 'var(--text)';

  const ttVal = tt.querySelector('.tt-value');
  const ttEn = tt.querySelector('.tt-en');
  const ttNl = tt.querySelector('.tt-nl');

  if (role === 'numeral' && detail) {
    ttVal.textContent = detail; ttVal.style.display = 'block'; ttEn.textContent = '';
  } else {
    ttVal.style.display = 'none';
    ttEn.textContent = currentLang === 'nl' ? (nl || en || detail || text) : (en || detail || text);
  }
  if (currentLang === 'nl') { ttNl.textContent = en ? `EN: ${en}` : ''; }
  else { ttNl.textContent = nl ? `NL: ${nl}` : ''; }
  ttNl.style.display = ttNl.textContent ? 'block' : 'none';

  // Show damage warning if token is damaged
  let dmgEl = tt.querySelector('.tt-damage');
  if (!dmgEl) {
    dmgEl = document.createElement('div');
    dmgEl.className = 'tt-damage';
    dmgEl.style.cssText = 'font-size:10px;font-weight:700;color:#ff5050;text-transform:uppercase;letter-spacing:0.5px;margin-top:4px;display:none;';
    tt.appendChild(dmgEl);
  }
  if (el.classList.contains('has-damage')) {
    dmgEl.textContent = 'damaged / reconstructed';
    dmgEl.style.display = 'block';
  } else {
    dmgEl.style.display = 'none';
  }

  const rect = el.getBoundingClientRect();
  tt.style.left = Math.min(rect.left, window.innerWidth - 300) + 'px';
  tt.style.top = (rect.bottom + 6) + 'px';
  tt.classList.add('visible');
  highlightPanelForToken(el);
}

// _v2: original handler forgot to clear .panel-highlight, so the
// right-panel rows stayed lit up after the cursor moved away.
function handleTokenLeave_v2() {
  document.getElementById('tooltip').classList.remove('visible');
  clearConnectionLine();
  document.querySelectorAll('.panel-highlight').forEach(el => el.classList.remove('panel-highlight'));
}

function highlightPanelForToken(tokenEl) {
  const lineEl = tokenEl.closest('.t-line');
  if (!lineEl) return;
  const role = tokenEl.dataset.role;
  const lineData = lineEl.dataset.lidx != null ? currentData?.lines?.find(l => l.line_idx === parseInt(lineEl.dataset.lidx)) : null;
  const lineType = lineData?.type || '';

  if (role === 'animal' || role === 'qualifier' || (role === 'numeral' && (lineType === 'content' || lineType === 'summary'))) {
    let matched = false;
    if (lineData && lineData.links) {
      const animalLinks = lineData.links.filter(l => l.target === 'animals');
      let linkToUse = animalLinks[0];

      if (animalLinks.length > 1) {
        const tokens = Array.from(lineEl.querySelectorAll('.token-wrap'));
        const myIndex = tokens.indexOf(tokenEl.closest('.token-wrap') || tokenEl);
        let closestAnimalName = '';
        for (let i = myIndex; i < tokens.length; i++) {
          if (tokens[i].dataset.role === 'animal' && tokens[i].dataset.text) {
            closestAnimalName = tokens[i].dataset.text.replace(/[^a-zA-Z0-9-]/g, '').toLowerCase();
            break;
          }
        }
        if (!closestAnimalName) {
          for (let i = myIndex; i >= 0; i--) {
            if (tokens[i].dataset.role === 'animal' && tokens[i].dataset.text) {
              closestAnimalName = tokens[i].dataset.text.replace(/[^a-zA-Z0-9-]/g, '').toLowerCase();
              break;
            }
          }
        }
        if (closestAnimalName && currentData && currentData.extraction && currentData.extraction.animals) {
          const matchedLinks = animalLinks.filter(l => currentData.extraction.animals[l.index] && (currentData.extraction.animals[l.index].animal.includes(closestAnimalName) || closestAnimalName.includes(currentData.extraction.animals[l.index].animal)));
          if (matchedLinks.length > 0) {
            const sameAnimTokens = tokens.filter(wrap => wrap.dataset.role === 'animal' && wrap.dataset.text.replace(/[^a-zA-Z0-9-]/g, '').toLowerCase() === closestAnimalName);
            if (sameAnimTokens.length > 1) {
              const relativeIdx = sameAnimTokens.indexOf(tokens[myIndex].dataset.role === 'animal' ? tokens[myIndex] : sameAnimTokens.reduce((p, c) => Math.abs(tokens.indexOf(c) - myIndex) < Math.abs(tokens.indexOf(p) - myIndex) ? c : p));
              linkToUse = matchedLinks[relativeIdx] || matchedLinks[0];
            } else {
              linkToUse = matchedLinks[0];
            }
          }
        }
      }

      if (linkToUse) {
        const subrow = document.querySelector(`.animal-subrow[data-aidx="${linkToUse.index}"]`);
        const group = subrow ? subrow.closest('.animal-group') : null;
        if (subrow) {
          if (group && !group.classList.contains('expanded')) group.classList.add('expanded');
          subrow.classList.add('panel-highlight');
          drawConnectionLine(tokenEl, subrow);
          matched = true;
        }
      }
    }
    if (!matched) {
      const card = document.querySelector('[data-hover="animals"]');
      if (card) { card.classList.add('panel-highlight'); drawConnectionLine(tokenEl, card); }
    }
  } else if (role === 'person' || role === 'title') {
    const name = tokenEl.dataset.detail || tokenEl.dataset.text;
    document.querySelectorAll('[data-drill="person"]').forEach(el => {
      if (name && el.dataset.person && (name.includes(el.dataset.person) || el.dataset.person.includes(tokenEl.dataset.text.toLowerCase()))) {
        el.classList.add('panel-highlight'); drawConnectionLine(tokenEl, el);
      }
    });
  } else if (role === 'transaction') {
    document.querySelectorAll('.stat-card').forEach(c => {
      if (c.querySelector('.label')?.textContent === 'Transaction') { c.classList.add('panel-highlight'); drawConnectionLine(tokenEl, c); }
    });
  } else if (role === 'month' || (role === 'numeral' && (lineType === 'date' || lineType === 'year'))) {
    document.querySelectorAll('.stat-card').forEach(c => {
      if (c.querySelector('.label')?.textContent === 'Date') { c.classList.add('panel-highlight'); drawConnectionLine(tokenEl, c); }
    });
  }
}

function drawConnectionLine(fromEl, toEl) {
  const svg = document.getElementById('connectionSvg');
  svg.innerHTML = '';
  const fr = fromEl.getBoundingClientRect();
  const tr = toEl.getBoundingClientRect();
  const x1 = fr.right + 4, y1 = fr.top + fr.height / 2;
  const x2 = tr.left - 4, y2 = tr.top + tr.height / 2;
  const mx = (x1 + x2) / 2;
  const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  path.setAttribute('d', `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`);
  svg.appendChild(path);
}

function clearConnectionLine() { document.getElementById('connectionSvg').innerHTML = ''; }

// legend filter (multi-select)
function toggleRoleFilter(role) {
  const trans = document.getElementById('transliteration');
  if (!trans) return;
  if (activeRoleFilters.has(role)) {
    activeRoleFilters.delete(role);
  } else {
    activeRoleFilters.add(role);
  }
  if (activeRoleFilters.size === 0) {
    trans.classList.remove('role-filtered');
    trans.querySelectorAll('.token-wrap').forEach(t => t.classList.remove('role-highlight'));
    document.querySelectorAll('#legend .legend-item').forEach(el => el.classList.remove('active'));
  } else {
    trans.classList.add('role-filtered');
    trans.querySelectorAll('.token-wrap').forEach(t => {
      t.classList.toggle('role-highlight', activeRoleFilters.has(t.dataset.role));
    });
    document.querySelectorAll('#legend .legend-item').forEach(el => {
      el.classList.toggle('active', activeRoleFilters.has(el.dataset.role));
    });
  }
}

function clearRoleFilter() {
  const trans = document.getElementById('transliteration');
  if (!trans || activeRoleFilters.size === 0) return;
  activeRoleFilters.clear();
  trans.classList.remove('role-filtered');
  trans.querySelectorAll('.token-wrap').forEach(t => t.classList.remove('role-highlight'));
  document.querySelectorAll('#legend .legend-item').forEach(el => el.classList.remove('active'));
}

// drill-downs
function drillPerson(name) {
  if (!currentData) return;
  const ext = currentData.extraction;
  const person = ext.persons.find(p => p.name === name);
  if (!person) return;
  const dd = document.getElementById('drillDown');
  document.getElementById('drillTitle').textContent = `${person.name} — ${person.role}`;
  let html = '';
  if (person.explanation) html += `<div style="color:var(--text-dim);font-size:13px;margin-bottom:12px;font-style:italic;">${person.explanation}</div>`;
  if (person.normalized && person.normalized !== person.name) html += `<div style="margin-bottom:8px;font-size:12px;">Canonical: <strong style="color:var(--c-person);">${person.normalized}</strong></div>`;
  if (person.title) html += `<div style="margin-bottom:8px;font-size:12px;">Title: <span style="color:var(--c-title);">${person.title}</span></div>`;
  if (person.office) html += `<div style="margin-bottom:8px;font-size:12px;">Office: ${person.office}</div>`;
  html += `<div style="margin-top:12px;font-size:11px;color:var(--text-dim);margin-bottom:6px;">SOURCE LINES</div>`;
  const nameLower = name.toLowerCase();
  for (const line of currentData.lines) {
    const hasName = (line.links || []).some(l => l.target === 'persons' && l.name === nameLower);
    if (!hasName) continue;
    const lnTok = line.tokens.find(t => t.role === 'line_number');
    html += `<div class="drill-line"><span class="dl-section">${line.section?.replace('_', ' ') || ''}</span><span class="dl-num">${lnTok ? lnTok.text : ''}</span><span>${line.tokens.filter(t => t.role !== 'line_number').map(t => esc(t.text)).join(' ')}</span></div>`;
  }
  document.getElementById('drillContent').innerHTML = html;
  dd.classList.add('visible');
  document.getElementById('backdrop').classList.add('visible');
}

function closeDrill() {
  document.getElementById('drillDown').classList.remove('visible');
  document.getElementById('backdrop').classList.remove('visible');
}

// highlighting
function highlightAnimalLine(aidx) {
  if (!currentData) return;
  clearLineHighlights();
  for (const line of currentData.lines) {
    const match = (line.links || []).some(l => l.target === 'animals' && l.index === aidx);
    if (match && line.line_idx != null) {
      const lineEl = document.querySelector(`.t-line[data-lidx="${line.line_idx}"]`);
      if (lineEl) { lineEl.classList.add('highlight-line'); lineEl.scrollIntoView({ behavior: 'smooth', block: 'nearest' }); }
    }
  }
}

function hoverAnimalGroup(indices) {
  if (isolatedCategory !== null) return;
  const trans = document.getElementById('transliteration');
  if (!trans) return;
  const matchedEls = new Set();
  for (const aidx of indices) {
    for (const line of currentData.lines) {
      const match = (line.links || []).some(l => l.target === 'animals' && l.index === aidx);
      if (match && line.line_idx != null) {
        const el = document.querySelector(`.t-line[data-lidx="${line.line_idx}"]`);
        if (el) matchedEls.add(el);
      }
    }
  }
  if (!matchedEls.size) return;
  trans.querySelectorAll('.t-line').forEach(el => {
    if (matchedEls.has(el)) el.classList.add('hover-glow');
    else el.classList.add('hover-dim');
  });
  const first = [...matchedEls][0];
  if (first) first.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function clearLineHighlights() { document.querySelectorAll('.highlight-line').forEach(el => el.classList.remove('highlight-line')); }

function getMatchingLineEls(category, detail) {
  if (!currentData) return [];
  const trans = document.getElementById('transliteration');
  if (!trans) return [];
  const allLines = trans.querySelectorAll('.t-line');
  const matched = [];
  currentData.lines.forEach((line, i) => {
    if (line.type === 'metadata' || line.type === 'structural') return;
    let match = false;
    if (category === 'animals') {
      match = line.tokens.some(t => t.role === 'animal');
    } else if (category === 'animal-row' && detail != null) {
      match = (line.links || []).some(l => l.target === 'animals' && l.index === detail);
    } else if (category === 'person' && detail) {
      const d = detail.toLowerCase();
      match = line.tokens.some(t => (t.role === 'person' || t.role === 'person_part' || t.role === 'title') && (t.text.toLowerCase().includes(d) || (t.detail || '').toLowerCase().includes(d)));
    } else if (category === 'transaction') {
      match = line.tokens.some(t => t.role === 'transaction');
    } else if (category === 'date') {
      match = line.type === 'date' || line.type === 'year' || line.tokens.some(t => t.role === 'month');
    }
    if (match) { const el = allLines[i]; if (el) matched.push(el); }
  });
  return matched;
}

function hoverCategory(category, detail) {
  if (isolatedCategory !== null) return;
  const trans = document.getElementById('transliteration');
  if (!trans) return;
  const matched = getMatchingLineEls(category, detail);
  if (!matched.length) return;
  const matchedSet = new Set(matched);
  trans.querySelectorAll('.t-line').forEach(el => {
    if (matchedSet.has(el)) el.classList.add('hover-glow');
    else el.classList.add('hover-dim');
  });
  if (matched.length) matched[0].scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function clearHoverCategory() {
  if (isolatedCategory !== null) return;
  document.querySelectorAll('.hover-glow,.hover-dim').forEach(el => el.classList.remove('hover-glow', 'hover-dim'));
}

function isolateCategory(category, detail, label) {
  const trans = document.getElementById('transliteration');
  if (!trans) return;
  const isoKey = category + (detail != null ? detail : '');
  if (isolatedCategory === isoKey) { restoreIsolation(); return; }
  if (isolatedCategory) {
    document.querySelectorAll('.dimmed,.focused').forEach(el => el.classList.remove('dimmed', 'focused'));
    const bar = document.querySelector('.isolation-bar');
    if (bar) bar.remove();
  }
  const matched = getMatchingLineEls(category, detail);
  if (!matched.length) return;
  isolatedCategory = isoKey;
  const matchedSet = new Set(matched);
  trans.querySelectorAll('.t-line').forEach(el => {
    if (matchedSet.has(el)) el.classList.add('focused');
    else el.classList.add('dimmed');
  });
  const existing = document.querySelector('.isolation-bar');
  if (existing) existing.remove();
  const bar = document.createElement('div');
  bar.className = 'isolation-bar';
  bar.innerHTML = `<span class="iso-label">${label || 'Filtered view'} · ${matched.length} lines</span><button class="iso-close" onclick="restoreIsolation()">Show all <kbd class="kbd">Esc</kbd></button>`;
  trans.parentElement.insertBefore(bar, trans);
  if (matched.length) matched[0].scrollIntoView({ behavior: 'smooth', block: 'center' });
}

function restoreIsolation() {
  isolatedCategory = null;
  document.querySelectorAll('.dimmed,.focused').forEach(el => el.classList.remove('dimmed', 'focused'));
  const bar = document.querySelector('.isolation-bar');
  if (bar) bar.remove();
}

// corpus stats
// Timeline state. Persisted across re-renders so toolbar/scroll feel stable.
const TL_STATE = {
  officeOn: { C: true, D: true, S: true, X: true },
  query: '',
  sort: 'office',          // office | total | first | name
  minTablets: 0,
  cellW: 22,                // px (zoom)
  showEdges: true,
  collapsed: { C: false, D: false, S: false, X: false },
  selected: null,          // official name
  hoverPeriod: null,
  nameMode: 'raw',         // 'raw' (ATF) | 'norm' (ORACC canonical)
};
function tlDisplayName(o) {
  if (!o) return '';
  // atf_name is the underlying transliteration even when the official's
  // tenure is split into multiple phase records; the synthetic key
  // (`o.name`) lives only as an internal identifier.
  const base = TL_STATE.nameMode === 'norm' && o.normalized_name
    ? o.normalized_name
    : (o.atf_name || o.name);
  return o.phase ? `${base} (${o.phase})` : base;
}
function tlOfficialByEither(label) {
  if (!timelineData) return null;
  return timelineData.officials.find(o =>
    o.name === label || o.atf_name === label || o.normalized_name === label);
}
const TL_OFFICE_COLOR = { C: '#4a9eff', D: '#b07fe0', S: '#00d68f', X: '#ff6b81' };
const TL_OFFICE_ORDER = ['C', 'D', 'S', 'X'];

async function renderTimelineView() {
  const main = document.getElementById('mainContent');
  // Switch to full-width layout (collapse the right panel)
  const app = document.getElementById('app');
  app.classList.add('timeline-mode');
  app.classList.remove('animals-mode'); // ensure default (blue) theme
  if (!timelineData) {
    main.innerHTML = '<div class="empty-state" style="padding:40px;"><div class="spinner"></div> Loading timeline...</div>';
    try {
      const r = await fetch(`${API}/api/timeline`);
      timelineData = await r.json();
    } catch (e) {
      main.innerHTML = '<div class="tl-empty">Failed to load timeline data.</div>';
      return;
    }
  }
  currentTabletId = null;

  main.innerHTML = `
        <div class="timeline-view fade-in" id="tlView">
          <h2>Officials &amp; Timeline</h2>
          <div class="tl-subtitle" id="tlSubtitle"></div>
          <div class="tl-toolbar" id="tlToolbar">
            <div class="tl-tb-group">
              <span class="tl-tb-label">Search</span>
              <input type="text" id="tlSearch" placeholder="Filter officials…" />
            </div>
            <div class="tl-tb-group">
              <span class="tl-tb-label">Sort</span>
              <select id="tlSort">
                <option value="office">By office</option>
                <option value="total">Most tablets</option>
                <option value="first">First active</option>
                <option value="name">Name (A–Z)</option>
              </select>
            </div>
            <div class="tl-tb-group">
              <span class="tl-tb-label">Bureaus</span>
              <span class="tl-chip" data-office="C" title="Click to toggle, double-click to jump"><span class="tl-dot" style="background:var(--tl-c-C);"></span>Chief</span>
              <span class="tl-chip" data-office="D" title="Click to toggle, double-click to jump"><span class="tl-dot" style="background:var(--tl-c-D);"></span>Disbursal</span>
              <span class="tl-chip" data-office="S" title="Click to toggle, double-click to jump"><span class="tl-dot" style="background:var(--tl-c-S);"></span>Shepherds</span>
              <span class="tl-chip" data-office="X" title="Click to toggle, double-click to jump"><span class="tl-dot" style="background:var(--tl-c-X);"></span>Dead Animals</span>
            </div>
            <div class="tl-tb-group">
              <span class="tl-tb-label">Names</span>
              <span class="tl-name-switch" id="tlNameSwitch" title="Toggle between raw ATF transliteration and ORACC canonical name">
                <span class="tl-name-side" data-mode="raw">ATF</span>
                <span class="tl-name-side" data-mode="norm">Standardized</span>
              </span>
            </div>
            <div class="tl-tb-group">
              <span class="tl-tb-label">Min tablets</span>
              <input type="range" id="tlMin" min="0" max="100" step="5" />
              <span id="tlMinVal" style="font-size:11px;color:var(--text-dim);width:30px;">0</span>
            </div>
            <div class="tl-tb-group">
              <span class="tl-tb-label">Zoom</span>
              <input type="range" id="tlZoom" min="14" max="42" step="2" />
            </div>
            <div class="tl-tb-toggle" id="tlEdges">Show edges</div>
            <div style="flex:1;"></div>
            <div class="tl-tb-toggle" id="tlReset" title="Reset filters and selection">Reset</div>
          </div>
          <div class="tl-frame">
            <div class="tl-scroll" id="tlScroll">
              <div class="tl-track-area" id="tlTrackArea"></div>
            </div>
          </div>
          <div class="tl-detail-panel" id="tlDetail"></div>
        </div>
        <div class="tl-tip" id="tlTip"></div>
      `;
  tlBindToolbar();
  tlSyncToolbarUI();
  tlRenderGrid();
}

function tlBindToolbar() {
  const search = document.getElementById('tlSearch');
  search.addEventListener('input', () => { TL_STATE.query = search.value.toLowerCase().trim(); tlRenderGrid(); });
  document.getElementById('tlSort').addEventListener('change', e => { TL_STATE.sort = e.target.value; tlRenderGrid(); });
  document.getElementById('tlMin').addEventListener('input', e => {
    TL_STATE.minTablets = +e.target.value;
    document.getElementById('tlMinVal').textContent = e.target.value;
    tlRenderGrid();
  });
  document.getElementById('tlZoom').addEventListener('input', e => {
    TL_STATE.cellW = +e.target.value;
    document.documentElement.style.setProperty('--tl-cell-w', TL_STATE.cellW + 'px');
    // Re-set on the timeline-view too because the var is scoped there
    const v = document.getElementById('tlView');
    if (v) v.style.setProperty('--tl-cell-w', TL_STATE.cellW + 'px');
    tlRenderGrid();
  });
  document.querySelectorAll('#tlToolbar .tl-chip').forEach(el => {
    el.addEventListener('click', () => {
      const o = el.dataset.office;
      TL_STATE.officeOn[o] = !TL_STATE.officeOn[o];
      el.classList.toggle('off', !TL_STATE.officeOn[o]);
      tlRenderGrid();
    });
    el.addEventListener('dblclick', () => {
      const o = el.dataset.office;
      // ensure the office is enabled, then scroll its banner into view
      if (!TL_STATE.officeOn[o]) {
        TL_STATE.officeOn[o] = true;
        el.classList.remove('off');
        tlRenderGrid();
      }
      requestAnimationFrame(() => {
        const grp = document.querySelector(`.tl-office-group[data-office="${o}"]`);
        if (grp) grp.scrollIntoView({ behavior: 'smooth', block: 'start' });
      });
    });
  });
  // Name mode switch (pure-span, no <input>, to avoid label/input race)
  const switchEl = document.getElementById('tlNameSwitch');
  const setNameMode = (mode) => {
    TL_STATE.nameMode = mode;
    switchEl.classList.toggle('raw', mode === 'raw');
    switchEl.classList.toggle('norm', mode === 'norm');
    tlRenderGrid();
  };
  switchEl.addEventListener('click', e => {
    const side = e.target.closest('.tl-name-side');
    if (side) setNameMode(side.dataset.mode);
    else setNameMode(TL_STATE.nameMode === 'raw' ? 'norm' : 'raw');
  });
  document.getElementById('tlEdges').addEventListener('click', () => {
    TL_STATE.showEdges = !TL_STATE.showEdges;
    document.getElementById('tlEdges').classList.toggle('on', TL_STATE.showEdges);
    tlRenderGrid();
  });
  document.getElementById('tlReset').addEventListener('click', () => {
    TL_STATE.officeOn = { C: true, D: true, S: true, X: true };
    TL_STATE.query = '';
    TL_STATE.sort = 'office';
    TL_STATE.minTablets = 0;
    TL_STATE.cellW = 22;
    TL_STATE.collapsed = { C: false, D: false, S: false, X: false };
    TL_STATE.selected = null;
    document.getElementById('tlSearch').value = '';
    document.getElementById('tlSort').value = 'office';
    document.getElementById('tlMin').value = 0;
    document.getElementById('tlMinVal').textContent = 0;
    document.getElementById('tlZoom').value = 22;
    document.querySelectorAll('#tlToolbar .tl-chip').forEach(el => el.classList.remove('off'));
    const v = document.getElementById('tlView');
    if (v) v.style.setProperty('--tl-cell-w', '22px');
    document.getElementById('tlDetail').classList.remove('open');
    tlSyncToolbarUI();
    tlRenderGrid();
  });
}

function tlSyncToolbarUI() {
  document.getElementById('tlSearch').value = TL_STATE.query;
  document.getElementById('tlSort').value = TL_STATE.sort;
  document.getElementById('tlMin').value = TL_STATE.minTablets;
  document.getElementById('tlMinVal').textContent = TL_STATE.minTablets;
  document.getElementById('tlZoom').value = TL_STATE.cellW;
  document.getElementById('tlEdges').classList.toggle('on', TL_STATE.showEdges);
  document.querySelectorAll('#tlToolbar .tl-chip').forEach(el => {
    const o = el.dataset.office;
    el.classList.toggle('off', !TL_STATE.officeOn[o]);
  });
  const sw = document.getElementById('tlNameSwitch');
  if (sw) {
    sw.classList.toggle('raw', TL_STATE.nameMode === 'raw');
    sw.classList.toggle('norm', TL_STATE.nameMode === 'norm');
  }
}

function tlVisibleOfficials() {
  let list = timelineData.officials.filter(o => TL_STATE.officeOn[o.office]);
  if (TL_STATE.minTablets > 0) list = list.filter(o => o.total_tablets >= TL_STATE.minTablets);
  if (TL_STATE.query) {
    const q = TL_STATE.query;
    list = list.filter(o =>
      (o.atf_name || o.name).toLowerCase().includes(q)
      || (o.normalized_name || '').toLowerCase().includes(q)
      || (o.sub_office || '').toLowerCase().includes(q));
  }
  const cmpName = (a, b) => tlDisplayName(a).localeCompare(tlDisplayName(b));
  switch (TL_STATE.sort) {
    case 'total': list.sort((a, b) => b.total_tablets - a.total_tablets); break;
    case 'first': list.sort((a, b) => (a.first_year_idx || 0) - (b.first_year_idx || 0) || cmpName(a, b)); break;
    case 'name': list.sort(cmpName); break;
    default:
      // Office grouping is handled by the renderer; within each office, sort by first-active.
      list.sort((a, b) => {
        const ao = TL_OFFICE_ORDER.indexOf(a.office), bo = TL_OFFICE_ORDER.indexOf(b.office);
        if (ao !== bo) return ao - bo;
        return (a.first_year_idx || 0) - (b.first_year_idx || 0) || a.name.localeCompare(b.name);
      });
  }
  return list;
}

function tlReignBands(periods) {
  // Group consecutive periods by reign abbreviation prefix → band ranges.
  const REIGN_NAMES = { 'Š': 'Šulgi', 'AS': 'Amar-Suen', 'ŠS': 'Šū-Suen', 'IS': 'Ibbi-Suen' };
  const REIGN_COLORS = { 'Š': '#4a6e9f', 'AS': '#7c4a9f', 'ŠS': '#9f4a6e', 'IS': '#9f7c4a' };
  const bands = [];
  let curr = null;
  periods.forEach((p, i) => {
    const pre = p.split('.')[0];
    if (!curr || curr.prefix !== pre) {
      if (curr) bands.push(curr);
      curr = { prefix: pre, name: REIGN_NAMES[pre] || pre, color: REIGN_COLORS[pre] || '#666', start: i, end: i };
    } else {
      curr.end = i;
    }
  });
  if (curr) bands.push(curr);
  return bands;
}

function tlRenderGrid() {
  const t = timelineData;
  const periods = t.periods;
  const cw = TL_STATE.cellW;
  const trackWidth = periods.length * cw;

  // Subtitle
  const visible = tlVisibleOfficials();
  const subtitle = document.getElementById('tlSubtitle');
  const totalTablets = visible.reduce((s, o) => s + o.total_tablets, 0);
  subtitle.textContent =
    `${visible.length} of ${t.officials.length} officials · ${periods.length} regnal-year periods (${periods[0]} → ${periods[periods.length - 1]}) · ${totalTablets.toLocaleString()} tablets in current selection`;

  // Max activity in any single (visible-official, period) cell, for bar scaling.
  let maxCellActivity = 1;
  for (const o of visible) {
    for (const v of Object.values(o.by_period)) if (v > maxCellActivity) maxCellActivity = v;
  }

  // edge lookups, cheap, do once per render
  const outgoing = {}, incoming = {};
  for (const e of t.edges) {
    (outgoing[e.source] = outgoing[e.source] || []).push(e);
    (incoming[e.target] = incoming[e.target] || []).push(e);
  }

  const reignBands = tlReignBands(periods);
  const reignStarts = new Set(reignBands.map(b => b.start));

  const area = document.getElementById('tlTrackArea');

  // axis
  let axis = `<div class="tl-axis">
        <div class="tl-axis-name">Official</div>
        <div class="tl-axis-track" style="width:${trackWidth}px;">`;
  // Reign bands
  for (const b of reignBands) {
    const left = b.start * cw + 1;
    const w = (b.end - b.start + 1) * cw - 2;
    axis += `<div class="tl-reign-band" style="left:${left}px;width:${w}px;background:${b.color};"><span>${b.name}</span></div>`;
  }
  // Period markers + labels
  periods.forEach((p, i) => {
    const reign = reignStarts.has(i);
    axis += `<div class="tl-period-marker${reign ? ' reign' : ''}" style="left:${i * cw}px;"></div>`;
    axis += `<div class="tl-period-label${reign ? ' reign-start' : ''}" data-period="${p}" data-i="${i}" style="left:${i * cw}px;width:${cw}px;">${p}</div>`;
  });
  axis += `</div><div class="tl-axis-meta">Tablets</div></div>`;

  // body: groups
  let body = '';
  const grouped = {};
  for (const o of visible) (grouped[o.office] = grouped[o.office] || []).push(o);

  // When sort isn't "office", flatten into one synthetic group named "All"
  const groups = (TL_STATE.sort === 'office')
    ? TL_OFFICE_ORDER.filter(k => grouped[k] && grouped[k].length).map(k => ({ key: k, label: t.office_labels[k], officials: grouped[k] }))
    : [{ key: 'all', label: 'Sorted view', officials: visible }];

  for (const g of groups) {
    const isCollapsed = g.key !== 'all' && TL_STATE.collapsed[g.key];
    const officeColor = g.key === 'all' ? '#778ca3' : TL_OFFICE_COLOR[g.key];
    const rowsHeight = g.officials.length * 30;
    body += `<div class="tl-office-group${isCollapsed ? ' collapsed' : ''}" data-office="${g.key}">
          <div class="tl-office-header" data-office="${g.key}">
            <span class="tl-chevron">▾</span>
            <span class="tl-office-color" style="background:${officeColor};"></span>
            <span class="tl-office-label">${g.label}</span>
            <span class="tl-office-count">· ${g.officials.length} officials · ${g.officials.reduce((s, o) => s + o.total_tablets, 0).toLocaleString()} tablets</span>
          </div>
          <div class="tl-office-rows" style="max-height:${rowsHeight}px;">`;

    for (const o of g.officials) {
      const isSel = TL_STATE.selected && TL_STATE.selected !== o.name;
      const fadeClass = (TL_STATE.selected && TL_STATE.selected !== o.name) ? ' fade' : '';
      const selClass = (TL_STATE.selected === o.name) ? ' selected' : '';
      const display = tlDisplayName(o);
      const atf = o.atf_name || o.name;
      // Show the *other* name as the small subtitle so both forms remain
      // visible even after toggling, useful for building a mental map
      // between transliteration and canonical reading.
      const altName = (TL_STATE.nameMode === 'norm' && o.normalized_name && o.normalized_name !== atf)
        ? atf
        : (TL_STATE.nameMode === 'raw' && o.normalized_name && o.normalized_name !== atf)
          ? o.normalized_name
          : o.sub_office.replace(/^.*?-/, '');
      body += `<div class="tl-official${selClass}${fadeClass}" data-name="${esc(o.name)}">
            <div class="tl-name-cell" data-name="${esc(o.name)}">
              <span class="tl-name-marker" style="background:${TL_OFFICE_COLOR[o.office] || '#778ca3'};"></span>
              <span class="tl-name-text" title="${esc(atf)}${o.normalized_name ? ' · ' + esc(o.normalized_name) : ''}${o.phase ? ' · ' + esc(o.sub_office) : ''}">${esc(display)}</span>
              <span class="tl-name-sub" title="${esc(o.sub_office)}">${esc(altName)}</span>
            </div>
            <div class="tl-track" style="width:${trackWidth}px;">`;

      // Tenure band: subtle tint between first and last active period
      if (o.first_year_idx != null && o.last_year_idx != null && periods.length > 0) {
        // first_year_idx / last_year_idx are absolute reign-line indices, but
        // by_period uses period labels, align via index of first/last labels.
        let firstP = -1, lastP = -1;
        for (const [i, p] of periods.entries()) {
          if (firstP < 0 && o.by_period[p]) firstP = i;
          if (o.by_period[p]) lastP = i;
        }
        if (firstP >= 0) {
          const left = firstP * cw;
          const w = (lastP - firstP + 1) * cw;
          body += `<div class="tl-tenure-band" style="left:${left}px;width:${w}px;background:${TL_OFFICE_COLOR[o.office] || '#778ca3'};"></div>`;
        }
      }

      // Bars
      let barIdx = 0;
      periods.forEach((p, i) => {
        const v = o.by_period[p] || 0;
        if (v <= 0) return;
        const ratio = v / maxCellActivity;
        const h = Math.max(3, Math.round(22 * Math.sqrt(ratio)));
        const opacity = 0.45 + 0.55 * Math.min(1, Math.sqrt(ratio));
        const left = i * cw + 2;
        const w = cw - 4;
        const delay = Math.min(0.4, barIdx * 0.005);
        body += `<div class="tl-bar animate" data-name="${esc(o.name)}" data-period="${p}" data-count="${v}" `
          + `style="left:${left}px;width:${w}px;height:${h}px;background:${TL_OFFICE_COLOR[o.office] || '#778ca3'};opacity:${opacity};animation-delay:${delay}s;"></div>`;
        barIdx++;
      });
      body += `</div>
            <div class="tl-meta-cell"><span class="tl-meta-num">${o.total_tablets.toLocaleString()}</span></div>
          </div>`;
    }
    body += `</div></div>`;
  }

  area.innerHTML = axis + body;

  // wire interactions
  // Office header collapse
  area.querySelectorAll('.tl-office-header').forEach(el => {
    el.addEventListener('click', () => {
      const o = el.dataset.office;
      if (o === 'all') return;
      TL_STATE.collapsed[o] = !TL_STATE.collapsed[o];
      el.parentElement.classList.toggle('collapsed', TL_STATE.collapsed[o]);
    });
  });
  // Click name → select official
  area.querySelectorAll('.tl-official').forEach(el => {
    el.addEventListener('click', e => {
      if (e.target.closest('.tl-bar')) return;  // bar click handled separately
      const name = el.dataset.name;
      Router.goto(name === TL_STATE.selected ? { view: 'tl' } : { view: 'tl-official', name });
    });
  });
  // Bar tooltip + click
  const tip = document.getElementById('tlTip');
  area.querySelectorAll('.tl-bar').forEach(el => {
    el.addEventListener('mouseenter', e => {
      const name = el.dataset.name;
      const o = tlOfficialByEither(name);
      const display = o ? tlDisplayName(o) : name;
      const p = el.dataset.period;
      const c = el.dataset.count;
      tip.innerHTML = `<div><span class="t-name">${esc(display)}</span><span class="t-period">${p}</span></div>
                          <div class="t-count">${c} tablet${c == 1 ? '' : 's'}</div>`;
      tip.classList.add('visible');
    });
    el.addEventListener('mousemove', e => {
      tip.style.left = (e.clientX + 12) + 'px';
      tip.style.top = (e.clientY + 12) + 'px';
    });
    el.addEventListener('mouseleave', () => tip.classList.remove('visible'));
    el.addEventListener('click', e => {
      e.stopPropagation();
      Router.goto({ view: 'tl-official', name: el.dataset.name });
    });
  });
  // Period label click → highlight column
  area.querySelectorAll('.tl-period-label').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'tl-period', period: el.dataset.period }));
  });

  // Detail panel state restore
  if (TL_STATE.selected) tlRenderDetailPanel(TL_STATE.selected, outgoing, incoming);
  else document.getElementById('tlDetail').classList.remove('open');

  // Edges overlay
  tlRenderEdges(visible, periods, cw);
}

function tlSelectOfficial(name) {
  TL_STATE.selected = name;
  document.querySelectorAll('.tl-official').forEach(el => {
    el.classList.toggle('selected', el.dataset.name === name);
    el.classList.toggle('fade', !!name && el.dataset.name !== name);
  });
  const detail = document.getElementById('tlDetail');
  if (!name) {
    detail.classList.remove('open');
    // remove any drawn edges
    const old = document.querySelector('.tl-edge-svg'); if (old) old.remove();
    return;
  }
  // Re-build edge maps each time (cheap)
  const outgoing = {}, incoming = {};
  for (const e of timelineData.edges) {
    (outgoing[e.source] = outgoing[e.source] || []).push(e);
    (incoming[e.target] = incoming[e.target] || []).push(e);
  }
  tlRenderDetailPanel(name, outgoing, incoming);
  tlRenderEdges(tlVisibleOfficials(), timelineData.periods, TL_STATE.cellW);
  // Scroll selected official into view inside the timeline
  const row = document.querySelector(`.tl-official[data-name="${CSS.escape(name)}"]`);
  if (row) row.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function tlRenderDetailPanel(name, outgoing, incoming) {
  const o = timelineData.officials.find(x => x.name === name);
  if (!o) return;
  const out = (outgoing[name] || []).slice(0, 10);
  const inc = (incoming[name] || []).slice(0, 10);
  const maxOut = out.length ? out[0].count : 1;
  const maxInc = inc.length ? inc[0].count : 1;

  // Sparkline-ish active span text
  const span = (o.first_period && o.last_period)
    ? `${o.first_period} → ${o.last_period}`
    : 'unknown span';
  const activeYears = Object.keys(o.by_period).length;
  const peakPeriod = Object.entries(o.by_period).sort((a, b) => b[1] - a[1])[0];
  const officeColor = TL_OFFICE_COLOR[o.office] || '#778ca3';

  const edgeRow = (peer, c, max, color) => {
    const peerObj = tlOfficialByEither(peer);
    const peerDisplay = peerObj ? tlDisplayName(peerObj) : peer;
    const peerSub = peerObj ? peerObj.sub_office : '';
    const peerAtf = peerObj ? (peerObj.atf_name || peerObj.name) : peer;
    const titleAttr = peerObj && peerObj.normalized_name && peerObj.normalized_name !== peerAtf
      ? `${peerAtf} · ${peerObj.normalized_name}`
      : peerAtf;
    return `
          <div class="e">
            <span class="nm" data-jump="${esc(peer)}" title="${esc(titleAttr)}${peerSub ? ' · ' + esc(peerSub) : ''}">${esc(peerDisplay)}</span>
            <span class="bar"><span style="width:${Math.round(c / max * 100)}%;background:${color};"></span></span>
            <span class="c">${c}</span>
          </div>`;
  };

  const display = tlDisplayName(o);
  const atfName = o.atf_name || o.name;
  const altLine = (o.normalized_name && o.normalized_name !== atfName)
    ? (TL_STATE.nameMode === 'norm'
      ? `<span style="color:var(--text-dim);font-weight:400;font-size:13px;">(${esc(atfName)})</span>`
      : `<span style="color:var(--text-dim);font-weight:400;font-size:13px;">(${esc(o.normalized_name)})</span>`)
    : '';
  const html = `
        <div class="tl-detail-head">
          <div>
            <h3>
              <span class="tl-detail-badge" style="background:${officeColor};">${o.office}</span>
              ${esc(display)} ${altLine}
            </h3>
            <div class="tl-detail-sub">${esc(o.office_label)} · ${esc(o.sub_office)} · ${span} · ${activeYears} active year${activeYears === 1 ? '' : 's'}${peakPeriod ? ` · peak ${peakPeriod[0]} (${peakPeriod[1]})` : ''}</div>
          </div>
          <span class="tl-detail-close" id="tlDetailClose" title="Close">&times;</span>
        </div>
        <div class="tl-detail-body">
          <div class="tl-stat-row">
            <div class="tl-stat"><div class="v">${o.total_tablets.toLocaleString()}</div><div class="l">Tablets touched</div></div>
            <div class="tl-stat"><div class="v">${o.as_source.toLocaleString()}</div><div class="l">As source</div></div>
            <div class="tl-stat"><div class="v">${o.as_receiver.toLocaleString()}</div><div class="l">As receiver</div></div>
            <div class="tl-stat"><div class="v">${o.as_intermediary.toLocaleString()}</div><div class="l">As giri₃</div></div>
            <div class="tl-stat"><div class="v">${activeYears}</div><div class="l">Years active</div></div>
            <div class="tl-stat"><div class="v">${peakPeriod ? peakPeriod[1] : 0}</div><div class="l">Peak year</div></div>
          </div>
          <div class="tl-network-grid">
            <div>
              <h4>Sent to (top 10)</h4>
              <div class="tl-edge-list" id="tlEdgesOut">
                ${out.length ? out.map(e => edgeRow(e.target, e.count, maxOut, '#ff6b81')).join('') : '<div style="color:var(--text-dim);font-size:11px;">No outgoing transactions recorded.</div>'}
              </div>
            </div>
            <div>
              <h4>Received from (top 10)</h4>
              <div class="tl-edge-list" id="tlEdgesIn">
                ${inc.length ? inc.map(e => edgeRow(e.source, e.count, maxInc, '#00d68f')).join('') : '<div style="color:var(--text-dim);font-size:11px;">No incoming transactions recorded.</div>'}
              </div>
            </div>
          </div>
        </div>`;
  const detail = document.getElementById('tlDetail');
  detail.innerHTML = html;
  detail.classList.add('open');
  document.getElementById('tlDetailClose').addEventListener('click', () => Router.goto({ view: 'tl' }));
  detail.querySelectorAll('.nm[data-jump]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'tl-official', name: el.dataset.jump }));
  });
}

function tlRenderEdges(visible, periods, cw) {
  const area = document.getElementById('tlTrackArea');
  if (!area) return;
  const old = area.querySelector('.tl-edge-svg'); if (old) old.remove();
  if (!TL_STATE.showEdges || !TL_STATE.selected) return;

  const sel = TL_STATE.selected;
  const visibleNames = new Set(visible.map(o => o.name));
  // Edges connecting selected ↔ visible officials
  const ed = timelineData.edges.filter(e => (e.source === sel || e.target === sel) && visibleNames.has(e.source) && visibleNames.has(e.target));
  if (!ed.length) return;

  // Position lookup: row.center.y inside .tl-track-area
  const officials = area.querySelectorAll('.tl-official');
  const yOf = {};
  const areaRect = area.getBoundingClientRect();
  officials.forEach(el => {
    const r = el.getBoundingClientRect();
    yOf[el.dataset.name] = r.top + r.height / 2 - areaRect.top;
  });
  // x at the right edge of the name column, where the track starts
  const nameW = parseInt(getComputedStyle(area.firstElementChild).getPropertyValue('width')) || 200;
  // Better: use the actual axis-name width
  const axisName = area.querySelector('.tl-axis-name');
  const xStart = axisName ? axisName.getBoundingClientRect().right - areaRect.left : 200;

  const maxCount = Math.max(...ed.map(e => e.count));
  const svgNs = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(svgNs, 'svg');
  svg.setAttribute('class', 'tl-edge-svg');
  svg.setAttribute('width', area.clientWidth);
  svg.setAttribute('height', area.clientHeight);

  for (const e of ed) {
    if (yOf[e.source] == null || yOf[e.target] == null) continue;
    const fromSel = e.source === sel;
    const y1 = yOf[e.source], y2 = yOf[e.target];
    // Draw as a Bezier on the LHS, leaving the timeline track area uncluttered.
    const x = xStart + 4;
    const bow = Math.max(20, Math.abs(y1 - y2) * 0.3);
    const d = `M ${x} ${y1} C ${x - bow} ${y1}, ${x - bow} ${y2}, ${x} ${y2}`;
    const path = document.createElementNS(svgNs, 'path');
    path.setAttribute('class', 'tl-edge-path');
    path.setAttribute('d', d);
    path.setAttribute('stroke', fromSel ? '#ff6b81' : '#00d68f');
    path.setAttribute('stroke-width', Math.max(1, Math.min(4, Math.sqrt(e.count / maxCount) * 4)));
    path.setAttribute('opacity', 0.6);
    svg.appendChild(path);
  }
  area.appendChild(svg);
}

// ============================================================
// Animals timeline view (redesigned: hero stacked area + bars +
// direct cell drill-down; lazy /api/animals_cell for tablet lists).
// ============================================================
const AV_STATE = {
  catOn: {
    sheep_adult: true, sheep_young: true, goat_adult: true, goat_young: true,
    cattle_adult: true, cattle_young: true, equids: true, other: true
  },
  query: '',
  sort: 'tablets',
  cellW: 28,
  mode: 'animals',          // animals | tablets, bar height meaning
  showOutliers: true,
  heroMetric: 'absolute',   // absolute | share, area-chart y-axis
  heroFocusYear: null,      // when set, hero zooms to month-level for that year
  selected: null,           // animal name
  flow: 'all',              // all | in | out | external
  tags: new Set(),          // pinned animal names; float to top (or isolate when isolateTags=true)
  isolateTags: false,       // when true, grid shows only tagged rows; default = pin to top
  excludedTablets: new Set(), // P-ids to drop from server-side aggregation
  heroLayout: 'stacked',    // stacked | categories, when 'categories' the
  // chart drops cumulative stacking and uses log
  // y so goats/cattle/equids stop being crushed
  // by udu's order-of-magnitude lead
  lens: 'animals',          // animals | deity | destcat | destination,                                 // which dimension the rows aggregate. Recipient
  // lenses live behind the same grid renderer.
};

// Fetch the timeline with current server-side filters (flow + excludedTablets).
// Picks the endpoint that matches AV_STATE.lens. Returns a payload normalised
// so the rest of the code can read .animals regardless of the lens.
async function avFetchTimeline() {
  const params = new URLSearchParams();
  if (AV_STATE.flow && AV_STATE.flow !== 'all') params.set('flow', AV_STATE.flow);
  if (AV_STATE.excludedTablets.size) params.set('exclude', [...AV_STATE.excludedTablets].join(','));
  const lens = AV_STATE.lens || 'animals';
  let url;
  if (lens === 'animals') {
    url = `${API}/api/animals_timeline${params.toString() ? '?' + params : ''}`;
  } else {
    params.set('lens', lens);
    url = `${API}/api/recipients_timeline?${params}`;
  }
  const r = await fetch(url);
  const data = await r.json();
  // Recipients endpoint returns rows under .rows; normalise.
  if (lens !== 'animals') data.animals = data.rows || [];
  return data;
}

// Re-fetch + re-render when a server-side filter (flow/exclude) changes.
async function avRefreshAfterServerFilter() {
  const view = document.getElementById('avView');
  if (view) view.classList.add('refreshing');
  try { animalsData = await avFetchTimeline(); }
  catch (e) { console.error('animals refetch failed', e); return; }
  finally { if (view) view.classList.remove('refreshing'); }
  avInjectCategoryColors();
  avRenderHero(); avRenderGrid(); avSyncToolbarUI();
  avApplyLensVisibility();
  if (AV_STATE.selected) avRenderDetail(AV_STATE.selected);
}

// Push the server-provided category colors onto :root as CSS variables,
// so existing code that resolves `var(--av-c-X)` Just Works for any
// lens (deity, destination, destcat) without duplicating colour logic.
function avInjectCategoryColors() {
  const cats = animalsData && animalsData.categories;
  if (!cats) return;
  for (const [k, v] of Object.entries(cats)) {
    if (v && v.color) document.documentElement.style.setProperty(`--av-c-${k}`, v.color);
  }
}
const AV_CAT_ORDER = ['sheep_adult', 'sheep_young', 'goat_adult', 'goat_young', 'cattle_adult', 'cattle_young', 'equids', 'other'];
const AV_CAT_COLOR = { sheep_adult: '#22c55e', sheep_young: '#86efac', goat_adult: '#0ea5e9', goat_young: '#7dd3fc', cattle_adult: '#a855f7', cattle_young: '#d8b4fe', equids: '#f59e0b', other: '#94a3b8' };
const AV_CAT_LABEL = { sheep_adult: 'Sheep', sheep_young: 'Lambs', goat_adult: 'Goats', goat_young: 'Kids', cattle_adult: 'Cattle', cattle_young: 'Calves', equids: 'Equids', other: 'Other' };

async function renderAnimalsView() {
  const main = document.getElementById('mainContent');
  const app = document.getElementById('app');
  app.classList.add('timeline-mode');
  app.classList.add('animals-mode');
  if (!animalsData) {
    main.innerHTML = '<div class="empty-state" style="padding:40px;"><div class="spinner"></div> Loading livestock timeline...</div>';
    try { animalsData = await avFetchTimeline(); }
    catch (e) {
      main.innerHTML = '<div class="tl-empty">Failed to load animals data.</div>';
      return;
    }
    avInjectCategoryColors();
  }
  currentTabletId = null;

  const totalCount = animalsData.animals.reduce((s, a) => s + a.total_count, 0);
  const totalTablets = Object.values(animalsData.tablets_by_period).reduce((s, n) => s + n, 0);
  const totalAnimalTerms = animalsData.animals.length;

  main.innerHTML = `
        <div class="anim-view" id="avView">
          <h2><span class="av-pulse"></span> Animals &amp; Livestock</h2>
          <div class="av-subtitle" id="avSubtitle"></div>

          <div class="av-strip">
            <div class="av-stat"><div class="v">${totalCount.toLocaleString()}</div><div class="l">Animals counted</div></div>
            <div class="av-stat"><div class="v">${totalTablets.toLocaleString()}</div><div class="l">Tablets with livestock</div></div>
            <div class="av-stat"><div class="v">${totalAnimalTerms}</div><div class="l">Distinct species/qualifiers</div></div>
            <div class="av-stat"><div class="v">${animalsData.periods.length}</div><div class="l">Regnal-year periods</div></div>
          </div>

          <!-- Hero stacked-area chart: corpus composition over time -->
          <div class="av-hero" id="avHero">
            <div class="av-hero-header">
              <h3 id="avHeroTitle">Composition over time</h3>
              <div class="av-hero-controls">
                <span class="av-mode" id="avHeroMetric" title="Y-axis units">
                  <span class="av-mode-side on" data-metric="absolute">Absolute</span>
                  <span class="av-mode-side"   data-metric="share">% share</span>
                </span>
                <span class="av-mode" id="avHeroLayout" title="In 'By category' mode each category is drawn as its own area from zero with a log y-axis, so smaller categories stop being crushed by udu's scale.">
                  <span class="av-mode-side on" data-layout="stacked">Stacked</span>
                  <span class="av-mode-side"   data-layout="categories">By category</span>
                </span>
                <span class="tb-label" id="avHeroFocusLabel" style="display:none;">Focused</span>
                <span class="av-tb-toggle" id="avHeroBackBtn" style="display:none;">← All reigns</span>
              </div>
            </div>
            <div class="av-hero-chart" id="avHeroChart"></div>
            <div class="av-hero-legend" id="avHeroLegend"></div>
          </div>

          <div class="av-toolbar" id="avToolbar">
            <div style="display:flex;align-items:center;gap:6px;">
              <span class="tb-label">Search</span>
              <input type="text" id="avSearch" placeholder="Filter terms…" />
            </div>
            <div style="display:flex;align-items:center;gap:6px;">
              <span class="tb-label">Sort</span>
              <select id="avSort">
                <option value="tablets">Most tablets</option>
                <option value="total">Most animals</option>
                <option value="name">Name (A–Z)</option>
                <option value="category">By category</option>
              </select>
            </div>
            <div style="display:flex;align-items:center;gap:6px;">
              <span class="tb-label">Bar shows</span>
              <span class="av-mode" id="avMode">
                <span class="av-mode-side on" data-mode="animals">Animals</span>
                <span class="av-mode-side"   data-mode="tablets">Tablets</span>
              </span>
            </div>
            <div style="display:flex;align-items:center;gap:6px;" title="What each row counts: animal terms, divine recipients, destination categories, or specific destinations.">
              <span class="tb-label">Lens</span>
              <span class="av-mode" id="avLens">
                <span class="av-mode-side on" data-lens="animals">Animals</span>
                <span class="av-mode-side"    data-lens="deity">Deities</span>
                <span class="av-mode-side"    data-lens="destcat">Destinations</span>
                <span class="av-mode-side"    data-lens="destination">Specific dest.</span>
              </span>
            </div>
            <div style="display:flex;align-items:center;gap:6px;" title="Filter by Drehem flow direction. 'External' (intake + disbursal) avoids double-counting animals shuffled between bureaus via i3-dab5 / szu ba-ti.">
              <span class="tb-label">Flow</span>
              <span class="av-mode" id="avFlow">
                <span class="av-mode-side on" data-flow="all">All</span>
                <span class="av-mode-side"    data-flow="in">In</span>
                <span class="av-mode-side"    data-flow="out">Out</span>
                <span class="av-mode-side"    data-flow="external">In+Out</span>
              </span>
            </div>
            <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
              <span class="tb-label">Categories</span>
              <span class="av-cat-chip" data-cat="sheep_adult"><span class="av-dot" style="background:var(--av-c-sheep_adult);"></span>Sheep</span>
              <span class="av-cat-chip" data-cat="sheep_young"><span class="av-dot" style="background:var(--av-c-sheep_young);"></span>Lambs</span>
              <span class="av-cat-chip" data-cat="goat_adult"><span class="av-dot" style="background:var(--av-c-goat_adult);"></span>Goats</span>
              <span class="av-cat-chip" data-cat="goat_young"><span class="av-dot" style="background:var(--av-c-goat_young);"></span>Kids</span>
              <span class="av-cat-chip" data-cat="cattle_adult"><span class="av-dot" style="background:var(--av-c-cattle_adult);"></span>Cattle</span>
              <span class="av-cat-chip" data-cat="cattle_young"><span class="av-dot" style="background:var(--av-c-cattle_young);"></span>Calves</span>
              <span class="av-cat-chip" data-cat="equids"><span class="av-dot" style="background:var(--av-c-equids);"></span>Equids</span>
              <span class="av-cat-chip" data-cat="other"><span class="av-dot" style="background:var(--av-c-other);"></span>Other</span>
            </div>
            <div style="display:flex;align-items:center;gap:6px;">
              <span class="tb-label">Zoom</span>
              <input type="range" id="avZoom" min="14" max="42" step="2" />
            </div>
            <div class="av-tb-toggle on" id="avOutTog"   title="Highlight bars where one tablet contributes ≥70 % of the year's total">Outliers</div>
            <div class="av-tb-toggle" id="avExclOutliers" title="Exclude the dominant tablet from every highlighted outlier period">Excl. outliers</div>
            <div style="flex:1;"></div>
            <div class="av-tb-toggle" id="avReset">Reset</div>
          </div>

          <!-- Tag bar: always visible — holds tag chips, exclusion chips, and the P-input. -->
          <div class="av-tagbar" id="avTagbar"></div>

          <div class="av-frame">
            <div class="av-scroll" id="avScroll">
              <div class="av-area" id="avArea"></div>
            </div>
          </div>
          <div class="av-detail" id="avDetail"></div>
        </div>
        <div class="av-tip" id="avTip"></div>
      `;
  avBindToolbar();
  avSyncToolbarUI();
  avRenderHero();
  avRenderGrid();
  avApplyLensVisibility();
}

// The label for one row, depending on the active lens. `plural` toggles
// the noun used in the subtitle ("animal terms" vs "deities" etc).
function avLensRowNoun(plural = false) {
  switch (AV_STATE.lens) {
    case 'deity': return plural ? 'deities' : 'Deity';
    case 'destination': return plural ? 'destinations' : 'Destination';
    case 'destcat': return plural ? 'destination categories' : 'Destination type';
    default: return plural ? 'animal terms' : 'Animal term';
  }
}

// Lens-specific UI tweaks. The categories chip row, hero chart, and
// animal-only outlier toggle all assume the animal taxonomy; hide them
// when a recipient lens is active and re-show on return to animals.
function avApplyLensVisibility() {
  const isAn = AV_STATE.lens === 'animals';
  const hero = document.getElementById('avHero');
  const cats = document.querySelectorAll('#avToolbar > div');
  // The categories chip block is the one that contains .av-cat-chip;
  // find by descendant rather than by index so it's robust.
  cats.forEach(div => {
    if (div.querySelector('.av-cat-chip')) div.style.display = isAn ? '' : 'none';
  });
  if (hero) hero.style.display = isAn ? '' : 'none';
}

function avBindToolbar() {
  const $ = id => document.getElementById(id);
  $('avSearch').addEventListener('input', e => { AV_STATE.query = e.target.value.toLowerCase().trim(); avRenderGrid(); });
  $('avSort').addEventListener('change', e => { AV_STATE.sort = e.target.value; avRenderGrid(); });
  $('avZoom').addEventListener('input', e => {
    AV_STATE.cellW = +e.target.value;
    $('avView').style.setProperty('--av-cell-w', AV_STATE.cellW + 'px');
    avRenderGrid();
  });
  document.querySelectorAll('#avToolbar .av-cat-chip').forEach(el => {
    el.addEventListener('click', () => {
      const c = el.dataset.cat;
      AV_STATE.catOn[c] = !AV_STATE.catOn[c];
      el.classList.toggle('off', !AV_STATE.catOn[c]);
      avRenderGrid();
    });
  });
  // Mode switch
  $('avMode').addEventListener('click', e => {
    const side = e.target.closest('.av-mode-side');
    if (!side) return;
    AV_STATE.mode = side.dataset.mode;
    document.querySelectorAll('#avMode .av-mode-side').forEach(s => s.classList.toggle('on', s === side));
    avRenderGrid();
  });
  // Flow direction (server-side filter, triggers a refetch)
  $('avFlow').addEventListener('click', e => {
    const side = e.target.closest('.av-mode-side');
    if (!side || side.dataset.flow === AV_STATE.flow) return;
    AV_STATE.flow = side.dataset.flow;
    document.querySelectorAll('#avFlow .av-mode-side').forEach(s => s.classList.toggle('on', s === side));
    avRefreshAfterServerFilter();
  });
  // Lens (which dimension the rows aggregate, server-side, refetch).
  $('avLens').addEventListener('click', e => {
    const side = e.target.closest('.av-mode-side');
    if (!side || side.dataset.lens === AV_STATE.lens) return;
    AV_STATE.lens = side.dataset.lens;
    document.querySelectorAll('#avLens .av-mode-side').forEach(s => s.classList.toggle('on', s === side));
    // Switching the lens invalidates the per-animal selection / panel state.
    AV_STATE.selected = null;
    AV_STATE.tags.clear();
    avRefreshAfterServerFilter();
  });
  $('avOutTog').addEventListener('click', () => {
    AV_STATE.showOutliers = !AV_STATE.showOutliers;
    $('avOutTog').classList.toggle('on', AV_STATE.showOutliers);
    avRenderGrid();
  });
  $('avExclOutliers').addEventListener('click', () => {
    // Collect the dominant tablet from every bar that qualifies as an outlier
    // (one tablet ≥70 % of the period total, with ≥20 animals total).
    const toExclude = new Set();
    document.querySelectorAll('.av-bar').forEach(el => {
      const tot = +el.dataset.total;
      const mx = +el.dataset.max;
      const top = el.dataset.topTablet;
      if (top && tot >= 20 && mx / tot >= 0.7) toExclude.add(top);
    });
    if (!toExclude.size) return;
    toExclude.forEach(id => AV_STATE.excludedTablets.add(id));
    avRefreshAfterServerFilter();
  });
  // metric toggle
  $('avHeroMetric').addEventListener('click', e => {
    const side = e.target.closest('.av-mode-side');
    if (!side) return;
    AV_STATE.heroMetric = side.dataset.metric;
    document.querySelectorAll('#avHeroMetric .av-mode-side').forEach(s => s.classList.toggle('on', s === side));
    avRenderHero();
  });
  // stacked vs by-category
  $('avHeroLayout').addEventListener('click', e => {
    const side = e.target.closest('.av-mode-side');
    if (!side) return;
    AV_STATE.heroLayout = side.dataset.layout;
    document.querySelectorAll('#avHeroLayout .av-mode-side').forEach(s => s.classList.toggle('on', s === side));
    avRenderHero();
  });
  $('avHeroBackBtn').addEventListener('click', () => {
    AV_STATE.heroFocusYear = null;
    avRenderHero();
  });
  $('avReset').addEventListener('click', () => {
    const hadServerFilter = AV_STATE.flow !== 'all' || AV_STATE.excludedTablets.size > 0;
    Object.keys(AV_STATE.catOn).forEach(k => AV_STATE.catOn[k] = true);
    AV_STATE.query = '';
    AV_STATE.sort = 'tablets';
    AV_STATE.cellW = 28;
    AV_STATE.mode = 'animals';
    AV_STATE.showOutliers = true;
    AV_STATE.heroMetric = 'absolute';
    AV_STATE.heroFocusYear = null;
    AV_STATE.heroLayout = 'stacked';
    AV_STATE.lens = 'animals';
    AV_STATE.selected = null;
    AV_STATE.flow = 'all';
    AV_STATE.tags.clear();
    AV_STATE.isolateTags = false;
    AV_STATE.excludedTablets.clear();
    $('avSearch').value = '';
    $('avSort').value = 'tablets';
    $('avZoom').value = 28;
    $('avView').style.setProperty('--av-cell-w', '28px');
    document.querySelectorAll('#avToolbar .av-cat-chip').forEach(el => el.classList.remove('off'));
    document.querySelectorAll('#avMode .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.mode === 'animals'));
    document.querySelectorAll('#avHeroMetric .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.metric === 'absolute'));
    document.querySelectorAll('#avHeroLayout .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.layout === 'stacked'));
    document.querySelectorAll('#avLens .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.lens === 'animals'));
    document.querySelectorAll('#avFlow .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.flow === 'all'));
    $('avOutTog').classList.add('on');
    $('avDetail').classList.remove('open');
    if (hadServerFilter) avRefreshAfterServerFilter();
    else { avRenderHero(); avRenderGrid(); avRenderTagbar(); }
  });
}

// Toggle an animal name into AV_STATE.tags. Tags are a client-side
// allow-list, if non-empty, the grid shows only those animals.
function avToggleTag(name) {
  if (AV_STATE.tags.has(name)) AV_STATE.tags.delete(name);
  else AV_STATE.tags.add(name);
  avRenderTagbar();
  avRenderGrid();
}

// Toggle a tablet ID in the excluded set, then refetch (server-side filter).
async function avToggleExcludedTablet(id) {
  if (AV_STATE.excludedTablets.has(id)) AV_STATE.excludedTablets.delete(id);
  else AV_STATE.excludedTablets.add(id);
  await avRefreshAfterServerFilter();
  // If the cell drilldown is open for the cell we're excluding from,
  // re-fetch its panel too so the per-tablet list updates.
  const detail = document.getElementById('avDetail');
  if (detail && detail.classList.contains('open') && detail.dataset.cellAnimal && detail.dataset.cellPeriod) {
    avShowCellDrilldown(detail.dataset.cellAnimal, detail.dataset.cellPeriod, detail.dataset.cellGran);
  }
}

// tag bar: chips + isolate
// toggle. Middle: excluded-tablet chips. Right: always-on P-number input.
function avRenderTagbar() {
  const bar = document.getElementById('avTagbar');
  if (!bar) return;
  const tags = [...AV_STATE.tags];
  const excluded = [...AV_STATE.excludedTablets];
  let html = '';

  // ── Tag chips ──────────────────────────────────────────────────────
  if (tags.length) {
    html += `<span class="tg-label">${AV_STATE.isolateTags ? 'Showing only' : 'Pinned'}</span>`;
    for (const t of tags) {
      html += `<span class="tg-chip" title="Click × to unpin">${esc(t)}<span class="x" data-rm-tag="${esc(t)}">&times;</span></span>`;
    }
    const isoLabel = AV_STATE.isolateTags ? 'Show all' : 'Isolate';
    const isoTitle = AV_STATE.isolateTags
      ? 'Show all rows — pinned animals float to top'
      : 'Show only pinned animals';
    html += `<span class="tg-isolate${AV_STATE.isolateTags ? ' on' : ''}" id="avIsolateTog" title="${isoTitle}">${isoLabel}</span>`;
    html += `<span class="tg-clear" data-clear="tags">Clear</span>`;
  }

  // ── Excluded-tablet chips ──────────────────────────────────────────
  if (excluded.length) {
    if (tags.length) html += `<span style="width:1px;height:18px;background:var(--border);margin:0 4px;display:inline-block;"></span>`;
    html += `<span class="tg-label">Excluded</span>`;
    for (const id of excluded) {
      html += `<span class="tg-chip exclude" title="Click × to re-include">P${esc(id)}<span class="x" data-rm-excl="${esc(id)}">&times;</span></span>`;
    }
    html += `<span class="tg-clear" data-clear="excluded">Clear</span>`;
  }

  // ── P-number input (always right-aligned) ──────────────────────────
  html += `<span style="flex:1;"></span>`;
  html += `<span class="tg-label">Exclude P</span>`;
  html += `<input class="tg-excl-input" id="avExclInput" placeholder="127971, 104083 …" autocomplete="off" spellcheck="false" />`;
  html += `<span class="tg-btn" id="avExclAdd" title="Add to excluded list">+</span>`;

  bar.innerHTML = html;

  // ── Wire events ────────────────────────────────────────────────────
  bar.querySelectorAll('[data-rm-tag]').forEach(el =>
    el.addEventListener('click', () => avToggleTag(el.dataset.rmTag)));
  bar.querySelectorAll('[data-rm-excl]').forEach(el =>
    el.addEventListener('click', () => avToggleExcludedTablet(el.dataset.rmExcl)));
  bar.querySelectorAll('[data-clear]').forEach(el =>
    el.addEventListener('click', () => {
      if (el.dataset.clear === 'tags') {
        AV_STATE.tags.clear(); AV_STATE.isolateTags = false;
        avRenderTagbar(); avRenderGrid();
      } else {
        AV_STATE.excludedTablets.clear(); avRefreshAfterServerFilter();
      }
    }));
  const isolateTog = document.getElementById('avIsolateTog');
  if (isolateTog) isolateTog.addEventListener('click', () => {
    AV_STATE.isolateTags = !AV_STATE.isolateTags;
    avRenderTagbar(); avRenderGrid();
  });

  const exclInput = document.getElementById('avExclInput');
  const exclAdd = document.getElementById('avExclAdd');
  const doExclude = () => {
    const val = exclInput.value.trim();
    if (!val) return;
    val.split(/[,\s]+/)
      .map(s => s.replace(/^[Pp]/, '').trim())
      .filter(Boolean)
      .forEach(id => AV_STATE.excludedTablets.add(id));
    exclInput.value = '';
    avRefreshAfterServerFilter();
  };
  exclInput.addEventListener('keydown', e => { if (e.key === 'Enter') doExclude(); });
  exclAdd.addEventListener('click', doExclude);
}
function avSyncToolbarUI() {
  document.getElementById('avSearch').value = AV_STATE.query;
  document.getElementById('avSort').value = AV_STATE.sort;
  document.getElementById('avZoom').value = AV_STATE.cellW;
  document.querySelectorAll('#avToolbar .av-cat-chip').forEach(el => {
    const c = el.dataset.cat;
    el.classList.toggle('off', !AV_STATE.catOn[c]);
  });
  document.querySelectorAll('#avMode .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.mode === AV_STATE.mode));
  document.querySelectorAll('#avHeroMetric .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.metric === AV_STATE.heroMetric));
  document.querySelectorAll('#avHeroLayout .av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.layout === AV_STATE.heroLayout));
  const lensSeg = document.getElementById('avLens');
  if (lensSeg) lensSeg.querySelectorAll('.av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.lens === AV_STATE.lens));
  const flowSeg = document.getElementById('avFlow');
  if (flowSeg) flowSeg.querySelectorAll('.av-mode-side').forEach(s => s.classList.toggle('on', s.dataset.flow === AV_STATE.flow));
  document.getElementById('avOutTog').classList.toggle('on', AV_STATE.showOutliers);
  avRenderTagbar();
}

function avVisibleAnimals() {
  // When isolating, show only tagged rows (search/category ignored).
  // Otherwise apply normal filters, then float tagged rows to the top.
  let list;
  if (AV_STATE.tags.size > 0 && AV_STATE.isolateTags) {
    list = animalsData.animals.filter(a => AV_STATE.tags.has(a.name));
  } else {
    list = animalsData.animals.slice();
    if (AV_STATE.lens === 'animals') {
      list = list.filter(a => AV_STATE.catOn[a.category]);
    }
    if (AV_STATE.query) {
      const q = AV_STATE.query;
      list = list.filter(a => a.name.toLowerCase().includes(q) || a.category.includes(q));
    }
  }
  switch (AV_STATE.sort) {
    case 'total': list.sort((a, b) => b.total_count - a.total_count); break;
    case 'name': list.sort((a, b) => a.name.localeCompare(b.name)); break;
    case 'category': list.sort((a, b) => a.category.localeCompare(b.category) || b.total_tablets - a.total_tablets); break;
    default: list.sort((a, b) => b.total_tablets - a.total_tablets);
  }
  // Float tagged rows to top, preserving their relative sort order.
  if (AV_STATE.tags.size > 0 && !AV_STATE.isolateTags) {
    const pinned = list.filter(a => AV_STATE.tags.has(a.name));
    const rest = list.filter(a => !AV_STATE.tags.has(a.name));
    list = [...pinned, ...rest];
  }
  return list;
}

function avReignBands(periods) {
  const REIGN_NAMES = { 'Š': 'Šulgi', 'AS': 'Amar-Suen', 'ŠS': 'Šū-Suen', 'IS': 'Ibbi-Suen' };
  // Green-tinted reign bands so the animals view feels distinct.
  const REIGN_COLORS = { 'Š': '#0e6a47', 'AS': '#137a4a', 'ŠS': '#1a8a5a', 'IS': '#1f9a6a' };
  const bands = [];
  let curr = null;
  periods.forEach((p, i) => {
    const pre = p.split('.')[0];
    if (!curr || curr.prefix !== pre) {
      if (curr) bands.push(curr);
      curr = { prefix: pre, name: REIGN_NAMES[pre] || pre, color: REIGN_COLORS[pre] || '#666', start: i, end: i };
    } else curr.end = i;
  });
  if (curr) bands.push(curr);
  return bands;
}

function avRenderGrid() {
  const a = animalsData;
  if (!a) return;
  const cw = AV_STATE.cellW;
  const periods = a.periods;
  const trackWidth = periods.length * cw;

  const visible = avVisibleAnimals();
  const subtitle = document.getElementById('avSubtitle');
  const visTotal = visible.reduce((s, x) => s + x.total_count, 0);
  const visTabs = visible.reduce((s, x) => s + x.total_tablets, 0);
  subtitle.textContent =
    `${visible.length} of ${a.animals.length} ${avLensRowNoun(true)} · ${visTotal.toLocaleString()} animals · ${visTabs.toLocaleString()} tablet appearances · ${periods[0]} → ${periods[periods.length - 1]}`;

  // max for bar scaling
  const valOf = (x, p) => AV_STATE.mode === 'tablets'
    ? (x.by_period_tablets[p] || 0)
    : (x.by_period[p] || 0);
  let maxV = 1;
  for (const x of visible) {
    for (const p of periods) {
      const v = valOf(x, p);
      if (v > maxV) maxV = v;
    }
  }

  const reignBands = avReignBands(periods);
  const reignStarts = new Set(reignBands.map(b => b.start));
  const area = document.getElementById('avArea');

  // ─── Axis ─────────────────────────────────────────────
  let html = `<div class="av-axis">
        <div class="av-axis-name">${avLensRowNoun()}</div>
        <div class="av-axis-track" style="width:${trackWidth}px;">`;
  for (const b of reignBands) {
    const left = b.start * cw + 1;
    const w = (b.end - b.start + 1) * cw - 2;
    html += `<div class="av-reign-band" style="left:${left}px;width:${w}px;background:${b.color};">${esc(b.name)}</div>`;
  }
  periods.forEach((p, i) => {
    const reign = reignStarts.has(i);
    html += `<div class="av-period-marker${reign ? ' reign' : ''}" style="left:${i * cw}px;"></div>`;
    html += `<div class="av-period-label${reign ? ' reign-start' : ''}" data-period="${esc(p)}" style="left:${i * cw}px;width:${cw}px;">${esc(p)}</div>`;
  });
  html += `</div><div class="av-axis-meta">${AV_STATE.mode === 'tablets' ? 'Tablets · animals' : 'Animals · tablets'}</div></div>`;

  // ─── Animal rows ──────────────────────────────────────
  visible.forEach((x, idx) => {
    const cat = x.category;
    const color = `var(--av-c-${cat})`;
    const isSel = AV_STATE.selected === x.name;
    const fade = AV_STATE.selected && AV_STATE.selected !== x.name;
    const tagged = AV_STATE.tags.has(x.name);
    html += `<div class="av-row${isSel ? ' selected' : ''}${fade ? ' fade' : ''}${tagged ? ' tagged' : ''}" data-name="${esc(x.name)}" style="animation-delay:${Math.min(0.4, idx * 0.012)}s;">
          <div class="av-name-cell" data-name="${esc(x.name)}">
            <span class="av-name-marker" style="background:${color};"></span>
            <span class="av-name-text" title="${esc(x.name)}">${esc(x.name)}</span>
            <span class="av-name-cat">${esc(cat.replace('_', ' '))}</span>
            <span class="av-tag-add" data-tag="${esc(x.name)}" title="${tagged ? 'Unpin this animal' : 'Pin to top — keeps all rows visible, tagged rows float up'}">${tagged ? '✓ tag' : '+ tag'}</span>
          </div>
          <div class="av-track" style="width:${trackWidth}px;">`;
    let barI = 0;
    periods.forEach((p, i) => {
      const v = valOf(x, p);
      if (v <= 0) return;
      const ratio = v / maxV;
      const h = Math.max(3, Math.round((parseInt(getComputedStyle(document.documentElement).getPropertyValue('--av-row-h')) || 26) * 0.85 * Math.sqrt(ratio)));
      const op = 0.55 + 0.45 * Math.sqrt(ratio);
      const left = i * cw + 2;
      const w = cw - 4;
      // Outlier flag: in this period one tablet contributes ≥70 %
      // of the term's total, likely a single anomalous tablet.
      const tot = x.by_period[p] || 0;
      const mx = x.by_period_max[p] || 0;
      const topTablet = x.by_period_top ? (x.by_period_top[p] || '') : '';
      const outlier = AV_STATE.showOutliers && tot > 0 && (mx / tot) >= 0.7 && tot >= 20;
      const dy = Math.min(0.5, barI * 0.005);
      html += `<div class="av-bar${outlier ? ' outlier' : ''}" data-name="${esc(x.name)}" data-period="${esc(p)}" data-count="${v}" data-tablets="${x.by_period_tablets[p] || 0}" data-total="${tot}" data-max="${mx}" data-top-tablet="${esc(topTablet)}" style="left:${left}px;width:${w}px;height:${h}px;background:${color};opacity:${op};animation-delay:${dy}s;"></div>`;
      barI++;
    });
    html += `</div>
          <div class="av-meta-cell"><span class="av-meta-num">${(AV_STATE.mode === 'tablets' ? x.total_tablets : x.total_count).toLocaleString()}</span><span class="av-meta-second">${AV_STATE.mode === 'tablets' ? '· ' + x.total_count.toLocaleString() + ' an.' : '· ' + x.total_tablets.toLocaleString() + ' tab.'}</span></div>
        </div>`;
  });

  area.innerHTML = html;

  // Interactions
  const tip = document.getElementById('avTip');
  area.querySelectorAll('.av-bar').forEach(el => {
    el.addEventListener('mouseenter', () => {
      const name = el.dataset.name;
      const p = el.dataset.period;
      const c = +el.dataset.count;
      const t = +el.dataset.tablets;
      const tot = +el.dataset.total;
      const mx = +el.dataset.max;
      let extra = '';
      if (AV_STATE.mode === 'tablets')
        extra = `<div class="t-count">${t} tablet${t === 1 ? '' : 's'} · ${tot.toLocaleString()} animals</div>`;
      else
        extra = `<div class="t-count">${tot.toLocaleString()} animals · ${t} tablet${t === 1 ? '' : 's'}</div>`;
      if (mx > 0 && tot > 0 && mx / tot >= 0.7 && tot >= 20)
        extra += `<div style="color:#ffd166;margin-top:2px;">Single tablet ≥${Math.round(mx / tot * 100)}% of total</div>`;
      tip.innerHTML = `<div><span class="t-name">${esc(name)}</span><span class="t-period">${esc(p)}</span></div>${extra}`;
      tip.classList.add('visible');
    });
    el.addEventListener('mousemove', e => {
      tip.style.left = (e.clientX + 12) + 'px';
      tip.style.top = (e.clientY + 12) + 'px';
    });
    el.addEventListener('mouseleave', () => tip.classList.remove('visible'));
    el.addEventListener('click', e => {
      // Bar click → cell drill-down (animal × period → tablet list).
      // Hold Shift / cmd to instead select the animal row.
      // Cell drill-down only makes sense for the animals lens (the
      // recipients timeline doesn't have per-(recipient × period) tablet
      // lists yet). For other lenses, open the recipient detail panel.
      if (e.shiftKey || e.metaKey || AV_STATE.lens !== 'animals') {
        Router.goto({ view: 'an-animal', name: el.dataset.name });
      } else {
        Router.goto({ view: 'an-cell', animal: el.dataset.name, period: el.dataset.period });
      }
    });
  });
  area.querySelectorAll('.av-row').forEach(el => {
    el.addEventListener('click', e => {
      if (e.target.closest('.av-bar')) return;
      if (e.target.closest('.av-tag-add')) {
        // toggle allow-list membership
        avToggleTag(el.dataset.name);
        e.stopPropagation();
        return;
      }
      Router.goto(el.dataset.name === AV_STATE.selected ? { view: 'an' } : { view: 'an-animal', name: el.dataset.name });
    });
  });
  area.querySelectorAll('.av-period-label').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'an-period', period: el.dataset.period }));
  });

  if (AV_STATE.selected) avRenderDetail(AV_STATE.selected);
  else document.getElementById('avDetail').classList.remove('open');
}

// Hero stacked-area chart: corpus composition over time (categories).
// Two metrics: absolute animal counts or % share.
// Two zoom levels: full reign sequence (year) or single-year (12 months).
function avRenderHero() {
  const a = animalsData;
  const chart = document.getElementById('avHeroChart');
  const title = document.getElementById('avHeroTitle');
  const focusLabel = document.getElementById('avHeroFocusLabel');
  const backBtn = document.getElementById('avHeroBackBtn');
  const legend = document.getElementById('avHeroLegend');
  if (!chart) return;
  const focus = AV_STATE.heroFocusYear;
  const cats = AV_CAT_ORDER.filter(c => AV_STATE.catOn[c]);

  // Build the (period × category) sum grid for whichever zoom level.
  let periods, catMatrix, periodKind;
  if (focus) {
    // Single-year monthly view: 12 buckets, fixed order
    periods = Array.from({ length: 12 }, (_, i) => `${focus}.${String(i + 1).padStart(2, '0')}`);
    periodKind = 'month';
    catMatrix = {};
    for (const p of periods) catMatrix[p] = {};
    for (const x of a.animals) {
      if (!AV_STATE.catOn[x.category]) continue;
      for (const p of periods) {
        const v = x.by_month[p] || 0;
        if (v > 0) catMatrix[p][x.category] = (catMatrix[p][x.category] || 0) + v;
      }
    }
    title.textContent = `Composition during ${focus} (months)`;
    focusLabel.textContent = focus;
    focusLabel.style.display = '';
    backBtn.style.display = '';
  } else {
    periods = a.periods;
    periodKind = 'year';
    catMatrix = {};
    for (const p of periods) catMatrix[p] = {};
    for (const x of a.animals) {
      if (!AV_STATE.catOn[x.category]) continue;
      for (const p of periods) {
        const v = x.by_period[p] || 0;
        if (v > 0) catMatrix[p][x.category] = (catMatrix[p][x.category] || 0) + v;
      }
    }
    title.textContent = `Composition over time — ${periods[0]} → ${periods[periods.length - 1]}`;
    focusLabel.style.display = 'none';
    backBtn.style.display = 'none';
  }

  // fixed dims; viewBox lets the SVG
  // fills the container width.
  const W = 1200, H = 280, padL = 50, padR = 14, padT = 18, padB = 40;
  const innerW = W - padL - padR, innerH = H - padT - padB;
  const xs = i => padL + (periods.length <= 1 ? innerW / 2 : (i / (periods.length - 1)) * innerW);

  // Compute totals per period (for share mode) and a y-max
  const totals = periods.map(p => Object.values(catMatrix[p] || {}).reduce((s, v) => s + v, 0));
  // Layout:
  //   stacked, cumulative areas, linear-y (or share-normalised)
  //   categories, one area per category from y=0, log-y; lets goats /
  //                cattle / equids stay visible when udu dwarfs them
  const useLog = AV_STATE.heroLayout === 'categories';
  const useShare = AV_STATE.heroMetric === 'share' && !useLog;
  const totalMax = Math.max(1, ...totals);
  // Per-category max across all periods (for log scale)
  const catMax = Math.max(1, ...periods.flatMap(p => cats.map(c => (catMatrix[p] || {})[c] || 0)));
  const yMaxAbs = useLog ? catMax : totalMax;
  const yMax = useShare ? 100 : yMaxAbs;
  const ys = useLog
    ? (v => padT + innerH - (Math.log10(Math.max(1, v)) / Math.log10(Math.max(10, yMaxAbs))) * innerH)
    : (v => padT + innerH - (v / yMax) * innerH);

  // For each period, build a cumulative stack (bottom→top in cat order)
  // For "share" mode, normalize each period's stack to 100 %.
  const stack = periods.map((p, i) => {
    const cm = catMatrix[p] || {};
    const total = totals[i] || 0;
    const out = {};
    let cum = 0;
    for (const c of cats) {
      const v = cm[c] || 0;
      out[c] = { from: cum, to: cum + v };
      cum += v;
    }
    if (AV_STATE.heroMetric === 'share' && total > 0) {
      for (const c of cats) {
        out[c].from = (out[c].from / total) * 100;
        out[c].to = (out[c].to / total) * 100;
      }
    }
    return out;
  });

  // Build a smoothed area path per category with monotone-cubic interpolation
  const smoothPath = (pts) => {
    if (!pts.length) return '';
    if (pts.length === 1) return `M ${pts[0][0]} ${pts[0][1]}`;
    // Bezier interpolation between consecutive points
    let d = `M ${pts[0][0].toFixed(1)} ${pts[0][1].toFixed(1)}`;
    for (let i = 1; i < pts.length; i++) {
      const [px, py] = pts[i - 1];
      const [cx, cy] = pts[i];
      const mx = (px + cx) / 2;
      d += ` C ${mx.toFixed(1)} ${py.toFixed(1)}, ${mx.toFixed(1)} ${cy.toFixed(1)}, ${cx.toFixed(1)} ${cy.toFixed(1)}`;
    }
    return d;
  };

  // Reign tick lines + labels
  let reignTicks = '';
  let prevPre = '';
  periods.forEach((p, i) => {
    const pre = p.split('.')[0];
    if (pre !== prevPre) {
      reignTicks += `<line x1="${xs(i).toFixed(1)}" x2="${xs(i).toFixed(1)}" y1="${padT}" y2="${H - padB}" stroke="rgba(52,211,153,0.18)" stroke-dasharray="2 4" />`;
      if (!focus) {
        reignTicks += `<text x="${(xs(i) + 4).toFixed(1)}" y="${(padT + 12).toFixed(1)}" font-size="10" fill="#34d399">${pre}</text>`;
      }
      prevPre = pre;
    }
  });

  // y-axis ticks: log decades or linear
  const fmt = t => useShare ? Math.round(t) + '%'
    : t >= 1000 ? (t / 1000).toLocaleString(undefined, { maximumFractionDigits: 1 }) + 'k'
      : Math.round(t).toLocaleString();
  const ticks = useLog
    ? (() => {
      const out = [];
      for (let p = 0; Math.pow(10, p) <= yMaxAbs * 1.05; p++) out.push(Math.pow(10, p));
      return out;
    })()
    : (useShare ? [0, 25, 50, 75, 100]
      : [0, yMax * 0.25, yMax * 0.5, yMax * 0.75, yMax]);
  const yLabels = ticks.map(t => `
        <line x1="${padL}" x2="${W - padR}" y1="${ys(t).toFixed(1)}" y2="${ys(t).toFixed(1)}" stroke="rgba(255,255,255,0.04)"/>
        <text x="${padL - 6}" y="${(ys(t) + 3).toFixed(1)}" font-size="9" fill="#7a8aa0" text-anchor="end">${fmt(t)}</text>
      `).join('');

  // Areas. We paint each layer all the way down to the chart baseline
  // and let z-order do the stacking, every visible edge is a single
  // smoothed curve, so adjacent layers always tack together (no slivers
  // from a smoothed top meeting a straight bottom).
  const baseY = ys(useLog ? 1 : 0);
  const drawArea = (cat, valuesPerPeriod, fillOpacity, strokeOpacity) => {
    const topPts = periods.map((p, i) => [xs(i), ys(valuesPerPeriod[i] || (useLog ? 1 : 0))]);
    const fwd = smoothPath(topPts);
    const closeRight = `L ${xs(periods.length - 1).toFixed(1)} ${baseY.toFixed(1)}`;
    const closeLeft = `L ${xs(0).toFixed(1)} ${baseY.toFixed(1)} Z`;
    return `<path d="${fwd} ${closeRight} ${closeLeft}" fill="${AV_CAT_COLOR[cat]}" fill-opacity="${fillOpacity}" stroke="${AV_CAT_COLOR[cat]}" stroke-width="1.4" stroke-opacity="${strokeOpacity}">
          <title>${AV_CAT_LABEL[cat]}</title>
        </path>`;
  };
  let areas = '';
  if (useLog) {
    // Each category as its own area, semi-transparent, so overlaps read.
    // Paint largest-on-average last so the smaller ones don't get buried.
    const order = cats.slice().sort((a, b) => {
      const sumA = periods.reduce((s, p) => s + ((catMatrix[p] || {})[a] || 0), 0);
      const sumB = periods.reduce((s, p) => s + ((catMatrix[p] || {})[b] || 0), 0);
      return sumB - sumA;
    });
    for (const c of order) {
      const vals = periods.map(p => (catMatrix[p] || {})[c] || 0);
      areas += drawArea(c, vals, 0.32, 0.9);
    }
  } else {
    // Stacked, painted top-down (highest cumulative layer first) so each
    // layer's bottom is hidden behind the next layer's smoothed top.
    for (let ci = cats.length - 1; ci >= 0; ci--) {
      const c = cats[ci];
      const tops = periods.map((p, i) => stack[i][c].to);
      areas += drawArea(c, tops, 0.78, 0.5);
    }
  }

  // X-axis labels: show every Nth period
  const labelStep = focus ? 1 : Math.max(1, Math.ceil(periods.length / 16));
  let xLabels = '';
  periods.forEach((p, i) => {
    if (i % labelStep !== 0 && i !== periods.length - 1) return;
    const label = focus ? p.split('.').pop() : p;
    xLabels += `<text x="${xs(i).toFixed(1)}" y="${(H - padB + 14).toFixed(1)}" font-size="9" fill="#7a8aa0" text-anchor="middle">${esc(label)}</text>`;
  });

  // Hover guideline
  chart.innerHTML = `<svg id="avHeroSvg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" style="width:100%;height:280px;display:block;">
        ${yLabels}
        ${reignTicks}
        ${areas}
        ${xLabels}
        <line id="avHeroGuide" x1="0" x2="0" y1="${padT}" y2="${H - padB}" stroke="rgba(52,211,153,0.6)" stroke-width="1" opacity="0"/>
      </svg>`;

  legend.innerHTML = cats.map(c => `
        <span class="av-hero-leg" data-cat="${c}">
          <span class="av-dot" style="background:${AV_CAT_COLOR[c]};"></span>${AV_CAT_LABEL[c]}
        </span>`).join('');

  // Hover & click on the chart
  const svg = document.getElementById('avHeroSvg');
  const guide = document.getElementById('avHeroGuide');
  const tip = document.getElementById('avTip');
  svg.addEventListener('mousemove', e => {
    const rect = svg.getBoundingClientRect();
    const fx = (e.clientX - rect.left) / rect.width * W;
    // Snap to nearest period
    let nearest = 0, best = Infinity;
    periods.forEach((p, i) => {
      const d = Math.abs(xs(i) - fx);
      if (d < best) { best = d; nearest = i; }
    });
    const xSnap = xs(nearest);
    guide.setAttribute('x1', xSnap);
    guide.setAttribute('x2', xSnap);
    guide.setAttribute('opacity', '1');
    const p = periods[nearest];
    const cm = catMatrix[p] || {};
    const total = totals[nearest] || 0;
    let lines = `<div><span class="t-name">${esc(p)}</span></div>
                     <div class="t-count">${total.toLocaleString()} animals</div>`;
    for (const c of cats) {
      const v = cm[c] || 0;
      if (v <= 0) continue;
      const pct = total > 0 ? Math.round(v / total * 100) : 0;
      lines += `<div style="display:flex;align-items:center;gap:6px;color:#cbd5e1;">
            <span style="width:8px;height:8px;border-radius:2px;background:${AV_CAT_COLOR[c]};"></span>
            ${AV_CAT_LABEL[c]}: ${v.toLocaleString()} (${pct}%)
          </div>`;
    }
    tip.innerHTML = lines;
    tip.classList.add('visible');
    tip.style.left = (e.clientX + 12) + 'px';
    tip.style.top = (e.clientY + 12) + 'px';
  });
  svg.addEventListener('mouseleave', () => {
    guide.setAttribute('opacity', '0');
    tip.classList.remove('visible');
  });
  svg.addEventListener('click', e => {
    const rect = svg.getBoundingClientRect();
    const fx = (e.clientX - rect.left) / rect.width * W;
    let nearest = 0, best = Infinity;
    periods.forEach((p, i) => {
      const d = Math.abs(xs(i) - fx);
      if (d < best) { best = d; nearest = i; }
    });
    const p = periods[nearest];
    if (!focus && periodKind === 'year') {
      // Drill into monthly view of that year
      AV_STATE.heroFocusYear = p;
      avRenderHero();
    } else {
      // already monthly
      Router.goto({ view: 'an-period', period: p, gran: periodKind });
    }
  });
}

// Click a single bar → open detail panel listing the tablets that
// contributed to that exact (animal × period) cell.
async function avShowCellDrilldown(animal, period, granularity) {
  granularity = granularity || (period.split('.').length === 3 ? 'month' : 'year');
  const detail = document.getElementById('avDetail');
  // Stash on the panel so avToggleExcludedTablet can re-fetch the same cell.
  detail.dataset.cellAnimal = animal;
  detail.dataset.cellPeriod = period;
  detail.dataset.cellGran = granularity;
  detail.classList.add('open');
  detail.innerHTML = `<div class="av-detail-head">
          <div>
            <h3><span class="av-detail-badge" style="background:#34d399;">CELL</span> ${esc(animal)} · ${esc(period)}</h3>
            <div class="av-detail-sub">Loading tablets…</div>
          </div>
          <span class="av-detail-close" id="avDetailClose">&times;</span>
        </div>
        <div class="av-detail-body"><div class="loading"><div class="spinner"></div> Loading…</div></div>`;
  document.getElementById('avDetailClose').addEventListener('click', () => Router.goto({ view: 'an' }));

  // Honour active flow / exclude filters when fetching the cell, so the
  // drill-down agrees with whatever the chart currently shows.
  const cellParams = new URLSearchParams({
    animal, period, granularity,
  });
  if (AV_STATE.flow && AV_STATE.flow !== 'all') cellParams.set('flow', AV_STATE.flow);
  if (AV_STATE.excludedTablets.size) cellParams.set('exclude', [...AV_STATE.excludedTablets].join(','));

  let cell;
  try {
    const r = await fetch(`${API}/api/animals_cell?${cellParams}`);
    cell = await r.json();
  } catch (e) {
    detail.querySelector('.av-detail-body').innerHTML = '<div class="tl-empty">Failed to load drill-down.</div>';
    return;
  }
  const x = animalsData.animals.find(a => a.name === animal);
  const color = x ? `var(--av-c-${x.category})` : '#34d399';
  const cat = x ? x.category : 'other';
  const tablets = cell.tablets;
  const max = tablets.length ? tablets[0].count : 1;
  const sum = cell.total_count || 0;
  const dominant = tablets.length && sum > 0 && tablets[0].count / sum >= 0.7;

  detail.innerHTML = `<div class="av-detail-head">
          <div>
            <h3>
              <span class="av-detail-badge" style="background:${color};">${esc(cat.replace('_', ' '))}</span>
              ${esc(animal)} · ${esc(period)}
            </h3>
            <div class="av-detail-sub">${cell.total_count.toLocaleString()} animals across ${cell.total_tablets.toLocaleString()} tablets · click any P-id to open · click <span style="color:#ff8aa0;">×</span> to exclude that tablet from totals</div>
          </div>
          <span class="av-detail-close" id="avDetailClose">&times;</span>
        </div>
        <div class="av-detail-body">
          ${dominant ? `<div class="av-warn">Tablet P${esc(tablets[0].tablet)} alone contributes ${tablets[0].count.toLocaleString()} of ${sum.toLocaleString()} animals (${Math.round(tablets[0].count / sum * 100)}%) — worth re-checking the extraction.</div>` : ''}
          <div class="av-list" style="margin-top:8px;max-height:380px;overflow:auto;">
            ${tablets.map(t => `
              <div class="e">
                <span class="nm" data-tablet="${esc(t.tablet)}" title="Open P${esc(t.tablet)}">P${esc(t.tablet)} <span style="color:var(--text-dim);font-size:10px;">${esc(t.animal)}</span></span>
                <span class="bar"><span style="width:${Math.round(t.count / max * 100)}%;background:${color};"></span></span>
                <span class="c">${t.count.toLocaleString()}</span>
                <span class="ex-btn${AV_STATE.excludedTablets.has(t.tablet) ? ' excluded' : ''}" data-excl="${esc(t.tablet)}" title="${AV_STATE.excludedTablets.has(t.tablet) ? 'Re-include this tablet' : 'Exclude this tablet from all totals'}">${AV_STATE.excludedTablets.has(t.tablet) ? '✓' : '×'}</span>
              </div>`).join('')}
          </div>
        </div>`;
  document.getElementById('avDetailClose').addEventListener('click', () => Router.goto({ view: 'an' }));
  detail.querySelectorAll('.nm[data-tablet]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'tablet', id: el.dataset.tablet }));
  });
  detail.querySelectorAll('.ex-btn[data-excl]').forEach(el => {
    el.addEventListener('click', e => { e.stopPropagation(); avToggleExcludedTablet(el.dataset.excl); });
  });
  detail.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function avSelectAnimal(name) {
  AV_STATE.selected = name;
  document.querySelectorAll('.av-row').forEach(el => {
    el.classList.toggle('selected', el.dataset.name === name);
    el.classList.toggle('fade', !!name && el.dataset.name !== name);
  });
  if (!name) { document.getElementById('avDetail').classList.remove('open'); return; }
  avRenderDetail(name);
  const row = document.querySelector(`.av-row[data-name="${CSS.escape(name)}"]`);
  if (row) row.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function avRenderDetail(name) {
  const a = animalsData;
  const x = a.animals.find(v => v.name === name);
  if (!x) return;
  const detail = document.getElementById('avDetail');
  const color = `var(--av-c-${x.category})`;
  const periods = a.periods;

  // ─── Sparkline: animal count + tablet count across the reign sequence ───
  // Uses viewBox so it scales to whatever width the panel gives it.
  // Bigger canvas + smoothed Bezier paths + fill area so the line reads
  // even at small sizes. Two y-scales (animals, tablets), animals on
  // the left, tablets on the right, share the x-axis.
  const w = 1100, h = 170, padL = 56, padR = 56, padT = 14, padB = 28;
  const innerH = h - padT - padB;
  const xs = i => padL + (i / Math.max(1, periods.length - 1)) * (w - padL - padR);
  const animsArr = periods.map(p => x.by_period[p] || 0);
  const tabsArr = periods.map(p => x.by_period_tablets[p] || 0);
  const aMax = Math.max(1, ...animsArr);
  const tMax = Math.max(1, ...tabsArr);
  const yA = v => h - padB - (v / aMax) * innerH;
  const yT = v => h - padB - (v / tMax) * innerH;
  // smooth bezier path, matches hero chart
  // less jagged than the previous M/L polyline.
  const smoothLine = (pts) => {
    if (!pts.length) return '';
    if (pts.length === 1) return `M ${pts[0][0]} ${pts[0][1]}`;
    let d = `M ${pts[0][0].toFixed(1)} ${pts[0][1].toFixed(1)}`;
    for (let i = 1; i < pts.length; i++) {
      const [px, py] = pts[i - 1];
      const [cx, cy] = pts[i];
      const mx = (px + cx) / 2;
      d += ` C ${mx.toFixed(1)} ${py.toFixed(1)}, ${mx.toFixed(1)} ${cy.toFixed(1)}, ${cx.toFixed(1)} ${cy.toFixed(1)}`;
    }
    return d;
  };
  const aPts = animsArr.map((v, i) => [xs(i), yA(v)]);
  const tPts = tabsArr.map((v, i) => [xs(i), yT(v)]);
  const pathA = smoothLine(aPts);
  const pathT = smoothLine(tPts);
  const fillA = `${pathA} L ${xs(periods.length - 1).toFixed(1)} ${(h - padB).toFixed(1)} L ${xs(0).toFixed(1)} ${(h - padB).toFixed(1)} Z`;

  // Reign tick marks + horizontal grid lines at quarter heights.
  let tickMarks = '';
  let prevPre = '';
  periods.forEach((p, i) => {
    const pre = p.split('.')[0];
    if (pre !== prevPre) {
      tickMarks += `<line x1="${xs(i).toFixed(1)}" x2="${xs(i).toFixed(1)}" y1="${padT}" y2="${h - padB}" stroke="rgba(52,211,153,0.22)" stroke-dasharray="2 4"/>`
        + `<text x="${(xs(i) + 4).toFixed(1)}" y="${(padT + 11).toFixed(1)}" font-size="10" fill="rgba(52,211,153,0.85)">${pre}</text>`;
      prevPre = pre;
    }
  });
  let gridLines = '';
  for (const frac of [0.25, 0.5, 0.75]) {
    const yy = (h - padB - frac * innerH).toFixed(1);
    gridLines += `<line x1="${padL}" x2="${w - padR}" y1="${yy}" y2="${yy}" stroke="rgba(255,255,255,0.05)"/>`;
  }
  // X-axis labels: first, last, and every Nth period in between.
  const labelStep = Math.max(1, Math.ceil(periods.length / 10));
  const xAxis = periods.map((p, i) => {
    if (i !== 0 && i !== periods.length - 1 && i % labelStep !== 0) return '';
    return `<text x="${xs(i).toFixed(1)}" y="${(h - 8).toFixed(1)}" font-size="9" fill="#7a8aa0" text-anchor="middle">${esc(p)}</text>`;
  }).join('');
  // dual y-axis: animals left (green), tablets right (yellow)
  const fmtK = v => v >= 1000 ? (v / 1000).toLocaleString(undefined, { maximumFractionDigits: 1 }) + 'k' : v.toLocaleString();
  const yAxis = `
        <text x="${(padL - 4).toFixed(1)}" y="${(padT + 8).toFixed(1)}" font-size="10" fill="#34d399" text-anchor="end">${fmtK(aMax)}</text>
        <text x="${(padL - 4).toFixed(1)}" y="${(h - padB).toFixed(1)}" font-size="10" fill="#34d399" text-anchor="end">0</text>
        <text x="${(w - padR + 4).toFixed(1)}" y="${(padT + 8).toFixed(1)}" font-size="10" fill="#ffd166" text-anchor="start">${fmtK(tMax)}</text>
        <text x="${(w - padR + 4).toFixed(1)}" y="${(h - padB).toFixed(1)}" font-size="10" fill="#ffd166" text-anchor="start">0</text>`;

  const spark = `<svg viewBox="0 0 ${w} ${h}" preserveAspectRatio="none" style="width:100%;height:170px;display:block;">
        ${gridLines}${tickMarks}
        ${yAxis}${xAxis}
        <path d="${fillA}" fill="rgba(52,211,153,0.14)" stroke="none"/>
        <path d="${pathT}" stroke="rgba(255,209,102,0.85)" stroke-width="1.6" fill="none"/>
        <path d="${pathA}" stroke="#34d399" stroke-width="2.2" fill="none"/>
      </svg>`;

  // ─── Monthly seasonality histogram (12 calendar months) ────────────
  const monthBuckets = Array.from({ length: 12 }, () => 0);
  for (const [k, v] of Object.entries(x.by_month || {})) {
    const mm = parseInt(k.split('.')[2] || '0', 10);
    if (mm >= 1 && mm <= 12) monthBuckets[mm - 1] += v;
  }
  const monthMax = Math.max(1, ...monthBuckets);
  const mw = 1100, mh = 130, mPadL = 56, mPadR = 56, mPadT = 14, mPadB = 28;
  const mInnerH = mh - mPadT - mPadB;
  const mxScale = i => mPadL + (i / 11) * (mw - mPadL - mPadR);
  const myScale = v => mh - mPadB - (v / monthMax) * mInnerH;
  const monthBarWidth = (mw - mPadL - mPadR) / 12 * 0.78;
  const monthCatColor = AV_CAT_COLOR[x.category];
  let mGrid = '';
  for (const frac of [0.25, 0.5, 0.75, 1]) {
    const yy = (mh - mPadB - frac * mInnerH).toFixed(1);
    mGrid += `<line x1="${mPadL}" x2="${mw - mPadR}" y1="${yy}" y2="${yy}" stroke="rgba(255,255,255,0.05)"/>`
      + `<text x="${(mPadL - 4).toFixed(1)}" y="${(parseFloat(yy) + 3).toFixed(1)}" font-size="10" fill="#7a8aa0" text-anchor="end">${fmtK(monthMax * frac)}</text>`;
  }
  const monthBars = monthBuckets.map((v, i) => {
    const top = myScale(v);
    const baseY = mh - mPadB;
    const x0 = mxScale(i + 0.5) - monthBarWidth / 2;
    // Subtle bar even when zero, so the axis reads as a calendar
    const heightPx = Math.max(0.4, baseY - top);
    return `<rect x="${x0.toFixed(1)}" y="${(v === 0 ? baseY - 0.5 : top).toFixed(1)}" width="${monthBarWidth.toFixed(1)}" height="${heightPx.toFixed(1)}" fill="${monthCatColor}" fill-opacity="${v === 0 ? 0.25 : 0.92}" rx="3" ry="3"><title>Month ${i + 1}: ${v.toLocaleString()}</title></rect>`;
  }).join('');
  // Roman numerals for months (Drehem convention)
  const monthRoman = ['I', 'II', 'III', 'IV', 'V', 'VI', 'VII', 'VIII', 'IX', 'X', 'XI', 'XII'];
  const monthLabels = monthRoman.map((m, i) =>
    `<text x="${mxScale(i + 0.5).toFixed(1)}" y="${(mh - 8).toFixed(1)}" font-size="11" fill="#9ca3af" text-anchor="middle">${m}</text>`
  ).join('');
  const monthSpark = monthBuckets.some(v => v > 0) ? `
        <svg viewBox="0 0 ${mw} ${mh}" preserveAspectRatio="none" style="width:100%;height:130px;display:block;">
          ${mGrid}
          ${monthBars}
          ${monthLabels}
        </svg>` : '';

  // Top contributors
  const top = x.top_contributors.slice(0, 8);
  const topMax = top.length ? top[0].count : 1;
  const contribRows = top.map(c => `
        <div class="e">
          <span class="nm" data-tablet="${esc(c.tablet)}" title="Open P${esc(c.tablet)} — ${esc(c.animal)}">P${esc(c.tablet)}</span>
          <span class="bar"><span style="width:${Math.round(c.count / topMax * 100)}%;background:${color};"></span></span>
          <span class="c">${c.count}</span>
        </div>`).join('');

  // Outlier periods
  const outliers = periods.map(p => {
    const tot = x.by_period[p] || 0;
    const mx = x.by_period_max[p] || 0;
    if (tot >= 20 && mx / tot >= 0.7) return { p, tot, mx, ratio: mx / tot };
    return null;
  }).filter(Boolean).sort((a, b) => b.ratio - a.ratio).slice(0, 6);
  const outlierBlock = outliers.length ? `
        <div class="av-warn">
          <strong>Possible outliers:</strong>
          ${outliers.map(o => `${esc(o.p)} (${o.mx.toLocaleString()}/${o.tot.toLocaleString()}, ${Math.round(o.ratio * 100)}%)`).join(' · ')}
          — periods where a single tablet drives most of the count for ${esc(x.name)}. Worth re-checking the extraction.
        </div>` : '';

  // Sheep-to-tablet baseline: show this animal's per-tablet average versus the corpus mean
  const avgPerTab = x.total_tablets > 0 ? Math.round(x.total_count / x.total_tablets * 10) / 10 : 0;

  detail.innerHTML = `
        <div class="av-detail-head">
          <div>
            <h3>
              <span class="av-detail-badge" style="background:${color};">${esc(x.category.replace('_', ' '))}</span>
              ${esc(x.name)}
            </h3>
            <div class="av-detail-sub">
              ${x.total_count.toLocaleString()} animals across ${x.total_tablets.toLocaleString()} tablets
              · avg ${avgPerTab} per tablet
              · active in ${Object.keys(x.by_period).length} of ${periods.length} periods
            </div>
          </div>
          <span class="av-detail-close" id="avDetailClose">&times;</span>
        </div>
        <div class="av-detail-body">
          <div class="av-spark" title="Green: animal count · Yellow: tablet count">${spark}</div>
          ${monthSpark ? `<div class="av-spark" style="height:90px;" title="Seasonal pattern: total animals per calendar month across all years">${monthSpark}</div>` : ''}
          ${outlierBlock}
          <div class="av-detail-grid">
            <div>
              <h4>Top contributing tablets</h4>
              <div class="av-list">${contribRows || '<div style="color:var(--text-dim);font-size:11px;">No data.</div>'}</div>
            </div>
            <div>
              <h4>Active periods (top by total)</h4>
              <div class="av-list">
                ${Object.entries(x.by_period).sort((a, b) => b[1] - a[1]).slice(0, 8).map(([p, v]) => {
    const pmax = Math.max(1, ...Object.values(x.by_period));
    return `<div class="e">
                    <span class="nm" data-period="${esc(p)}">${esc(p)}</span>
                    <span class="bar"><span style="width:${Math.round(v / pmax * 100)}%;background:${color};"></span></span>
                    <span class="c">${v.toLocaleString()}</span>
                  </div>`;
  }).join('')}
              </div>
            </div>
          </div>
        </div>`;
  detail.classList.add('open');
  document.getElementById('avDetailClose').addEventListener('click', () => Router.goto({ view: 'an' }));
  detail.querySelectorAll('.nm[data-tablet]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'tablet', id: el.dataset.tablet }));
  });
  detail.querySelectorAll('.nm[data-period]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'an-period', period: el.dataset.period }));
  });
}

function avShowPeriodSummary(period, granularity) {
  // `granularity` is 'year' (default) or 'month'. Picks the right
  // by_period vs by_month lookup from the animals dataset.
  granularity = granularity || (period.split('.').length === 3 ? 'month' : 'year');
  const a = animalsData;
  const rows = [];
  for (const x of a.animals) {
    const v = granularity === 'month'
      ? (x.by_month[period] || 0)
      : (x.by_period[period] || 0);
    if (v > 0) {
      const tabs = granularity === 'month'
        ? (x.by_month_tablets[period] || 0)
        : (x.by_period_tablets[period] || 0);
      rows.push({ name: x.name, category: x.category, count: v, tablets: tabs });
    }
  }
  rows.sort((p, q) => q.count - p.count);
  const total = rows.reduce((s, r) => s + r.count, 0);
  const totTab = granularity === 'month'
    ? (a.tablets_by_month[period] || 0)
    : (a.tablets_by_period[period] || 0);
  const ratio = a.sheep_to_tablet[period];

  const detail = document.getElementById('avDetail');
  const max = rows.length ? rows[0].count : 1;
  detail.innerHTML = `
        <div class="av-detail-head">
          <div>
            <h3>
              <span class="av-detail-badge" style="background:#34d399;">${granularity === 'month' ? 'MONTH' : 'YEAR'}</span>
              ${esc(period)}
            </h3>
            <div class="av-detail-sub">
              ${total.toLocaleString()} animals across ${totTab.toLocaleString()} tablets
              ${ratio != null && granularity === 'year' ? ` · ratio ${ratio} animals/tablet` : ''}
              · click an animal to see its detail, or click a count to see contributing tablets
            </div>
          </div>
          <span class="av-detail-close" id="avDetailClose">&times;</span>
        </div>
        <div class="av-detail-body">
          <div class="av-list">
            ${rows.slice(0, 30).map(r => `
              <div class="e">
                <span class="nm" data-jump="${esc(r.name)}">
                  <span style="display:inline-block;width:8px;height:8px;border-radius:2px;background:var(--av-c-${r.category});margin-right:8px;"></span>
                  ${esc(r.name)} <span style="color:var(--text-dim);font-size:10px;">· ${r.tablets} tablet${r.tablets === 1 ? '' : 's'}</span>
                </span>
                <span class="bar"><span style="width:${Math.round(r.count / max * 100)}%;background:var(--av-c-${r.category});"></span></span>
                <span class="c" data-cell-animal="${esc(r.name)}" data-cell-period="${esc(period)}" data-cell-gran="${granularity}" style="cursor:pointer;text-decoration:underline dotted;">${r.count.toLocaleString()}</span>
              </div>`).join('')}
          </div>
        </div>`;
  detail.classList.add('open');
  document.getElementById('avDetailClose').addEventListener('click', () => Router.goto({ view: 'an' }));
  detail.querySelectorAll('.nm[data-jump]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'an-animal', name: el.dataset.jump }));
  });
  detail.querySelectorAll('.c[data-cell-animal]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'an-cell', animal: el.dataset.cellAnimal, period: el.dataset.cellPeriod, gran: el.dataset.cellGran }));
  });
  detail.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function tlShowPeriodSummary(period) {
  // Top officials in this period across all bureaus
  const t = timelineData;
  const rows = [];
  for (const o of t.officials) {
    const v = o.by_period[period] || 0;
    if (v > 0) rows.push({ name: o.name, office: o.office, sub: o.sub_office, count: v });
  }
  rows.sort((a, b) => b.count - a.count);
  const total = rows.reduce((s, r) => s + r.count, 0);
  const max = rows.length ? rows[0].count : 1;

  const detail = document.getElementById('tlDetail');
  detail.innerHTML = `
        <div class="tl-detail-head">
          <div>
            <h3>
              <span class="tl-detail-badge" style="background:#778ca3;">YEAR</span>
              ${esc(period)}
            </h3>
            <div class="tl-detail-sub">${rows.length} active official${rows.length === 1 ? '' : 's'} · ${total.toLocaleString()} tablets recorded this regnal year</div>
          </div>
          <span class="tl-detail-close" id="tlDetailClose" title="Close">&times;</span>
        </div>
        <div class="tl-detail-body">
          <div class="tl-edge-list">
            ${rows.length
      ? rows.slice(0, 25).map(r => {
        const o = tlOfficialByEither(r.name);
        const dn = o ? tlDisplayName(o) : r.name;
        const atf = o ? (o.atf_name || o.name) : r.name;
        return `
                <div class="e">
                  <span class="nm" data-jump="${esc(r.name)}" title="${esc(atf)}${o && o.normalized_name && o.normalized_name !== atf ? ' · ' + esc(o.normalized_name) : ''}">
                    <span class="tl-name-marker" style="display:inline-block;width:6px;height:6px;border-radius:50%;background:${TL_OFFICE_COLOR[r.office]};margin-right:6px;"></span>
                    ${esc(dn)} <span style="color:var(--text-dim);">· ${esc(r.sub)}</span>
                  </span>
                  <span class="bar"><span style="width:${Math.round(r.count / max * 100)}%;background:${TL_OFFICE_COLOR[r.office]};"></span></span>
                  <span class="c">${r.count}</span>
                </div>`;
      }).join('')
      : '<div style="color:var(--text-dim);font-size:11px;">No officials recorded for this period.</div>'}
          </div>
        </div>`;
  detail.classList.add('open');
  document.getElementById('tlDetailClose').addEventListener('click', () => Router.goto({ view: 'tl' }));
  detail.querySelectorAll('.nm[data-jump]').forEach(el => {
    el.addEventListener('click', () => Router.goto({ view: 'tl-official', name: el.dataset.jump }));
  });
  detail.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function renderCorpusStats() {
  // Leaving any full-width view: restore standard 3-pane layout & default theme
  const app = document.getElementById('app');
  app.classList.remove('timeline-mode');
  app.classList.remove('animals-mode');
  if (!corpusStats) return;
  const s = corpusStats;
  const txColors = { delivery: '#4a9eff', expenditure: '#ff6b81', transfer: '#b07fe0', receipt: '#00d68f', unknown: '#666' };
  const confColors = { high: '#00d68f', medium: '#ffd32a', low: '#ff6b81', none: '#666' };
  let html = `<div class="corpus-stats fade-in">
        <h2 style="display:flex;align-items:center;gap:10px;">Corpus Overview <span style="font-size:12px;color:var(--text-dim);font-weight:400;">Puzri&#353;-Dagan administrative archive</span></h2>
        <div class="big-stat-grid">
          <div class="big-stat fade-in"><div class="big-value">${s.total_tablets.toLocaleString()}</div><div class="big-label">Tablets</div></div>
          <div class="big-stat fade-in"><div class="big-value">${s.total_animals.toLocaleString()}</div><div class="big-label">Animals</div></div>
          <div class="big-stat fade-in"><div class="big-value">${Math.round(s.total_animals / s.total_tablets * 10) / 10}</div><div class="big-label">Avg/Tablet</div></div>
          <div class="big-stat fade-in"><div class="big-value">${Math.round((s.by_confidence.high || 0) / s.total_tablets * 100)}%</div><div class="big-label">High Conf.</div></div>
        </div>
        <div class="bar-chart fade-in"><h3>Transaction Types</h3>`;
  const maxTx = Math.max(...Object.values(s.by_transaction));
  for (const [tx, count] of Object.entries(s.by_transaction)) {
    html += `<div class="bar-row"><div class="bar-label">${tx}</div><div class="bar-track"><div class="bar-fill" style="width:${Math.round(count / maxTx * 100)}%;background:${txColors[tx] || '#778ca3'};">${count.toLocaleString()}</div></div></div>`;
  }
  html += `</div><div class="bar-chart fade-in"><h3>Confidence Distribution</h3>`;
  const maxC = Math.max(...Object.values(s.by_confidence));
  for (const [c, count] of Object.entries(s.by_confidence)) {
    html += `<div class="bar-row"><div class="bar-label">${c}</div><div class="bar-track"><div class="bar-fill" style="width:${Math.round(count / maxC * 100)}%;background:${confColors[c] || '#778ca3'};">${count.toLocaleString()}</div></div></div>`;
  }
  html += `</div></div>`;
  document.getElementById('mainContent').innerHTML = html;
  document.getElementById('rightPanel').innerHTML = '<div class="empty-state" style="height:auto;padding:40px 16px;"><p style="font-size:12px;">Select a tablet</p></div>';
  currentTabletId = null;
}

// helpers
function esc(s) { return (s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
function openImg(src) { document.getElementById('imgModalSrc').src = src; document.getElementById('imgModal').classList.add('visible'); }
function copyText() {
  if (!currentData) return;
  const parts = [];
  parts.push(`&P${currentData.tablet_id}`);
  let lastSection = '';
  for (const line of currentData.lines) {
    if (line.section !== lastSection) {
      lastSection = line.section;
      const sectionTag = '@' + line.section.replace('_', ' ');
      parts.push(sectionTag);
    }
    if (line.type === 'metadata') continue;
    if (line.tokens.length === 1 && ['section_header', 'damage_note', 'ruling'].includes(line.tokens[0].role)) {
      parts.push(line.raw);
      continue;
    }
    const tokenTexts = line.tokens.filter(t => t.role !== 'line_number').map(t => t.text).join(' ');
    const lineNum = line.tokens.find(t => t.role === 'line_number');
    if (lineNum) {
      parts.push(`${lineNum.text} ${tokenTexts}`);
    } else if (tokenTexts.trim()) {
      parts.push(tokenTexts);
    }
  }
  navigator.clipboard.writeText(parts.join('\n')).then(() => {
    const btn = document.querySelector('.tablet-links button');
    const orig = btn.textContent; btn.textContent = 'Copied!'; setTimeout(() => btn.textContent = orig, 1500);
  });
}

// event wiring
document.getElementById('btnToggleSidebar').addEventListener('click', () => document.getElementById('app').classList.toggle('sidebar-open'));
document.querySelectorAll('#txFilters .filter-chip').forEach(el => el.addEventListener('click', () => {
  document.querySelectorAll('#txFilters .filter-chip').forEach(c => c.classList.remove('active'));
  el.classList.add('active'); filterTx = el.dataset.tx; applyFilters();
}));
document.querySelectorAll('#confFilters .filter-chip').forEach(el => el.addEventListener('click', () => {
  document.querySelectorAll('#confFilters .filter-chip').forEach(c => c.classList.remove('active'));
  el.classList.add('active'); filterConf = el.dataset.conf; applyFilters();
}));
document.getElementById('searchInput').addEventListener('input', () => applyFilters());
document.getElementById('btnRandom').addEventListener('click', async () => {
  try {
    const res = await fetch(`${API}/api/random`);
    const data = await res.json();
    // Push the tablet route, then short-circuit the refetch by stashing
    // currentData/currentTabletId so loadTablet (when triggered by Router.apply)
    // sees the id is already current and skips fetching again. Render inline.
    const id = data.tablet_id;
    currentData = data;
    currentTabletId = id;
    currentFilterIdx = filteredIndex.findIndex(t => t.id === id);
    const target = '#' + Router.encode({ view: 'tablet', id });
    if (window.location.hash !== target) history.pushState({ view: 'tablet', id }, '', target);
    const app = document.getElementById('app');
    app.classList.remove('timeline-mode', 'animals-mode');
    renderTabletList(); renderTablet(currentData); renderPanel(currentData);
  } catch (e) { console.error(e); }
});
document.getElementById('btnPrev').addEventListener('click', () => {
  if (!filteredIndex.length) return;
  currentFilterIdx = Math.max(0, currentFilterIdx - 1);
  Router.goto({ view: 'tablet', id: filteredIndex[currentFilterIdx].id });
});
document.getElementById('btnNext').addEventListener('click', () => {
  if (!filteredIndex.length) return;
  currentFilterIdx = Math.min(filteredIndex.length - 1, currentFilterIdx + 1);
  Router.goto({ view: 'tablet', id: filteredIndex[currentFilterIdx].id });
});
document.getElementById('btnStats').addEventListener('click', () => Router.goto({ view: 'stats' }));
document.getElementById('btnTimeline').addEventListener('click', () => Router.goto({ view: 'tl' }));
document.getElementById('btnAnimals').addEventListener('click', () => Router.goto({ view: 'an' }));
document.getElementById('btnColorblind').addEventListener('click', () => {
  document.body.classList.toggle('colorblind');
  ROLE_COLORS = document.body.classList.contains('colorblind') ? ROLE_COLORS_CB : ROLE_COLORS_NORMAL;
  document.getElementById('btnColorblind').classList.toggle('active');
  // Only re-render the tablet if a tablet is currently being viewed.
  // Without this guard, toggling CB while in the timeline/animals view
  // would replace those views with the previously viewed tablet.
  const app = document.getElementById('app');
  const inTimeline = app.classList.contains('timeline-mode') || app.classList.contains('animals-mode');
  if (!inTimeline && currentData) renderTablet(currentData);
});
document.getElementById('btnLang').addEventListener('click', () => {
  currentLang = currentLang === 'en' ? 'nl' : 'en';
  const btn = document.getElementById('btnLang');
  btn.textContent = currentLang.toUpperCase();
  btn.title = currentLang === 'en' ? 'Showing English — click for Dutch' : 'Showing Dutch — click for English';
  updateStaticTranslations();
  if (currentData) { renderTablet(currentData); renderPanel(currentData); }
});

function updateStaticTranslations() {
  // Setup subtitle
  const subtitle = document.getElementById('welcomeSubtitle');
  if (subtitle) {
    subtitle.innerHTML = currentLang === 'nl'
      ? 'Geautomatiseerde extractie en semantische annotatie van Ur III administratieve tabletten uit het Drehem corpus'
      : 'Automated extraction and semantic annotation of Ur III administrative tablets from the Drehem corpus';
  }

  // Update buttons and headers with data-en/data-nl
  document.querySelectorAll('[data-en][data-nl]').forEach(el => {
    el.innerHTML = currentLang === 'nl' ? el.getAttribute('data-nl') : el.getAttribute('data-en');
  });
}

// Call once on load
updateStaticTranslations();

document.getElementById('btnHelp').addEventListener('click', () => document.getElementById('helpModal').classList.toggle('visible'));
document.getElementById('helpModal').addEventListener('click', e => { if (e.target === e.currentTarget) e.currentTarget.classList.remove('visible'); });
document.getElementById('imgModal').addEventListener('click', () => document.getElementById('imgModal').classList.remove('visible'));
document.getElementById('drillClose').addEventListener('click', closeDrill);
document.getElementById('backdrop').addEventListener('click', closeDrill);

document.addEventListener('keydown', e => {
  if (e.target.tagName === 'INPUT') { if (e.key === 'Escape') e.target.blur(); return; }
  if (e.metaKey || e.ctrlKey) return;
  switch (e.key) {
    case 'ArrowLeft': case 'j': document.getElementById('btnPrev').click(); break;
    case 'ArrowRight': case 'k': document.getElementById('btnNext').click(); break;
    case 'r': document.getElementById('btnRandom').click(); break;
    case 'o': Router.goto({ view: 'stats' }); break;
    case 't': Router.goto({ view: 'tl' }); break;
    case 'a': Router.goto({ view: 'an' }); break;
    case 's': document.getElementById('btnToggleSidebar').click(); break;
    case 'c': document.getElementById('btnColorblind').click(); break;
    case '/': e.preventDefault(); document.getElementById('searchInput').focus(); break;
    case 'Escape':
      clearRoleFilter(); closeDrill(); restoreIsolation();
      document.getElementById('helpModal').classList.remove('visible');
      document.getElementById('imgModal').classList.remove('visible');
      break;
    case '?': document.getElementById('helpModal').classList.toggle('visible'); break;
  }
});

// hashchange listener removed, Router's popstate listener (registered
// above) handles back/forward and any external hash edit fires popstate too.

loadIndex();
