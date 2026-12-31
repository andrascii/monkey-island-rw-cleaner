(() => {
  'use strict';

  const DB = window.MI_CODEBASE || {
    meta: {},
    stats: {},
    modules: [],
    hierarchies: [],
    symbols: [],
    files: [],
    env_vars: [],
    catalog_kinds: [],
  };
  const CFG = window.MI_GUIDE_CONFIG || {};
  const SLUG = CFG.slug || (DB.meta && DB.meta.repo_name) || 'service';
  const STORAGE_KEY = CFG.storageKey || `mi_guide_${SLUG}_progress_v1`;
  const THEME_KEY = 'mi_guide_theme_v1';

  const MOD_PAGE = CFG.modulePageId || 'p03';
  const HIER_PAGE = CFG.hierarchyPageId || 'p11';
  const CAT_PAGE = CFG.catalogPageId || 'p12';
  const MODULE_ROLES = Object.assign({}, DB.module_roles || {}, CFG.moduleRoles || {});

  function detectRepoPath() {
    try {
      if (location.protocol === 'file:') {
        const p = decodeURIComponent(location.pathname);
        const m = p.match(/^(.*)\/docs\/guide\/[^/]*$/);
        if (m) return m[1];
      }
    } catch { /* ignore */ }
    return (DB.meta && DB.meta.repo_path) || '';
  }
  const REPO = detectRepoPath();

  const $ = (s, root = document) => root.querySelector(s);
  const $$ = (s, root = document) => Array.from(root.querySelectorAll(s));
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));

  /* ===================== TOAST ===================== */
  let toastTimer = null;
  function showToast(msg) {
    const el = $('#toast');
    if (!el) return;
    el.textContent = msg;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.textContent = ''; }, 2000);
  }

  /* ===================== THEME ===================== */
  function initTheme() {
    const saved = localStorage.getItem(THEME_KEY) || 'light';
    applyTheme(saved);
    const btn = $('#theme-toggle');
    if (btn) {
      btn.addEventListener('click', () => {
        const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
        applyTheme(next);
        localStorage.setItem(THEME_KEY, next);
      });
    }
  }
  function applyTheme(mode) {
    document.documentElement.dataset.theme = mode;
    const lbl = $('#theme-label');
    if (lbl) lbl.textContent = mode === 'dark' ? 'Светлая тема' : 'Тёмная тема';
  }

  /* ===================== PROGRESS PERSISTENCE ===================== */
  function loadProgress() {
    try {
      return JSON.parse(localStorage.getItem(STORAGE_KEY) || '{}');
    } catch {
      return {};
    }
  }
  function saveProgress(state) {
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
    } catch { /* ignore private browsing */ }
  }

  const progress = loadProgress();
  const navLinks = $$('#nav-list a.nav-item');
  const pages = $$('article.page');

  function syncProgressUI() {
    const boxes = $$('input[data-check]');
    boxes.forEach((box) => {
      const id = box.dataset.check;
      const checked = !!progress['chk:' + id];
      box.checked = checked;
      const li = box.closest('li');
      if (li) li.classList.toggle('checked', checked);
    });

    let donePages = 0;
    navLinks.forEach((a) => {
      const pid = a.getAttribute('href').slice(1);
      const isDone = !!progress['page:' + pid];
      a.classList.toggle('is-done', isDone);
      if (isDone) donePages++;
    });

    const activePage = pages.find((p) => !p.hidden);
    const markBtn = $('#mark-done-btn');
    if (activePage && markBtn) {
      const isDone = !!progress['page:' + activePage.id];
      markBtn.classList.toggle('is-done', isDone);
      markBtn.innerHTML = isDone
        ? '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M20 6 9 17l-5-5"/></svg><span>Изучено</span>'
        : '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="9"/></svg><span>Отметить изученным</span>';
    }

    const totalChecks = boxes.length;
    const doneChecks = boxes.filter((b) => b.checked).length;
    const total = navLinks.length + totalChecks;
    const done = donePages + doneChecks;
    const pct = total ? Math.round((done / total) * 100) : 0;
    const fill = $('#progress-fill');
    const txt = $('#progress-text');
    if (fill) fill.style.width = pct + '%';
    if (txt) {
      txt.textContent = totalChecks
        ? `${donePages}/${navLinks.length} разд. · ${doneChecks}/${totalChecks} шагов (${pct}%)`
        : `${donePages}/${navLinks.length} разд. (${pct}%)`;
    }
  }

  document.addEventListener('change', (e) => {
    const box = e.target.closest('input[data-check]');
    if (!box) return;
    progress['chk:' + box.dataset.check] = box.checked;
    saveProgress(progress);
    syncProgressUI();
  });

  /* ===================== ROUTING & NAVIGATION ===================== */
  let currentIdx = 0;

  function showPage(id, focusHeading = false) {
    let idx = pages.findIndex((p) => p.id === id);
    if (idx < 0) idx = 0;
    currentIdx = idx;
    const page = pages[idx];

    pages.forEach((p, i) => { p.hidden = i !== idx; });
    navLinks.forEach((a, i) => {
      if (i === idx) a.setAttribute('aria-current', 'page');
      else a.removeAttribute('aria-current');
    });

    const activeLink = navLinks[idx];
    const groupTitle = activeLink?.closest('.nav-group')?.querySelector('h3')?.textContent || 'Справочник';
    const pageTitle = activeLink?.dataset.title || page.querySelector('h1')?.textContent || '';
    const cGrp = $('#crumb-group');
    const cTitle = $('#crumb-title');
    if (cGrp) cGrp.textContent = groupTitle;
    if (cTitle) cTitle.textContent = pageTitle;

    const prevBtn = $('#prev-btn');
    const nextBtn = $('#next-btn');
    if (prevBtn) prevBtn.disabled = idx <= 0;
    if (nextBtn) nextBtn.disabled = idx >= pages.length - 1;

    const footer = $('#page-footer');
    if (footer) {
      const prevA = idx > 0 ? navLinks[idx - 1] : null;
      const nextA = idx < navLinks.length - 1 ? navLinks[idx + 1] : null;
      footer.innerHTML = `
        ${prevA ? `<a class="pager-card prev" href="${prevA.getAttribute('href')}"><span>← Предыдущий раздел</span><strong>${esc(prevA.dataset.title)}</strong></a>` : '<div></div>'}
        ${nextA ? `<a class="pager-card next" href="${nextA.getAttribute('href')}"><span>Следующий раздел →</span><strong>${esc(nextA.dataset.title)}</strong></a>` : '<div></div>'}
      `;
    }

    document.body.classList.remove('nav-open');
    if (activeLink) activeLink.scrollIntoView({ block: 'nearest' });
    const stage = $('#stage');
    if (stage) stage.scrollTop = 0;
    if (focusHeading) {
      const h1 = page.querySelector('h1');
      if (h1) h1.focus({ preventScroll: true });
    }
    syncProgressUI();

    if (page.id === MOD_PAGE) initModuleExplorer();
    if (page.id === HIER_PAGE) initHierarchyExplorer();
    if (page.id === CAT_PAGE) initSymbolCatalog();
  }

  function navigateTo(hash, extraSearch) {
    const clean = hash.startsWith('#') ? hash : '#' + hash;
    if (extraSearch) pendingSymbolJump = extraSearch;
    if (location.hash === clean) {
      showPage(clean.slice(1));
      if (pendingSymbolJump && clean === '#' + CAT_PAGE) applySymbolJump();
    } else {
      location.hash = clean;
    }
  }

  let pendingSymbolJump = null;
  function applySymbolJump() {
    if (!pendingSymbolJump) return;
    const q = pendingSymbolJump;
    pendingSymbolJump = null;
    initSymbolCatalog();
    const inp = $('#ref-search');
    const modSel = $('#ref-module');
    if (inp) inp.value = q;
    if (modSel) modSel.value = '';
    setCatalogKind('all');
    renderSymbolCatalog();
    const exact = $(`.sym-card[data-sym="${CSS.escape(q)}"]`);
    if (exact) {
      exact.classList.add('open');
      exact.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
  }

  window.addEventListener('hashchange', () => {
    const id = location.hash ? location.hash.slice(1) : 'p00';
    showPage(id, true);
    if (pendingSymbolJump && id === CAT_PAGE) applySymbolJump();
  });

  document.addEventListener('click', (e) => {
    const jump = e.target.closest('[data-jump-symbol]');
    if (jump) {
      e.preventDefault();
      navigateTo('#' + CAT_PAGE, jump.dataset.jumpSymbol);
      return;
    }
    const jumpMod = e.target.closest('[data-jump-module]');
    if (jumpMod) {
      e.preventDefault();
      const mod = jumpMod.dataset.jumpModule;
      if (DB.modules.some((m) => m.name === mod)) {
        navigateTo('#' + MOD_PAGE);
        setTimeout(() => selectModule(mod), 30);
      } else {
        navigateTo('#' + CAT_PAGE, mod);
      }
      return;
    }
  });

  $('#prev-btn')?.addEventListener('click', () => {
    if (currentIdx > 0) navigateTo(navLinks[currentIdx - 1].getAttribute('href'));
  });
  $('#next-btn')?.addEventListener('click', () => {
    if (currentIdx < pages.length - 1) navigateTo(navLinks[currentIdx + 1].getAttribute('href'));
  });
  $('#mark-done-btn')?.addEventListener('click', () => {
    const active = pages[currentIdx];
    if (!active) return;
    const k = 'page:' + active.id;
    progress[k] = !progress[k];
    saveProgress(progress);
    syncProgressUI();
    showToast(progress[k] ? 'Раздел отмечен изученным' : 'Отметка снята');
  });

  /* ===================== SIDEBAR SEARCH ===================== */
  const navSearch = $('#nav-search');
  if (navSearch) {
    navSearch.addEventListener('input', () => {
      const q = navSearch.value.trim().toLowerCase();
      let visible = 0;
      $$('.nav-group', $('#nav-list')).forEach((grp) => {
        let gVis = 0;
        $$('a.nav-item', grp).forEach((a) => {
          const hay = (a.textContent + ' ' + (a.dataset.keys || '')).toLowerCase();
          const ok = !q || hay.includes(q);
          a.hidden = !ok;
          if (ok) { gVis++; visible++; }
        });
        grp.hidden = gVis === 0;
      });
      const empty = $('#nav-empty');
      if (empty) {
        empty.hidden = visible > 0;
        if (visible === 0 && q) {
          empty.innerHTML = `В оглавлении нет совпадений.<br><button class="btn primary" style="margin-top:8px;height:32px;font-size:12px" id="search-in-doxygen">Искать «${esc(q)}» в справочнике кода →</button>`;
          $('#search-in-doxygen')?.addEventListener('click', () => {
            navSearch.value = '';
            navSearch.dispatchEvent(new Event('input'));
            navigateTo('#' + CAT_PAGE, q);
          });
        }
      }
    });
    navSearch.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        const first = navLinks.find((a) => !a.hidden);
        if (first) {
          navigateTo(first.getAttribute('href'));
        } else if (navSearch.value.trim()) {
          const q = navSearch.value.trim();
          navSearch.value = '';
          navSearch.dispatchEvent(new Event('input'));
          navigateTo('#' + CAT_PAGE, q);
        }
      }
    });
  }

  /* ===================== KEYBOARD SHORTCUTS ===================== */
  document.addEventListener('keydown', (e) => {
    const tag = document.activeElement?.tagName;
    const typing = tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT';
    if (e.key === '/' && !typing) {
      e.preventDefault();
      document.body.classList.add('nav-open');
      navSearch?.focus();
      navSearch?.select();
    } else if (e.key === 'Escape') {
      document.body.classList.remove('nav-open');
    } else if (!typing && !e.metaKey && !e.ctrlKey && !e.altKey) {
      if (e.key === '[' && currentIdx > 0) navigateTo(navLinks[currentIdx - 1].getAttribute('href'));
      if (e.key === ']' && currentIdx < pages.length - 1) navigateTo(navLinks[currentIdx + 1].getAttribute('href'));
    }
  });

  /* ===================== MOBILE RAIL & CHEATSHEET ===================== */
  $('#open-rail')?.addEventListener('click', () => document.body.classList.add('nav-open'));
  $('#close-rail')?.addEventListener('click', () => document.body.classList.remove('nav-open'));
  $('.scrim')?.addEventListener('click', () => document.body.classList.remove('nav-open'));

  const cheatDialog = $('#cheatsheet-dialog');
  $('#open-cheatsheet')?.addEventListener('click', () => cheatDialog?.showModal());
  $('#close-cheatsheet')?.addEventListener('click', () => cheatDialog?.close());
  cheatDialog?.addEventListener('click', (e) => { if (e.target === cheatDialog) cheatDialog.close(); });

  /* ===================== CODE COPY BUTTONS ===================== */
  document.addEventListener('click', async (e) => {
    const btn = e.target.closest('.code-copy');
    if (!btn) return;
    const pre = btn.closest('.code-block')?.querySelector('pre');
    if (!pre) return;
    const txt = pre.textContent.trim();
    try {
      await navigator.clipboard.writeText(txt);
      showToast('Скопировано в буфер обмена');
    } catch {
      const ta = document.createElement('textarea');
      ta.value = txt;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      ta.remove();
      showToast('Скопировано');
    }
  });

  /* ===================== TABS ===================== */
  document.addEventListener('click', (e) => {
    const btn = e.target.closest('.tab-btn');
    if (!btn) return;
    const wrap = btn.closest('.tabs');
    if (!wrap) return;
    const target = btn.dataset.tab;
    $$('.tab-btn', wrap).forEach((b) => b.classList.toggle('active', b === btn));
    $$('.tab-panel', wrap).forEach((p) => p.classList.toggle('active', p.dataset.panel === target));
  });

  /* ===================== DYNAMIC STATS INJECTION ===================== */
  function populateStats() {
    const st = DB.stats || {};
    const m = DB.meta || {};
    const set = (id, val) => {
      if (val === undefined || val === null || val === '') return;
      const el = document.getElementById(id);
      if (el) el.textContent = val;
      const key = id.replace(/^stat-/, '');
      $$(`[data-stat="${CSS.escape(key)}"]`).forEach((node) => { node.textContent = val; });
    };
    set('stat-version', m.version || m.commit || m.branch || 'main');
    set('stat-commit', m.commit ? `${m.commit} (${m.commit_date})` : (m.generated_at || ''));
    set('stat-branch', m.branch || 'main');
    set('stat-generated', m.generated_at || '');

    Object.entries(st).forEach(([k, v]) => {
      const id = 'stat-' + k.replace(/_/g, '-');
      const formatted = typeof v === 'number' ? v.toLocaleString('ru-RU') : String(v);
      set(id, formatted);
    });
  }

  function vscodeHref(file, line) {
    if (!REPO) return '#';
    return `vscode://file${REPO}/${file}${line ? ':' + line : ''}`;
  }

  /* ===================== MODULE DEPENDENCY EXPLORER ===================== */
  let modInited = false;
  let selectedMod = CFG.defaultModule || null;

  function initModuleExplorer() {
    if (modInited) return;
    modInited = true;
    const listEl = $('#mod-list');
    if (!listEl || !DB.modules.length) {
      const detail = $('#mod-detail');
      if (detail) detail.innerHTML = '<p style="color:var(--muted)">Модули не найдены. Запустите <code>./docs/guide/rebuild-docs.sh</code>.</p>';
      return;
    }

    const sorted = [...DB.modules].sort((a, b) => (b.loc || 0) - (a.loc || 0));
    listEl.innerHTML = sorted.map((m) => `
      <button class="mod-btn" data-mod="${esc(m.name)}">
        <b>${esc(m.name)}</b>
        <span>${m.files}ф · ${m.loc}L</span>
      </button>
    `).join('');

    listEl.addEventListener('click', (e) => {
      const btn = e.target.closest('.mod-btn');
      if (btn) selectModule(btn.dataset.mod);
    });

    const firstMod = (selectedMod && sorted.some((m) => m.name === selectedMod))
      ? selectedMod
      : sorted[0].name;
    selectModule(firstMod);
  }

  function selectModule(modName) {
    const mod = DB.modules.find((m) => m.name === modName) || DB.modules[0];
    if (!mod) return;
    selectedMod = mod.name;
    $$('.mod-btn', $('#mod-list')).forEach((b) => b.classList.toggle('active', b.dataset.mod === mod.name));

    const detail = $('#mod-detail');
    if (!detail) return;

    const inEntries = Object.entries(mod.imported_by || {});
    const outEntries = Object.entries(mod.imports || {});
    const modFiles = (DB.files || []).filter((f) => f.module === mod.name).sort((a, b) => (b.loc || 0) - (a.loc || 0));
    const labels = DB.module_kpi_labels || ['Файлов', 'Строк кода', 'Классов / типов', 'Функций / точек'];

    const maxRows = Math.max(inEntries.length, outEntries.length, 1);
    const showIn = inEntries.slice(0, 12);
    const showOut = outEntries.slice(0, 12);
    const rows = Math.max(showIn.length, showOut.length, 1);
    const svgH = Math.max(150, rows * 34 + 54);
    const midY = svgH / 2;

    const trimName = (s) => (s.length > 22 ? s.slice(0, 20) + '…' : s);

    const inNodes = showIn.map(([name, cnt], i) => {
      const y = 34 + i * 32;
      return `
        <path d="M 205 ${y + 12} C 250 ${y + 12}, 255 ${midY}, 295 ${midY}" fill="none" stroke="var(--line-strong)" stroke-width="1.5"/>
        <g class="svg-click" data-jump-module="${esc(name)}" style="cursor:pointer">
          <rect x="10" y="${y}" width="195" height="24" rx="6" fill="var(--surface-subtle)" stroke="var(--line-strong)"/>
          <text x="18" y="${y + 16}" font-size="11.2" font-family="var(--font-mono)" fill="var(--ink)">${esc(trimName(name))} (${cnt})</text>
        </g>`;
    }).join('');

    const outNodes = showOut.map(([name, cnt], i) => {
      const y = 34 + i * 32;
      return `
        <path d="M 485 ${midY} C 525 ${midY}, 530 ${y + 12}, 575 ${y + 12}" fill="none" stroke="var(--gold-deep)" stroke-width="1.5"/>
        <g class="svg-click" data-jump-module="${esc(name)}" style="cursor:pointer">
          <rect x="575" y="${y}" width="195" height="24" rx="6" fill="var(--surface-subtle)" stroke="var(--gold-deep)"/>
          <text x="583" y="${y + 16}" font-size="11.2" font-family="var(--font-mono)" fill="var(--ink)">${esc(trimName(name))} (${cnt})</text>
        </g>`;
    }).join('');

    const svg = `
      <svg viewBox="0 0 780 ${svgH}" width="780" height="${svgH}" role="img" aria-label="Зависимости модуля ${esc(mod.name)}">
        <text x="10" y="18" font-size="11" font-weight="700" fill="var(--muted)">КТО ИСПОЛЬЗУЕТ (${inEntries.length})</text>
        <text x="390" y="18" text-anchor="middle" font-size="11" font-weight="700" fill="var(--warn)">ВЫБРАННЫЙ МОДУЛЬ</text>
        <text x="575" y="18" font-size="11" font-weight="700" fill="var(--muted)">ОТ ЧЕГО ЗАВИСИТ (${outEntries.length})</text>
        ${inNodes || `<text x="10" y="${midY + 4}" font-size="12" fill="var(--muted)">— верхний слой (точка входа)</text>`}
        ${outNodes || `<text x="575" y="${midY + 4}" font-size="12" fill="var(--muted)">— базовый слой (нет внутренних связей)</text>`}
        <rect x="295" y="${midY - 26}" width="190" height="52" rx="10" fill="var(--gold)" stroke="var(--gold-deep)" stroke-width="2"/>
        <text x="390" y="${midY - 3}" text-anchor="middle" font-size="13" font-weight="700" font-family="var(--font-mono)" fill="#171611">${esc(trimName(mod.name))}</text>
        <text x="390" y="${midY + 15}" text-anchor="middle" font-size="11" fill="#4f3e00">${mod.files} файлов · ${(mod.loc || 0).toLocaleString('ru-RU')} LOC</text>
      </svg>`;

    const fourthVal = mod.functions !== undefined ? mod.functions : (mod.secondary !== undefined ? mod.secondary : 0);

    detail.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap">
        <div>
          <h3 style="margin:0 0 4px;font-family:var(--font-mono)">${esc(mod.name)}</h3>
          <p style="margin:0;color:var(--muted);font-size:14px">${esc(MODULE_ROLES[mod.name] || mod.role || 'Модуль репозитория')}</p>
        </div>
        <button class="btn primary" id="open-mod-in-ref">Открыть символы в справочнике →</button>
      </div>
      <div class="kpi-grid" style="margin:14px 0">
        <div class="kpi"><div class="kpi-val">${mod.files}</div><div class="kpi-lbl">${esc(labels[0])}</div></div>
        <div class="kpi"><div class="kpi-val">${(mod.loc || 0).toLocaleString('ru-RU')}</div><div class="kpi-lbl">${esc(labels[1])}</div></div>
        <div class="kpi"><div class="kpi-val">${mod.classes || 0}</div><div class="kpi-lbl">${esc(labels[2])}</div></div>
        <div class="kpi"><div class="kpi-val">${fourthVal}</div><div class="kpi-lbl">${esc(labels[3])}</div></div>
      </div>
      <div class="diagram-box" style="margin:12px 0;padding:12px">${svg}<div class="diagram-caption">Кликни по любому соседнему модулю на графе, чтобы перейти к нему${maxRows > 12 ? ' (показаны топ-12 по числу связей)' : ''}.</div></div>
      <h4 style="margin:14px 0 8px">Файлы модуля (${modFiles.length})</h4>
      <div class="table-wrap" style="margin:0">
        <table>
          <thead><tr><th>Файл</th><th class="num-col">Строк</th><th>Ключевые символы</th></tr></thead>
          <tbody>
            ${modFiles.map((f) => `
              <tr>
                <td><a href="${esc(vscodeHref(f.file, 1))}" title="Открыть в VS Code"><code>${esc(f.file)}</code></a></td>
                <td class="num-col">${f.loc}</td>
                <td>
                  ${(f.classes || []).slice(0, 5).map((c) => `<a href="#${CAT_PAGE}" data-jump-symbol="${esc(c)}" class="rel-pill" style="text-decoration:none;margin:0 4px 4px 0;display:inline-block">${esc(c)}</a>`).join('')}
                  ${(f.functions || []).slice(0, 5).map((fn) => `<a href="#${CAT_PAGE}" data-jump-symbol="${esc(fn)}" class="rel-pill" style="text-decoration:none;color:var(--info);margin:0 4px 4px 0;display:inline-block">${esc(fn)}</a>`).join('')}
                </td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      </div>
    `;

    $('#open-mod-in-ref')?.addEventListener('click', () => {
      navigateTo('#' + CAT_PAGE);
      setTimeout(() => {
        initSymbolCatalog();
        const modSel = $('#ref-module');
        const inp = $('#ref-search');
        if (inp) inp.value = '';
        if (modSel) modSel.value = mod.name;
        setCatalogKind('all');
        renderSymbolCatalog();
      }, 40);
    });
  }

  /* ===================== HIERARCHY VISUALIZER ===================== */
  let hierInited = false;
  let selectedHier = CFG.defaultHierarchy || null;

  function initHierarchyExplorer() {
    if (hierInited) return;
    hierInited = true;
    const listEl = $('#hier-list');
    const detail = $('#hier-detail');
    if (!listEl || !DB.hierarchies.length) {
      if (detail) detail.innerHTML = '<div class="card"><p style="margin:0;color:var(--muted)">В этом сервисе преобладает плоская процедурная структура без глубокого наследования — смотри граф модулей и каталог символов.</p></div>';
      return;
    }

    listEl.innerHTML = DB.hierarchies.map((h) => `
      <button class="mod-btn" data-hier="${esc(h.base)}">
        <b>${esc(h.base)}</b>
        <span>${h.children.length}</span>
      </button>
    `).join('');

    listEl.addEventListener('click', (e) => {
      const btn = e.target.closest('.mod-btn');
      if (btn) selectHierarchy(btn.dataset.hier);
    });

    const first = (selectedHier && DB.hierarchies.some((h) => h.base === selectedHier))
      ? selectedHier
      : DB.hierarchies[0].base;
    selectHierarchy(first);
  }

  function selectHierarchy(baseName) {
    const h = DB.hierarchies.find((x) => x.base === baseName) || DB.hierarchies[0];
    if (!h) return;
    selectedHier = h.base;
    $$('.mod-btn', $('#hier-list')).forEach((b) => b.classList.toggle('active', b.dataset.hier === h.base));

    const detail = $('#hier-detail');
    if (!detail) return;

    const kids = h.children || [];
    const cols = kids.length > 8 ? 3 : (kids.length > 3 ? 2 : Math.max(kids.length, 1));
    const cardW = cols === 3 ? 226 : (cols === 2 ? 320 : 360);
    const gapX = 16;
    const gapY = 14;
    const cardH = 54;
    const rows = Math.ceil(kids.length / cols);
    const totalW = Math.max(740, cols * cardW + (cols - 1) * gapX + 40);
    const baseW = 300;
    const baseX = (totalW - baseW) / 2;
    const startY = 132;
    const svgH = startY + rows * (cardH + gapY) + 20;

    const gridW = cols * cardW + (cols - 1) * gapX;
    const startX = (totalW - gridW) / 2;

    const relColor = (r) => (r === 'implements' || r === 'rpc' || r === 'service') ? '#7c3aed'
      : (r === 'calls' || r === 'handles' || r === 'alert' || r === 'route') ? '#157f4b'
      : 'var(--gold-deep)';
    const relDash = (r) => (r === 'extends' || r === 'inherits' || r === 'service') ? '' : 'stroke-dasharray="5 3"';

    const childSvg = kids.map((c, idx) => {
      const col = idx % cols;
      const row = Math.floor(idx / cols);
      const x = startX + col * (cardW + gapX);
      const y = startY + row * (cardH + gapY);
      const cx = x + cardW / 2;
      const linePath = row === 0
        ? `M ${totalW / 2} 84 L ${totalW / 2} 106 L ${cx} 106 L ${cx} ${y}`
        : `M ${totalW / 2} 84 L ${totalW / 2} 106 L ${x - 8} 106 L ${x - 8} ${y + cardH / 2} L ${x} ${y + cardH / 2}`;
      const labelShort = c.name.length > 28 ? c.name.slice(0, 26) + '…' : c.name;
      return `
        <path d="${linePath}" fill="none" stroke="${relColor(c.rel)}" stroke-width="1.6" ${relDash(c.rel)}/>
        <g data-jump-symbol="${esc(c.name)}" style="cursor:pointer">
          <rect x="${x}" y="${y}" width="${cardW}" height="${cardH}" rx="8" fill="var(--surface)" stroke="var(--line-strong)" stroke-width="1.4"/>
          <text x="${x + 12}" y="${y + 22}" font-size="12.2" font-weight="700" font-family="var(--font-mono)" fill="var(--ink)">${esc(labelShort)}</text>
          <text x="${x + 12}" y="${y + 41}" font-size="11" font-family="var(--font-mono)" fill="var(--muted)">${esc(c.rel)} · ${esc(c.module || '')}</text>
        </g>`;
    }).join('');

    const svg = `
      <svg viewBox="0 0 ${totalW} ${svgH}" width="${totalW}" height="${svgH}" role="img" aria-label="Диаграмма иерархии ${esc(h.base)}">
        <g data-jump-symbol="${esc(h.base)}" style="cursor:pointer">
          <rect x="${baseX}" y="16" width="${baseW}" height="68" rx="10" fill="var(--gold)" stroke="var(--gold-deep)" stroke-width="2"/>
          <text x="${totalW / 2}" y="38" text-anchor="middle" font-size="11" font-weight="700" font-family="var(--font-mono)" fill="#5c4900">&lt;&lt;${esc(h.kind)}&gt;&gt;</text>
          <text x="${totalW / 2}" y="58" text-anchor="middle" font-size="15" font-weight="700" font-family="var(--font-mono)" fill="#171611">${esc(h.base)}</text>
          <text x="${totalW / 2}" y="74" text-anchor="middle" font-size="10.5" font-family="var(--font-mono)" fill="#4f3e00">${esc(h.file || '')}${h.line ? ':' + h.line : ''}</text>
        </g>
        ${childSvg}
      </svg>`;

    detail.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap">
        <div>
          <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
            <h3 style="margin:0;font-family:var(--font-mono)">${esc(h.base)}</h3>
            <span class="sym-kind k-sealed">${esc(h.kind)}</span>
            ${h.file ? `<span class="sym-file">${esc(h.file)}${h.line ? ':' + h.line : ''}</span>` : ''}
          </div>
          <p style="margin:6px 0 0;color:var(--ink-2);font-size:14px">${esc(h.doc || 'Базовый тип, сервис или группа компонентов.')}</p>
        </div>
        <button class="btn primary" data-jump-symbol="${esc(h.base)}">Открыть в справочнике →</button>
      </div>
      <div class="diagram-box" style="margin:14px 0;padding:12px">
        ${svg}
        <div class="diagram-caption">Клик по любому узлу открывает его карточку в каталоге символов.</div>
      </div>
      <div class="table-wrap" style="margin:0">
        <table>
          <thead><tr><th>Элемент</th><th>Связь</th><th>Файл</th><th>Описание</th></tr></thead>
          <tbody>
            ${kids.map((c) => `
              <tr>
                <td><a href="#${CAT_PAGE}" data-jump-symbol="${esc(c.name)}"><code>${esc(c.name)}</code></a></td>
                <td><code>${esc(c.rel)}</code></td>
                <td><code>${esc(c.file || '')}${c.line ? ':' + c.line : ''}</code></td>
                <td>${esc(c.doc || '—')}</td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      </div>
    `;
  }

  /* ===================== DOXYGEN SYMBOL CATALOG ===================== */
  let catInited = false;
  let catKind = 'all';
  let catLimit = 60;
  let unifiedItems = null;

  function setCatalogKind(k) {
    catKind = k;
    catLimit = 60;
    $$('.chip[data-kind]').forEach((c) => c.classList.toggle('active', c.dataset.kind === k));
  }

  function initSymbolCatalog() {
    if (catInited) return;
    catInited = true;

    const chipRow = $('#ref-chips');
    const kinds = CFG.catalogKinds || DB.catalog_kinds || [];
    if (chipRow && kinds.length) {
      chipRow.innerHTML = kinds.map((k, idx) =>
        `<button type="button" class="chip${idx === 0 ? ' active' : ''}" data-kind="${esc(k.key)}">${esc(k.label)}</button>`
      ).join('');
    }

    const modSel = $('#ref-module');
    if (modSel) {
      const modNames = Array.from(new Set([
        ...DB.modules.map((m) => m.name),
        ...(DB.symbols || []).map((s) => s.module).filter(Boolean),
      ])).sort();
      modSel.innerHTML = '<option value="">Все модули</option>' + modNames.map((m) => `<option value="${esc(m)}">${esc(m)}</option>`).join('');
      modSel.addEventListener('change', () => { catLimit = 60; renderSymbolCatalog(); });
    }

    const searchInp = $('#ref-search');
    if (searchInp) {
      searchInp.addEventListener('input', () => { catLimit = 60; renderSymbolCatalog(); });
    }

    $$('.chip[data-kind]').forEach((chip) => {
      chip.addEventListener('click', () => {
        setCatalogKind(chip.dataset.kind);
        renderSymbolCatalog();
      });
    });

    $('#ref-list')?.addEventListener('click', (e) => {
      const head = e.target.closest('.sym-head');
      if (head && !e.target.closest('a')) {
        head.closest('.sym-card')?.classList.toggle('open');
      }
      if (e.target.id === 'ref-more-btn') {
        catLimit += 80;
        renderSymbolCatalog();
      }
    });

    renderSymbolCatalog();
  }

  function buildUnifiedCatalog() {
    return (DB.symbols || []).map((s) => ({
      ...s,
      _search: [
        s.name,
        s.kind,
        s.category,
        s.file,
        s.module,
        s.doc,
        s.route,
        ...(s.bases || []),
        ...(s.decorators || []),
        ...(s.extra_pills || []),
        ...(s.members || []).map((m) => `${m.name} ${m.sig}`),
      ].filter(Boolean).join(' ').toLowerCase(),
    }));
  }

  function renderSymbolCatalog() {
    const listEl = $('#ref-list');
    const statsEl = $('#ref-stats');
    if (!listEl) return;
    if (!unifiedItems) unifiedItems = buildUnifiedCatalog();

    const q = ($('#ref-search')?.value || '').trim().toLowerCase();
    const mod = $('#ref-module')?.value || '';

    const filtered = unifiedItems.filter((it) => {
      if (catKind !== 'all') {
        const cats = Array.isArray(it.categories) ? it.categories : [it.category];
        if (!cats.includes(catKind)) return false;
      }
      if (mod && it.module !== mod) return false;
      if (q && !it._search.includes(q)) return false;
      return true;
    });

    if (statsEl) {
      statsEl.innerHTML = `<span>Найдено: <strong>${filtered.length}</strong> из ${unifiedItems.length} элементов</span><span>Клик по карточке раскрывает методы, параметры и ссылки</span>`;
    }

    if (!filtered.length) {
      listEl.innerHTML = '<div class="card"><p style="margin:0;color:var(--muted)">Ничего не найдено. Попробуйте сбросить фильтр или ввести имя функции, класса, эндпоинта или файла.</p></div>';
      return;
    }

    const slice = filtered.slice(0, catLimit);
    listEl.innerHTML = slice.map((it) => {
      const kindCls = it.badge_class || (
        it.category === 'endpoint' || it.category === 'handler' ? 'k-sealed'
        : it.category === 'model' || it.category === 'proto' ? 'k-mixin'
        : it.category === 'func' || it.category === 'provider' ? 'k-provider'
        : it.category === 'infra' || it.category === 'script' || it.category === 'js' ? 'k-native'
        : ''
      );

      const rels = [];
      if (it.route) rels.push(`<span class="rel-pill">${esc(it.route)}</span>`);
      if (it.bases?.length) rels.push(`<span class="rel-pill">extends ${esc(it.bases.join(', '))}</span>`);
      if (it.decorators?.length) {
        it.decorators.slice(0, 4).forEach((d) => rels.push(`<span class="rel-pill">@${esc(d.replace(/^@/, ''))}</span>`));
      }
      if (it.sig) rels.push(`<span class="rel-pill">${esc(it.sig)}</span>`);
      if (it.extra_pills?.length) {
        it.extra_pills.slice(0, 8).forEach((p) => rels.push(`<span class="rel-pill">${esc(p)}</span>`));
      }

      const membersHtml = it.members?.length
        ? it.members.map((m) => `
            <div class="member-row">
              <div class="member-sig"><span class="sym-kind" style="margin-right:6px">${esc(m.kind)}</span>${esc(m.sig)}${m.line ? ` <span style="color:var(--muted);font-size:11px">:${m.line}</span>` : ''}</div>
              ${m.doc ? `<div class="member-doc">${esc(m.doc)}</div>` : ''}
            </div>`).join('')
        : '<div class="member-doc">Открой файл в VS Code по ссылке ниже, чтобы посмотреть полную реализацию.</div>';

      const countBadge = it.members?.length ? `<span class="sym-kind">${it.members.length} чл.</span>` : '';
      const hasMod = DB.modules.some((m) => m.name === it.module);

      return `
        <div class="sym-card" data-sym="${esc(it.name)}">
          <div class="sym-head">
            <div class="sym-title">
              <span class="sym-name">${esc(it.name)}</span>
              <span class="sym-kind ${kindCls}">${esc(it.kind)}</span>
              ${countBadge}
            </div>
            <span class="sym-file">${esc(it.file)}${it.line ? ':' + it.line : ''}</span>
          </div>
          <div class="sym-body">
            ${rels.length ? `<div class="sym-rels">${rels.join('')}</div>` : ''}
            ${it.doc ? `<p style="margin:0 0 6px">${esc(it.doc)}</p>` : ''}
            <div class="sym-members">
              ${membersHtml}
              <div class="sym-actions">
                <a class="ref-link" href="${esc(vscodeHref(it.file, it.line || 1))}">Открыть в VS Code</a>
                ${hasMod ? `<a class="ref-link" href="#${MOD_PAGE}" data-jump-module="${esc(it.module)}">Модуль ${esc(it.module)}</a>` : ''}
              </div>
            </div>
          </div>
        </div>`;
    }).join('') + (filtered.length > catLimit
      ? `<button class="btn primary" id="ref-more-btn" style="width:100%;margin-top:8px">Показать ещё (${filtered.length - catLimit} осталось)</button>`
      : '');
  }

  /* ===================== BOOT ===================== */
  initTheme();
  populateStats();
  const initialId = location.hash ? location.hash.slice(1) : 'p00';
  showPage(initialId, false);
})();
