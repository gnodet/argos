// ── Unified navigation state ──────────────────────────────────
// section: 'hub'|'prs'|'pr'|'issues'|'issue'|'sessions'|'session'|'jobs'
// repo: 'owner/repo' or '' for global views
// id: PR/issue number or session ID (null when not applicable)
let _nav = { section: 'prs', repo: '', id: null, title: null };

// Map section → mobile rail level
const _NAV_LEVEL = {
  hub: 1, prs: 2, pr: 3, issues: 2, issue: 3,
  sessions: 2, session: 3, jobs: 2,
};

// ── Mobile slide rail ─────────────────────────────────────────
// Level 0 = project list, 1 = project hub, 2 = list, 3 = detail

// ── Chat / session state ─────────────────────────────────────
let currentSession = null;
let sessions = [];
let _chatGrouped = localStorage.getItem('chatGrouped') === '1';
let _chatStarred = new Set(JSON.parse(localStorage.getItem('chatStarred') || '[]'));
let _chatSeen = JSON.parse(localStorage.getItem('chatSeen') || '{}'); // id -> last_seen_ts

function _slideTo(level, animate = true) {
  if (!isMobile()) return;
  const rail = document.getElementById('mobile-slide-rail');
  if (!rail) return;
  if (!animate) rail.style.transition = 'none';
  rail.style.transform = `translateX(${-level * 100}%)`;
  // Always reset body scroll so the sticky slide container stays at the top of the viewport
  window.scrollTo(0, 0);
  if (!animate) {
    void rail.offsetWidth;
    rail.style.transition = '';
    _resetSlideScreenScroll(level);
  } else {
    setTimeout(() => _resetSlideScreenScroll(level), 290);
  }
  _syncMobileFilterBar();
}

function _resetSlideScreenScroll(level) {
  // Scroll the specific slide screen to top instead of the whole body
  const screens = ['mobile-project-list','mobile-project-hub','mobile-proj-content','mobile-proj-detail'];
  const id = screens[level];
  if (id) {
    const el = document.getElementById(id);
    if (el) { el.scrollTop = 0; return; }
  }
  // Fallback for body-scroll layouts
  window.scrollTo(0, 0);
  document.body.scrollTop = 0;
}

function _saveChatStarred() { localStorage.setItem('chatStarred', JSON.stringify([..._chatStarred])); }
function _saveChatSeen() { localStorage.setItem('chatSeen', JSON.stringify(_chatSeen)); }
function _isChatUnread(s) {
  if (!s.updated_at && !s.finished_at && !s.created_at) return false;
  const ts = s.updated_at || s.finished_at || s.created_at || 0;
  return (_chatSeen[s.id] || 0) < ts;
}
function _markSeen(id) {
  _chatSeen[id] = Math.floor(Date.now() / 1000);
  _saveChatSeen();
}
function toggleChatGrouping() {
  _chatGrouped = !_chatGrouped;
  localStorage.setItem('chatGrouped', _chatGrouped ? '1' : '0');
  document.getElementById('chat-group-btn').classList.toggle('active', _chatGrouped);
  renderSessionList();
}
function toggleStar(id, e) {
  e.stopPropagation();
  if (_chatStarred.has(id)) _chatStarred.delete(id);
  else _chatStarred.add(id);
  _saveChatStarred();
  renderSessionList();
}
// Mobile: go back to list
function chatGoBack() {
  document.getElementById('pane-chat').classList.remove('chat-view-open');
  currentSession = null;
  renderSessionList();
  _syncMobileState();
  updateHash();
}
// Open chat view on mobile (called by selectSession)
function _openChatView(title) {
  document.getElementById('pane-chat').classList.add('chat-view-open');
  const bt = document.getElementById('chat-back-title');
  if (bt) bt.textContent = title || '';
  // Mobile: set topbar title to session title
  setMobileTitle(title || 'Session', true);
}
let eventSource = null;
let _sseReconnecting = false;
let notifSource = null;
let statusFilter = '';
const SESSION_PAGE_SIZE = 50;
let _sessionOffset = 0;
let _sessionHasMore = false;
let _sessionLoading = false;
let _sessionObserver = null;

// --- Generic infinite-scroll sentinel helper ---
// Returns a cleanup function. scrollRoot = scrollable ancestor (or null for viewport).
// loadMoreFn() is called when the sentinel becomes visible.
function _makeInfiniteScrollSentinel(container, scrollRoot, loadMoreFn) {
  const old = container.querySelector('.infinite-sentinel');
  if (old) old.remove();
  const sentinel = document.createElement('div');
  sentinel.className = 'infinite-sentinel';
  sentinel.style.cssText = 'height:1px;margin:0;padding:0;';
  container.appendChild(sentinel);
  const obs = new IntersectionObserver(entries => {
    if (entries[0].isIntersecting) loadMoreFn();
  }, { root: scrollRoot || null, threshold: 0 });
  obs.observe(sentinel);
  return () => { obs.disconnect(); sentinel.remove(); };
}

const TOOL_ICONS = {
  Read: '📄', Edit: '✏️', Write: '📝', Bash: '💻',
  Agent: '🤖', WebSearch: '🔍', WebFetch: '🌐',
};

// --- API helpers ---
async function api(path, opts = {}) {
  const r = await fetch('/api' + path, {
    headers: {'Content-Type': 'application/json'},
    ...opts,
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  return r.json();
}

// --- Session list ---
async function loadSessions(reset = true) {
  if (reset) {
    _sessionOffset = 0;
    sessions = [];
  }
  if (_sessionLoading) return;
  _sessionLoading = true;
  try {
    // For polling (reset=false): refresh all already-loaded sessions (offset=0, limit=current count)
    // For initial load / filter change (reset=true): start fresh at offset 0
    const fetchOffset = 0;
    const fetchLimit = reset ? SESSION_PAGE_SIZE : Math.max(SESSION_PAGE_SIZE, _sessionOffset);
    const params = new URLSearchParams({ limit: fetchLimit, offset: fetchOffset });
    if (statusFilter && statusFilter !== 'starred') params.set('status', statusFilter);
    const result = await api('/sessions?' + params);
    const incoming = result.sessions || result;  // backward compat if ever called against old server
    _sessionHasMore = result.has_more || false;
    if (reset) {
      sessions = incoming;
      _sessionOffset = SESSION_PAGE_SIZE;
    } else {
      // Refresh: replace known sessions, keep any extras already appended beyond the fetch window
      const refreshedIds = new Set(incoming.map(s => s.id));
      // Merge: incoming first (fresher), then any sessions beyond the fetch window
      const tail = sessions.filter(s => !refreshedIds.has(s.id));
      sessions = [...incoming, ...tail];
    }
    renderSessionList();
    renderSidebarStats();
    _setupSessionSentinel();
  } finally {
    _sessionLoading = false;
  }
}

async function loadMoreSessions() {
  if (_sessionLoading || !_sessionHasMore) return;
  _sessionLoading = true;
  try {
    const params = new URLSearchParams({ limit: SESSION_PAGE_SIZE, offset: _sessionOffset });
    if (statusFilter && statusFilter !== 'starred') params.set('status', statusFilter);
    const result = await api('/sessions?' + params);
    const incoming = result.sessions || result;
    _sessionHasMore = result.has_more || false;
    // Append: dedup by id
    const existingIds = new Set(sessions.map(s => s.id));
    for (const s of incoming) {
      if (!existingIds.has(s.id)) { sessions.push(s); existingIds.add(s.id); }
    }
    _sessionOffset += SESSION_PAGE_SIZE;
    renderSessionList();
    _setupSessionSentinel();
  } finally {
    _sessionLoading = false;
  }
}

function _setupSessionSentinel() {
  // Remove old observer
  if (_sessionObserver) { _sessionObserver.disconnect(); _sessionObserver = null; }
  const el = document.getElementById('session-list');
  if (!el) return;
  // Remove stale sentinel
  const old = document.getElementById('session-list-sentinel');
  if (old) old.remove();
  if (!_sessionHasMore) return;
  const cleanup = _makeInfiniteScrollSentinel(el, el.closest('.chat-sidebar') || el.parentElement, loadMoreSessions);
  // Store cleanup as a named reference so it can be called if needed
  _sessionObserver = { disconnect: cleanup };
}

function renderSidebarStats() {
  const el = document.getElementById('sidebar-stats');
  if (!el) return;
  const src = sessions;
  const running = src.filter(s => s.status === 'running').length;
  const done = src.filter(s => s.status === 'done').length;
  const totalCost = src.reduce((sum, s) => sum + (s.cost_usd || 0), 0);
  const unread = src.filter(s => _isChatUnread(s)).length;
  el.innerHTML = `
    <span class="sidebar-stat" title="Running sessions"><span class="s-val running">${running}</span> running</span>
    <span class="sidebar-stat" title="Done sessions"><span class="s-val done">${done}</span> done</span>
    ${totalCost > 0 ? `<span class="sidebar-stat" title="Total cost"><span class="s-val cost">$${totalCost.toFixed(2)}</span></span>` : ''}
    ${unread > 0 ? `<span class="sidebar-stat" title="Unread sessions"><span class="s-val" style="color:var(--accent)">${unread}</span> unread</span>` : ''}
  `;
}

function _sessionItemHtml(s, compact) {
  const active = currentSession?.id === s.id ? ' active' : '';
  const cost = s.cost_usd > 0 ? `$${s.cost_usd.toFixed(2)}` : '';
  const age = formatAge(s.created_at);
  const ctxPct = s.context_window > 0 ? Math.round((s.context_tokens || 0) / s.context_window * 100) : 0;
  const ctxColor = ctxPct > 80 ? 'var(--red)' : ctxPct > 50 ? 'var(--yellow)' : 'var(--accent)';
  const modelShort = (s.model || '').replace('claude-','').replace('[1m]',' 1M');
  const modeIcon = s.job_id ? '' : '<span title="interactive" style="font-size:.6rem">⚡</span> ';
  const inputIcon = s.stop_reason === 'needs_input' ? '<span title="waiting for input" style="font-size:.6rem;color:var(--purple)">⏳</span> ' : '';
  const isStarred = _chatStarred.has(s.id);
  const isUnread = _isChatUnread(s);
  const repoShort = s.repo ? s.repo.split('/').pop() : '';
  const repoTag = !compact && s.repo ? `<span style="font-size:.65rem;color:var(--fg3)">${repoShort}${s.pr ? '#'+s.pr : ''}</span>` : '';
  return `<div class="session-item${active}" onclick="selectSession('${s.id}')">
    ${isUnread ? '<div class="session-unread-dot" title="Unread"></div>' : ''}
    <div class="session-item-main">
      <div class="title"><span class="status-dot ${s.status}"></span> ${modeIcon}${inputIcon}${escHtml((s.original_prompt || s.prompt).slice(0, 60))}</div>
      <div class="meta">
        <span class="type-badge ${s.type}">${s.type}</span>
        ${repoTag}
        ${cost ? `<span>${cost}</span>` : ''}
        ${modelShort ? `<span style="font-size:.65rem;color:var(--fg3)">${modelShort}</span>` : ''}
        <span>${age}</span>
      </div>
      ${s.status === 'running' && ctxPct > 0 ? `<div style="margin-top:.25rem;display:flex;align-items:center;gap:.4rem">
        <div style="flex:1;height:3px;background:var(--bg3);border-radius:2px"><div style="width:${ctxPct}%;height:100%;background:${ctxColor};border-radius:2px"></div></div>
        <span style="font-size:.6rem;color:${ctxColor}">${ctxPct}%</span>
      </div>` : ''}
    </div>
    <button class="session-star${isStarred ? ' starred' : ''}" onclick="toggleStar('${s.id}',event)" title="${isStarred ? 'Unstar' : 'Star this session'}">★</button>
  </div>`;
}

function renderSessionList() {
  const el = document.getElementById('session-list');
  // Apply filter
  let src = sessions;
  if (statusFilter === 'starred') src = src.filter(s => _chatStarred.has(s.id));
  // Starred float to top within any grouping
  const starred = src.filter(s => _chatStarred.has(s.id));
  const rest = src.filter(s => !_chatStarred.has(s.id));
  src = [...starred, ...rest];

  if (!_chatGrouped) {
    el.innerHTML = src.map(s => _sessionItemHtml(s, false)).join('');
    _setupSessionSentinel();
    return;
  }
  // Group by project (repo)
  const groups = new Map(); // repo -> sessions[]
  for (const s of src) {
    const key = s.repo || '(no project)';
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(s);
  }
  // Sort groups: repos with running sessions first, then by count
  const sortedGroups = [...groups.entries()].sort((a, b) => {
    const aRunning = a[1].some(s => s.status === 'running') ? 1 : 0;
    const bRunning = b[1].some(s => s.status === 'running') ? 1 : 0;
    if (bRunning !== aRunning) return bRunning - aRunning;
    return b[1].length - a[1].length;
  });
  const groupStates = JSON.parse(localStorage.getItem('chatGroupStates') || '{}');
  let html = '';
  for (const [repo, grpSessions] of sortedGroups) {
    const isCollapsed = groupStates[repo] === 'collapsed';
    const totalCost = grpSessions.reduce((s, x) => s + (x.cost_usd || 0), 0);
    const hasRunning = grpSessions.some(s => s.status === 'running');
    const repoLabel = repo.includes('/') ? repo.split('/').pop() : repo;
    const costHtml = totalCost > 0 ? `<span class="grp-cost">$${totalCost.toFixed(2)}</span>` : '';
    const runningDot = hasRunning ? `<span class="status-dot running" style="margin-right:.2rem"></span>` : '';
    html += `<div class="session-group-header${isCollapsed ? ' collapsed' : ''}" onclick="toggleSessionGroup('${escHtml(repo)}')">
      <span class="grp-toggle">▼</span>${runningDot}<span title="${escHtml(repo)}">${escHtml(repoLabel)}</span>${costHtml}<span class="grp-count">${grpSessions.length}</span>
    </div>
    <div class="session-group-body${isCollapsed ? ' collapsed' : ''}">
      ${grpSessions.map(s => _sessionItemHtml(s, true)).join('')}
    </div>`;
  }
  el.innerHTML = html;
  _setupSessionSentinel();
}

function toggleSessionGroup(repo) {
  const states = JSON.parse(localStorage.getItem('chatGroupStates') || '{}');
  states[repo] = states[repo] === 'collapsed' ? 'open' : 'collapsed';
  localStorage.setItem('chatGroupStates', JSON.stringify(states));
  renderSessionList();
}

function filterSessions(status) {
  statusFilter = status;
  document.querySelectorAll('.sidebar-tab').forEach(t => {
    const tabStatus = t.textContent.trim() === 'All' ? '' :
                      t.textContent.trim() === 'Active' ? 'running' :
                      t.textContent.trim() === 'Done' ? 'done' : 'starred';
    t.classList.toggle('active', tabStatus === status);
  });
  loadSessions();
}

// --- Session view ---
async function selectSession(id) {
  if (eventSource) { eventSource.close(); eventSource = null; }
  currentSession = await api(`/sessions/${id}`);
  _markSeen(id);
  renderSessionList();
  renderSidebarStats();
  renderChat();
  const inputArea = document.getElementById('chat-input-area');
  const chatInput = document.getElementById('chat-input');
  inputArea.style.display = 'flex';
  const modelSel = document.getElementById('chat-model');
  const isRunning = currentSession.status === 'running';
  const isBudget = currentSession.status === 'budget';
  document.getElementById('btn-kill').style.display = isRunning ? '' : 'none';
  document.getElementById('btn-resume').style.display = isBudget ? '' : 'none';
  if (isRunning) {
    chatInput.placeholder = 'Type a follow-up — will resume after current run finishes...';
    chatInput.disabled = false;
    modelSel.style.display = 'none';
  } else {
    chatInput.placeholder = currentSession.claude_session_id
      ? 'Send a follow-up message (resumes session)...'
      : 'Send a message (starts a new session)...';
    chatInput.disabled = false;
    modelSel.style.display = '';
    const models = (modelsData || []).filter(m => m.enabled);
    const curModel = currentSession.model || '';
    modelSel.innerHTML = `<option value="">${curModel ? curModel.replace('claude-','') : '(default)'}</option>` +
      models.filter(m => m.id !== curModel).map(m => `<option value="${escHtml(m.id)}">${escHtml(m.label || m.id)}</option>`).join('');
  }
  if (currentSession.status === 'running') subscribeSSE(id);
  // Mobile: switch to chat view
  const title = (currentSession.original_prompt || currentSession.prompt || '').slice(0, 60);
  _openChatView(title);
  switchMainTab(document.querySelector('[data-pane="chat"]'));
  updateHash();
}

function renderChat() {
  const el = document.getElementById('chat-messages');
  const bar = document.getElementById('chat-session-bar');

  if (!currentSession) {
    bar.innerHTML = '';
    el.innerHTML = '<div class="chat-empty">Select a session or create a new one</div>';
    return;
  }

  // Session bar
  const s = currentSession;
  const modelShort = (s.model || '?').replace('claude-','').replace('[1m]',' 1M');
  const ctxPct = s.context_window > 0 ? Math.round((s.context_tokens || 0) / s.context_window * 100) : 0;
  const ctxColor = ctxPct > 80 ? 'var(--red)' : ctxPct > 50 ? 'var(--yellow)' : 'var(--accent)';
  const cost = s.cost_usd > 0 ? `$${s.cost_usd.toFixed(3)}` : '';
  const elapsed = s.started_at ? formatDuration((s.finished_at || Date.now()/1000) - s.started_at) : '';
  const isAuto = !!s.job_id;
  const modeBadge = isAuto
    ? '<span style="font-size:.65rem;padding:1px 5px;border-radius:3px;background:#33415533;color:var(--fg3)">auto</span>'
    : '<span style="font-size:.65rem;padding:1px 5px;border-radius:3px;background:#05966933;color:var(--green)">interactive</span>';
  bar.innerHTML = `
    <span class="status-dot ${s.status}"></span>
    <span style="font-weight:600">${s.status}</span>
    <span class="type-badge ${s.type}">${s.type}</span>
    ${modeBadge}
    ${s.repo ? (s.pr ? `<a href="#${s.repo}/prs/${s.pr}" style="color:var(--accent)">${s.repo}#${s.pr}</a>` : `<span>${s.repo}</span>`) : ''}
    <span style="color:var(--fg3)">model:</span> <strong>${modelShort}</strong>
    ${s.turns ? `<span style="color:var(--fg3)">turns:</span> <strong>${s.turns}</strong>` : ''}
    ${cost ? `<span style="color:var(--fg3)">cost:</span> <strong style="color:var(--accent)">${cost}</strong>` : ''}
    ${elapsed ? `<span style="color:var(--fg3)">${elapsed}</span>` : ''}
    ${ctxPct > 0 ? `<span style="color:var(--fg3)">ctx:</span>
      <div class="ctx-bar"><div class="ctx-fill" style="width:${ctxPct}%;background:${ctxColor}"></div></div>
      <span style="color:${ctxColor};font-weight:600">${ctxPct}%</span>` : ''}
  `;

  // System prompt + user prompt at top
  let headerHtml = '';
  if (s.system_prompt) {
    headerHtml += `<div class="tool-call" style="margin-bottom:.75rem">
      <div class="tool-header" onclick="this.nextElementSibling.classList.toggle('open')" style="color:var(--fg3)">
        <span class="icon">⚙</span> System prompt <span style="font-weight:400;color:var(--fg3)">(click to expand)</span>
      </div>
      <div class="tool-body"><pre style="white-space:pre-wrap">${escHtml(s.system_prompt)}</pre></div>
    </div>`;
  }
  if (s.prompt) {
    headerHtml += `<div class="msg user"><div class="bubble gfm-content">${renderGFM(s.prompt, s.repo)}</div>
      <span class="msg-time">${s.started_at ? formatTime(s.started_at) : ''}</span></div>`;
  }

  if (!currentSession.transcript?.length) {
    el.innerHTML = headerHtml + '<div class="chat-empty">Session starting...</div>';
    return;
  }
  el.innerHTML = headerHtml + currentSession.transcript.map(t => {
    try {
      const ev = JSON.parse(t.data);
      return renderEvent(ev, t.ts);
    } catch(e) { console.error('renderEvent error:', e, t); return ''; }
  }).filter(Boolean).join('');
  el.scrollTop = el.scrollHeight;
}

function formatTime(ts) {
  if (!ts) return '';
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString([], {hour:'2-digit', minute:'2-digit', second:'2-digit'});
}

function renderEvent(ev, ts) {
  const timeTag = ts ? `<span class="msg-time">${formatTime(ts)}</span>` : '';
  if (ev.type === 'assistant') {
    const content = ev.message?.content || [];
    let html = '';
    for (const block of content) {
      if (block.type === 'text') {
        html += `<div class="msg assistant"><div class="bubble gfm-content">${renderGFM(block.text, currentSession?.repo)}</div>${timeTag}</div>`;
      } else if (block.type === 'tool_use') {
        html += renderToolCall(block);
      }
    }
    return html;
  }
  if (ev.type === 'user') {
    const content = ev.message?.content || [];
    for (const block of content) {
      if (block.type === 'tool_result') {
        return renderToolResult(block);
      }
    }
    return '';
  }
  if (ev.type === 'result') {
    const isBudgetResult = currentSession?.status === 'budget';
    const borderColor = isBudgetResult ? 'var(--purple)' : 'var(--green)';
    const label = isBudgetResult ? 'Budget exhausted' : 'Session complete';
    return `<div class="msg assistant"><div class="bubble" style="border-color:${borderColor}">
      <strong>${label}</strong> — ${ev.num_turns || 0} turns, $${(ev.total_cost_usd || ev.cost_usd || 0).toFixed(4)}
      ${ev.model ? ` (${ev.model})` : ''}
    </div></div>`;
  }
  return '';
}

function renderToolCall(block) {
  const icon = TOOL_ICONS[block.name] || '🔧';
  const summary = toolSummary(block);
  const body = JSON.stringify(block.input, null, 2);
  return `<div class="tool-call">
    <div class="tool-header" onclick="this.nextElementSibling.classList.toggle('open')">
      <span class="icon">${icon}</span> ${block.name} <span style="color:var(--fg3);font-weight:400">${escHtml(summary)}</span>
    </div>
    <div class="tool-body"><pre>${escHtml(body)}</pre></div>
  </div>`;
}

function renderToolResult(block) {
  if (!block.content) return '';
  const text = typeof block.content === 'string' ? block.content :
    block.content.map(c => c.text || '').join('');
  if (!text || text.length < 3) return '';
  return `<div class="tool-call">
    <div class="tool-header" onclick="this.nextElementSibling.classList.toggle('open')">
      📋 Result <span style="color:var(--fg3)">${text.slice(0, 80)}${text.length > 80 ? '...' : ''}</span>
    </div>
    <div class="tool-body"><pre>${escHtml(text)}</pre></div>
  </div>`;
}

function toolSummary(block) {
  const inp = block.input || {};
  if (block.name === 'Read') return inp.file_path || '';
  if (block.name === 'Edit') return inp.file_path || '';
  if (block.name === 'Write') return inp.file_path || '';
  if (block.name === 'Bash') return (inp.command || '').slice(0, 60);
  return '';
}

// --- SSE ---
function subscribeSSE(id) {
  if (eventSource) { eventSource.close(); eventSource = null; }
  eventSource = new EventSource(`/api/sessions/${id}/stream`);
  eventSource.addEventListener('message', (e) => {
    const ev = JSON.parse(e.data);
    if (!currentSession.transcript) currentSession.transcript = [];
    currentSession.transcript.push({ data: JSON.stringify(ev), type: ev.type, ts: Date.now()/1000 });
    appendEvent(ev);
  });
  eventSource.addEventListener('status', async (e) => {
    const data = JSON.parse(e.data);
    if (data.status !== 'running') {
      eventSource.close();
      eventSource = null;
      // Re-fetch full session to pick up claude_session_id and other final fields
      const fresh = await api(`/sessions/${id}`);
      if (fresh && fresh.id) Object.assign(currentSession, fresh);
      else currentSession.status = data.status;
      document.getElementById('btn-kill').style.display = 'none';
      document.getElementById('btn-resume').style.display = currentSession.status === 'budget' ? '' : 'none';
      const chatInput = document.getElementById('chat-input');
      chatInput.placeholder = currentSession.claude_session_id
        ? 'Send a follow-up message (resumes session)...'
        : 'Send a message (starts a new session)...';
      loadSessions();
    }
  });
  eventSource.onerror = () => {
    if (eventSource) eventSource.close();
    eventSource = null;
    if (_sseReconnecting) return;
    _sseReconnecting = true;
    setTimeout(async () => {
      _sseReconnecting = false;
      if (currentSession?.id === id) {
        const fresh = await api(`/sessions/${id}`);
        if (fresh?.status === 'running') subscribeSSE(id);
      }
    }, 3000);
  };
}

function appendEvent(ev) {
  const el = document.getElementById('chat-messages');
  const empty = el.querySelector('.chat-empty');
  if (empty) empty.remove();
  const html = renderEvent(ev);
  if (html) {
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 120;
    el.insertAdjacentHTML('beforeend', html);
    if (nearBottom) {
      el.scrollTop = el.scrollHeight;
    } else {
      _showNewMessageIndicator(el);
    }
  }
}

function _showNewMessageIndicator(container) {
  if (container.querySelector('.new-msg-indicator')) return;
  const btn = document.createElement('div');
  btn.className = 'new-msg-indicator';
  btn.textContent = '↓ New messages';
  btn.style.cssText = 'position:sticky;bottom:0;text-align:center;padding:6px;background:var(--accent);color:#000;font-size:.75rem;font-weight:600;cursor:pointer;border-radius:4px 4px 0 0;margin:0 2rem;z-index:10';
  btn.onclick = () => { container.scrollTop = container.scrollHeight; btn.remove(); };
  container.appendChild(btn);
  container.addEventListener('scroll', function _dismiss() {
    if (container.scrollHeight - container.scrollTop - container.clientHeight < 120) {
      const ind = container.querySelector('.new-msg-indicator');
      if (ind) ind.remove();
      container.removeEventListener('scroll', _dismiss);
    }
  });
}

// --- Actions ---
async function sendMessage() {
  const input = document.getElementById('chat-input');
  const text = input.value.trim();
  if (!text || !currentSession) return;
  input.value = '';

  // Show user message immediately
  const el = document.getElementById('chat-messages');
  el.insertAdjacentHTML('beforeend',
    `<div class="msg user"><div class="bubble">${escHtml(text)}</div></div>`);
  el.scrollTop = el.scrollHeight;

  let result;
  if (currentSession.status === 'running') {
    // Queue message — will be sent as a resume after the session finishes
    showToast('Message queued — will resume after current run', 'accent');
    // Store pending message and poll for session completion
    const sid = currentSession.id;
    let pollAttempts = 0;
    const pollResume = async () => {
      pollAttempts++;
      if (pollAttempts > 60) {
        showToast('Timed out waiting for session to finish', 'orange');
        return;
      }
      const s = await api(`/sessions/${sid}`);
      if (s.status && s.status !== 'running') {
        if (s.claude_session_id) {
          const r = await api(`/sessions/${sid}/send`, { method: 'POST', body: { message: text } });
          if (r.session_id) { await loadSessions(); selectSession(r.session_id); }
        } else {
          showToast('Session ended without a resumable state', 'orange');
        }
      } else {
        setTimeout(pollResume, 3000);
      }
    };
    setTimeout(pollResume, 3000);
    return;
  }
  const overrideModel = document.getElementById('chat-model')?.value || '';
  if (currentSession.claude_session_id) {
    result = await api(`/sessions/${currentSession.id}/send`, { method: 'POST', body: { message: text, model: overrideModel } });
  } else {
    result = await api('/sessions', { method: 'POST', body: {
      prompt: text,
      type: currentSession.type || 'manual',
      repo: currentSession.repo || '',
      pr: currentSession.pr || 0,
      branch: currentSession.branch || '',
      worktree: currentSession.worktree || '',
      model: overrideModel,
    }});
  }
  if (result.session_id) {
    const isResume = !!currentSession.claude_session_id && result.session_id === currentSession.id;
    showToast(isResume ? 'Resuming session...' : 'Starting new session...', 'accent');
    if (isResume) {
      // Don't re-render chat — the user message is already in the DOM.
      // Just update status and subscribe to SSE for the response.
      currentSession.status = 'running';
      document.getElementById('btn-kill').style.display = '';
      document.getElementById('chat-input').placeholder = 'Type a follow-up — will resume after current run finishes...';
      document.getElementById('chat-model').style.display = 'none';
      subscribeSSE(result.session_id);
      loadSessions();
    } else {
      await loadSessions();
      selectSession(result.session_id);
    }
  } else {
    showToast(result.error || 'Failed to send', 'red');
  }
}

async function killCurrentSession() {
  if (!currentSession) return;
  if (!confirm('Kill this session?')) return;
  await api(`/sessions/${currentSession.id}/kill`, { method: 'POST' });
  loadSessions();
}

async function resumeCurrentSession() {
  if (!currentSession) return;
  const model = document.getElementById('chat-model').value || '';
  const result = await api(`/sessions/${currentSession.id}/resume`, {
    method: 'POST',
    body: { prompt: 'Continue where you left off. Check your previous messages for context on what remains to be done.', model },
  });
  if (result.session_id) {
    showToast('Session resumed', 'green');
    await loadSessions();
    selectSession(result.session_id);
  }
}

async function createSession() {
  const prompt = document.getElementById('ns-prompt').value.trim();
  if (!prompt) return;
  const body = {
    prompt,
    type: document.getElementById('ns-type').value,
    repo: document.getElementById('ns-repo').value,
    pr: parseInt(document.getElementById('ns-pr').value) || 0,
    worktree: document.getElementById('ns-worktree').value,
    model: document.getElementById('ns-model').value,
  };
  const result = await api('/sessions', { method: 'POST', body });
  closeNewSessionModal();
  if (result.session_id) {
    await loadSessions();
    selectSession(result.session_id);
  }
}

function _populateModelSelect(selId) {
  const sel = document.getElementById(selId);
  if (!sel) return;
  const models = (modelsData || []).filter(m => m.enabled);
  sel.innerHTML = '<option value="">(default from rules)</option>' +
    models.map(m => `<option value="${escHtml(m.id)}">${escHtml(m.label || m.id)}</option>`).join('');
}

function openNewSessionModal() {
  _populateModelSelect('ns-model');
  document.getElementById('new-session-modal').classList.add('open');
}

function closeNewSessionModal() {
  document.getElementById('new-session-modal').classList.remove('open');
  document.getElementById('ns-prompt').value = '';
  document.getElementById('ns-repo').value = '';
  document.getElementById('ns-pr').value = '';
  document.getElementById('ns-worktree').value = '';
  document.getElementById('ns-type').value = 'manual';
  document.getElementById('ns-model').value = '';
}

function _getActionPrompt(type, repo, pr, branch) {
  const action = actionsData.find(a => a.id === type);
  if (!action || !action.prompt) return '';
  return action.prompt
    .replace(/\{repo\}/g, repo || '{repo}')
    .replace(/\{pr\}/g, pr || '{pr}')
    .replace(/\{branch\}/g, branch || '{branch}')
    .replace(/\{signal\}/g, '{signal}')
    .replace(/\{labels\}/g, '{labels}')
    .replace(/\{backport_branches\}/g, '{backport_branches}');
}

function onSessionTypeChanged() {
  const type = document.getElementById('ns-type').value;
  if (type === 'manual') return;
  const repo = document.getElementById('ns-repo').value;
  const pr = document.getElementById('ns-pr').value;
  const prompt = _getActionPrompt(type, repo, pr, '');
  if (prompt) document.getElementById('ns-prompt').value = prompt;
}

function openPRSession(repo, pr, branch, title) {
  _populateModelSelect('ns-model');
  document.getElementById('ns-repo').value = repo;
  document.getElementById('ns-pr').value = pr;
  document.getElementById('ns-type').value = 'manual';
  document.getElementById('ns-prompt').value = `Working on ${repo}#${pr} (branch: ${branch}).\n\n`;
  document.getElementById('ns-prompt').focus();
  document.getElementById('new-session-modal').classList.add('open');
}

// --- Costs ---
let _costsBase = null;
let _costsFilter = null;
let _costsDebounce = null;

async function loadCosts() {
  try {
    _costsBase = await api('/costs');
    _costsFilter = null;
    renderCosts(_costsBase, null);
  } catch(e) { showToast('Failed to load costs', 'red'); }
}

function renderCosts(costs, activeFilter) {
  const totals = document.getElementById('cost-totals');
  totals.innerHTML = `
    <div class="cost-total"><div class="val">$${costs.totals.today.toFixed(2)}</div><div class="lbl">Today</div></div>
    <div class="cost-total"><div class="val">$${costs.totals.week.toFixed(2)}</div><div class="lbl">This Week</div></div>
    <div class="cost-total"><div class="val">$${costs.totals.month.toFixed(2)}</div><div class="lbl">This Month</div></div>
  `;
  const grid = document.getElementById('costs-grid');
  const dims = [
    { data: costs.by_project, key: 'project', title: 'By Project' },
    { data: costs.by_type, key: 'type', title: 'By Type' },
    { data: costs.by_model, key: 'model', title: 'By Model' },
    { data: costs.by_day, key: 'day', title: 'By Day' },
  ];
  const maxCost = (arr) => Math.max(...arr.map(r => r.cost), 0.01);
  grid.innerHTML = dims.map(d => {
    const isSource = activeFilter && activeFilter.key === d.key;
    return `<div class="cost-card${isSource ? ' filtered' : ''}"><h3>${d.title}</h3>${costRows(d.data, d.key, maxCost(d.data), activeFilter)}</div>`;
  }).join('');
}

function costRows(arr, key, max, activeFilter) {
  return arr.map(r => {
    const val = r[key] || '—';
    const isActive = activeFilter && activeFilter.key === key && activeFilter.value === val;
    return `<div class="cost-row-wrap${isActive ? ' active' : ''}"
        onmouseenter="costHover('${key}','${escHtml(val).replace(/'/g, "\\'")}')"
        onmouseleave="costUnhover()"
        onclick="costClick('${key}','${escHtml(val).replace(/'/g, "\\'")}')" >
      <div class="cost-row">
        <span>${escHtml(val)}</span>
        <span class="cost-val">$${r.cost.toFixed(2)}</span>
      </div>
      <div class="cost-bar"><div class="cost-bar-fill" style="width:${(r.cost/max*100).toFixed(1)}%"></div></div>
    </div>`;
  }).join('') || '<div style="color:var(--fg3)">No data yet</div>';
}

function costHover(key, value) {
  clearTimeout(_costsDebounce);
  _costsDebounce = setTimeout(() => costApplyFilter(key, value), 120);
}

function costUnhover() {
  clearTimeout(_costsDebounce);
  if (_costsFilter) return;
  _costsDebounce = setTimeout(() => {
    if (!_costsFilter) renderCosts(_costsBase, null);
  }, 200);
}

function costClick(key, value) {
  clearTimeout(_costsDebounce);
  if (_costsFilter && _costsFilter.key === key && _costsFilter.value === value) {
    _costsFilter = null;
    renderCosts(_costsBase, null);
  } else {
    _costsFilter = { key, value };
    costApplyFilter(key, value);
  }
}

async function costApplyFilter(key, value) {
  const costs = await api(`/costs?filter_key=${encodeURIComponent(key)}&filter_value=${encodeURIComponent(value)}`);
  renderCosts(costs, { key, value });
}

// --- Column filters/sorting ---
const _colFilters = {};
let _colSort = { key: '', dir: '' };
let _openDropdown = null;

function _colValues(tableId, rows, col) {
  const vals = new Set();
  rows.forEach(r => { const v = r[col]; if (v != null && v !== '') vals.add(String(v)); });
  return [...vals].sort();
}

function _renderColHeader(tableId, col, label, opts = {}) {
  const fKey = `${tableId}.${col}`;
  const hasFilter = _colFilters[fKey] && _colFilters[fKey].size > 0;
  const isSorted = _colSort.key === fKey;
  const sortArrow = isSorted ? (_colSort.dir === 'asc' ? '↑' : '↓') : '';
  const iconClass = hasFilter ? 'col-icon active' : 'col-icon';
  return `<span class="col-header" onclick="_openColDropdown(event,'${tableId}','${col}')">${label}<span class="${iconClass}">▼</span>${sortArrow ? `<span class="col-sort active">${sortArrow}</span>` : ''}</span>`;
}

function _renderFilterBar(tableId) {
  const tags = [];
  for (const [fKey, vals] of Object.entries(_colFilters)) {
    if (!fKey.startsWith(tableId + '.') || !vals || vals.size === 0) continue;
    const col = fKey.slice(tableId.length + 1);
    for (const v of vals) {
      tags.push(`<span class="col-filter-tag">${col}: ${escHtml(v)} <span class="remove" onclick="_removeColFilter('${tableId}','${col}','${escHtml(v)}')">&times;</span></span>`);
    }
  }
  if (_colSort.key && _colSort.key.startsWith(tableId + '.')) {
    const col = _colSort.key.slice(tableId.length + 1);
    tags.push(`<span class="col-filter-tag">sort: ${col} ${_colSort.dir} <span class="remove" onclick="_clearColSort('${tableId}')">&times;</span></span>`);
  }
  if (tags.length) {
    tags.push(`<span style="cursor:pointer;color:var(--fg3);font-size:.65rem" onclick="_clearAllFilters('${tableId}')">clear all</span>`);
  }
  return tags.join('');
}

function _openColDropdown(e, tableId, col) {
  e.stopPropagation();
  const th = e.target.closest('th');
  if (!th) return;
  const existing = th.querySelector('.col-dropdown');
  if (existing && existing.classList.contains('open')) { existing.remove(); _openDropdown = null; return; }
  _closeDropdowns();

  const fKey = `${tableId}.${col}`;
  const activeVals = _colFilters[fKey] || new Set();
  let allVals = _colFilterValues[fKey] || [];
  // For Author columns: put the current user first
  if (col === 'Author' && _ghUser) {
    allVals = [_ghUser, ...allVals.filter(v => v !== _ghUser)];
  }

  const dd = document.createElement('div');
  dd.className = 'col-dropdown open';
  dd.onclick = e2 => e2.stopPropagation();

  // Sort options
  const isSortAsc = _colSort.key === fKey && _colSort.dir === 'asc';
  const isSortDesc = _colSort.key === fKey && _colSort.dir === 'desc';
  dd.innerHTML = `
    <div class="col-dd-sort ${isSortAsc?'active':''}" onclick="_setColSort('${tableId}','${col}','asc')">↑ Sort ascending</div>
    <div class="col-dd-sort ${isSortDesc?'active':''}" onclick="_setColSort('${tableId}','${col}','desc')">↓ Sort descending</div>
    <div class="col-dd-divider"></div>
    ${allVals.length > 8 ? `<input class="col-dd-search" placeholder="Search..." oninput="_filterDropdownItems(this)">` : ''}
    ${allVals.map(v => `<div class="col-dd-item ${activeVals.has(v)?'selected':''}" onclick="_toggleColFilter('${tableId}','${col}',this)" data-val="${escHtml(v)}">${activeVals.has(v)?'✓ ':''}${escHtml(v)}</div>`).join('')}
  `;

  th.style.position = 'relative';
  th.appendChild(dd);
  _openDropdown = dd;
  const search = dd.querySelector('.col-dd-search');
  if (search) search.focus();
}

function _filterDropdownItems(input) {
  const q = input.value.toLowerCase();
  input.closest('.col-dropdown').querySelectorAll('.col-dd-item').forEach(it => {
    it.style.display = it.dataset.val.toLowerCase().includes(q) ? '' : 'none';
  });
}

function _toggleColFilter(tableId, col, el) {
  const fKey = `${tableId}.${col}`;
  if (!_colFilters[fKey]) _colFilters[fKey] = new Set();
  const val = el.dataset.val;
  if (_colFilters[fKey].has(val)) _colFilters[fKey].delete(val);
  else _colFilters[fKey].add(val);
  _closeDropdowns();
  _colFilterCallbacks[tableId]?.();
}

function _removeColFilter(tableId, col, val) {
  const fKey = `${tableId}.${col}`;
  if (_colFilters[fKey]) _colFilters[fKey].delete(val);
  _colFilterCallbacks[tableId]?.();
}

function _setColSort(tableId, col, dir) {
  const fKey = `${tableId}.${col}`;
  if (_colSort.key === fKey && _colSort.dir === dir) { _colSort = {key:'',dir:''}; }
  else { _colSort = {key: fKey, dir}; }
  _closeDropdowns();
  _colFilterCallbacks[tableId]?.();
}

function _clearColSort(tableId) {
  _colSort = {key:'',dir:''};
  _colFilterCallbacks[tableId]?.();
}

function _clearAllFilters(tableId) {
  for (const k of Object.keys(_colFilters)) {
    if (k.startsWith(tableId + '.')) delete _colFilters[k];
  }
  if (_colSort.key && _colSort.key.startsWith(tableId + '.')) _colSort = {key:'',dir:''};
  _colFilterCallbacks[tableId]?.();
}

function _closeDropdowns() {
  if (_openDropdown) { _openDropdown.remove(); _openDropdown = null; }
}
document.addEventListener('click', _closeDropdowns);

function _applyColFilters(tableId, rows, colAccessor) {
  let filtered = rows;
  for (const [fKey, vals] of Object.entries(_colFilters)) {
    if (!fKey.startsWith(tableId + '.') || !vals || vals.size === 0) continue;
    const col = fKey.slice(tableId.length + 1);
    filtered = filtered.filter(r => {
      const v = colAccessor(r, col);
      if (Array.isArray(v)) return v.some(x => vals.has(String(x)));
      return vals.has(String(v));
    });
  }
  if (_colSort.key && _colSort.key.startsWith(tableId + '.')) {
    const col = _colSort.key.slice(tableId.length + 1);
    const dir = _colSort.dir === 'asc' ? 1 : -1;
    filtered.sort((a, b) => {
      let va = colAccessor(a, col), vb = colAccessor(b, col);
      if (Array.isArray(va)) va = va.join(', ');
      if (Array.isArray(vb)) vb = vb.join(', ');
      if (va == null) return 1; if (vb == null) return -1;
      if (typeof va === 'number' && typeof vb === 'number') return (va - vb) * dir;
      return String(va).localeCompare(String(vb)) * dir;
    });
  }
  return filtered;
}

const _colFilterValues = {};
const _colFilterCallbacks = {};

// --- Jobs ---
let jobFilter = '';
let jobPage = 0;
let _jobsAll = [];      // cumulative job list for infinite scroll
let _jobsTotal = 0;
let _jobsHasMore = false;
let _jobsLoading = false;
let _jobsPendingRefresh = false;  // coalesce SSE events that arrive while a load is in flight
const JOB_PAGE_SIZE = 50;
const PRIORITY_LABELS = {1: 'manual', 2: 'review', 3: 'triage', 4: 'fix', 5: 'babysit', 6: 'backport'};
const PRIORITY_COLORS = {1: 'p1', 2: 'p2', 3: 'p3', 4: 'p4', 5: 'p5', 6: 'p6'};

function setJobFilter(f) {
  jobFilter = f;
  jobPage = 0;
  _jobsAll = [];
  document.querySelectorAll('.queue-tab').forEach(t => t.classList.toggle('active', t.dataset.f === f));
  loadJobs();
}


function formatDuration(seconds) {
  if (!seconds || seconds < 0) return '—';
  if (seconds < 60) return Math.round(seconds) + 's';
  const m = Math.floor(seconds / 60);
  const s = Math.round(seconds % 60);
  if (m < 60) return m + 'm' + (s > 0 ? s + 's' : '');
  const h = Math.floor(m / 60);
  return h + 'h' + (m % 60) + 'm';
}

async function loadJobs(append = false) {
  if (_jobsLoading) {
    if (!append) _jobsPendingRefresh = true;  // remember a full refresh is needed
    return;
  }
  if (!append) { _jobsAll = []; jobPage = 0; }
  _jobsLoading = true;
  _jobsPendingRefresh = false;
  try {
    const offset = jobPage * JOB_PAGE_SIZE;
    const params = new URLSearchParams({limit: JOB_PAGE_SIZE, offset});
    if (jobFilter) params.set('status', jobFilter);
    const [result, queue, settings] = await Promise.all([
      api('/jobs?' + params),
      api('/queue'),
      api('/settings'),
    ]);
    const jobs = Array.isArray(result) ? result : (result.items || []);
    const totalJobs = Array.isArray(result) ? jobs.length : (result.total || 0);
    _jobsTotal = totalJobs;
    _jobsHasMore = (_jobsAll.length + jobs.length) < totalJobs;
    // Append deduped by id
    const existing = new Set(_jobsAll.map(j => j.id));
    for (const j of jobs) { if (!existing.has(j.id)) _jobsAll.push(j); }
    const isPaused = settings.paused;

    // Queue header — only render if the jobs pane is currently mounted in the DOM
    const hdr = document.getElementById('queue-header');
    if (!hdr) return;  // jobs view not open; data is cached in _jobsAll for when it opens
    const total = queue.queued + queue.running;
    hdr.innerHTML = `
    <div class="queue-stat depth"><div class="val">${queue.queued}</div><div class="lbl">Queued</div></div>
    <div class="queue-stat running"><div class="val">${queue.running}</div><div class="lbl">Running</div></div>
    <div class="queue-stat done"><div class="val">${queue.done_today}</div><div class="lbl">Done today</div></div>
    <div class="queue-stat wait"><div class="val">${formatDuration(queue.avg_wait_s)}</div><div class="lbl">Avg wait</div></div>
    <div class="queue-stat duration"><div class="val">${formatDuration(queue.avg_run_s)}</div><div class="lbl">Avg duration</div></div>
    <div class="queue-depth-bar">
      <div class="bar">
        ${queue.by_priority.map(p => {
          const w = total > 0 ? (p.count / total * 100) : 0;
          const colors = {1:'var(--red)',2:'var(--purple)',3:'var(--accent)',4:'var(--green)',5:'var(--yellow)',6:'var(--orange)'};
          return `<div class="bar-seg" style="width:${w}%;background:${colors[p.priority]||'var(--fg3)'}"></div>`;
        }).join('')}
        ${queue.running > 0 && total > 0 ? `<div class="bar-seg" style="width:${queue.running/total*100}%;background:var(--green);opacity:.5"></div>` : ''}
      </div>
      <div class="legend">
        ${queue.by_priority.map(p => `<span style="--c:${({1:'var(--red)',2:'var(--purple)',3:'var(--accent)',4:'var(--green)',5:'var(--yellow)',6:'var(--orange)'})[p.priority]}">${PRIORITY_LABELS[p.priority]||'?'}: ${p.count}</span>`).join('')}
      </div>
    </div>
    <button onclick="toggleGlobalPause()" style="margin-left:auto;padding:4px 12px;border:none;border-radius:4px;cursor:pointer;font-weight:600;font-size:.78rem;background:${isPaused?'var(--green)':'var(--orange)'};color:#0f172a">${isPaused?'&#9654; Resume':'&#9208; Pause All'}</button>
  `;

    // Column headers
    const TID = 'jobs';
    const jobCols = [
      {key:'id',label:'#'},
      {key:'priority',label:'Priority',filter:true,display:j=>PRIORITY_LABELS[j.priority]||String(j.priority)},
      {key:'type',label:'Type',filter:true},
      {key:'repo',label:'Repo',filter:true},
      {key:'pr',label:'PR'},
      {key:'signal',label:'Signal',filter:true},
      {key:'status',label:'Status',filter:true},
      {key:'wait',label:'Wait'},
      {key:'duration',label:'Duration'},
      {key:'session',label:'Session'},
      {key:'created_at',label:'Created'},
    ];
    _colFilterCallbacks[TID] = () => { _renderJobsTable(_jobsAll, _jobsTotal); _pushFilterHash(); };
    // Collect unique filter values
    for (const c of jobCols) {
      if (!c.filter) continue;
      const fKey = `${TID}.${c.key}`;
      const vals = new Set();
      _jobsAll.forEach(j => {
        const v = c.display ? c.display(j) : j[c.key];
        if (v != null && v !== '') vals.add(String(v));
      });
      _colFilterValues[fKey] = [...vals].sort();
    }
    _renderJobsTable(_jobsAll, _jobsTotal);
  } finally {
    _jobsLoading = false;
    if (_jobsPendingRefresh) loadJobs();  // catch SSE events coalesced during this fetch
  }
}

function _renderJobsTable(jobs, totalJobs) {
  const TID = 'jobs';
  const jobCols = [
    {key:'id',label:'#'},
    {key:'priority',label:'Priority',filter:true,display:j=>PRIORITY_LABELS[j.priority]||String(j.priority)},
    {key:'type',label:'Type',filter:true},
    {key:'repo',label:'Repo',filter:true},
    {key:'pr',label:'PR'},
    {key:'signal',label:'Signal',filter:true},
    {key:'status',label:'Status',filter:true},
    {key:'wait',label:'Wait'},
    {key:'duration',label:'Duration'},
    {key:'session',label:'Session'},
    {key:'created_at',label:'Created'},
  ];

  document.getElementById('jobs-thead').innerHTML = jobCols.map(c =>
    `<th>${c.filter ? _renderColHeader(TID, c.key, c.label) : c.label}</th>`
  ).join('');
  document.getElementById('jobs-filter-bar').innerHTML = _renderFilterBar(TID);

  // Apply client-side filters/sort
  const colAccessor = (j, col) => {
    if (col === 'priority') return PRIORITY_LABELS[j.priority] || String(j.priority);
    return j[col];
  };
  const filtered = _applyColFilters(TID, jobs, colAccessor);

  const body = document.getElementById('jobs-body');
  const now = Date.now() / 1000;
  body.innerHTML = filtered.map(j => {
    const waitTime = j.started_at && j.created_at ? j.started_at - j.created_at : (j.status === 'queued' ? now - j.created_at : null);
    const runTime = j.finished_at && j.started_at ? j.finished_at - j.started_at : (j.status === 'running' && j.started_at ? now - j.started_at : null);
    const waitClass = waitTime > 300 ? 'color:var(--red)' : waitTime > 60 ? 'color:var(--orange)' : '';
    const result = j.result || {};
    const summary = result.summary || '';
    const blockedReason = j.blocked_reason || (result.blocker && result.blocker.message) || '';
    const nextSteps = (result.next_steps || []).slice(0, 3);
    // Popup body — richer now with result file data
    const popupSummary = summary ? `<div style="margin-top:.4rem;padding-top:.4rem;border-top:1px solid var(--bg3);font-size:.75rem;color:var(--fg2);white-space:pre-wrap">${escHtml(summary.slice(0,300))}${summary.length>300?'…':''}</div>` : '';
    const popupBlocker = blockedReason ? `<div style="margin-top:.3rem;color:var(--orange);font-size:.75rem"><strong>Blocked:</strong> ${escHtml(blockedReason.slice(0,200))}</div>` : '';
    const popupNextSteps = nextSteps.length ? `<div style="margin-top:.3rem;font-size:.72rem;color:var(--fg3)"><strong>Next:</strong> ${nextSteps.map(s => escHtml(s)).join(' · ')}</div>` : '';
    const popupLegacy = !summary && j.last_message ? `<div style="margin-top:.4rem;padding-top:.4rem;border-top:1px solid var(--bg3);font-size:.75rem;color:var(--fg2);max-height:150px;overflow:auto;white-space:pre-wrap">${escHtml(j.last_message.slice(0,300))}${j.last_message.length>300?'…':''}</div>` : '';
    const unblockBtn = j.status === 'blocked' ? `<button class="btn-sm btn-warn" onclick="openUnblockModal(${j.id}, '${escHtml(blockedReason).replace(/'/g,'\'')}');event.stopPropagation()" title="Provide response to unblock">Unblock</button>` : '';
    return `<tr class="${j.status === 'blocked' ? 'job-blocked' : j.status === 'budget' ? 'job-budget' : ''}">
      <td>#${j.id}</td>
      <td><span class="priority-badge ${PRIORITY_COLORS[j.priority]||'p3'}">${PRIORITY_LABELS[j.priority]||j.priority}</span></td>
      <td><span class="type-badge ${j.type}">${j.type}</span></td>
      <td>${j.repo ? `<a href="https://github.com/${j.repo}" target="_blank">${j.repo}</a>` : '—'}</td>
      <td>${j.pr ? `<a href="#${j.repo}/prs/${j.pr}">#${j.pr}</a>` : '—'}</td>
      <td>${j.signal || '—'}</td>
      <td><span class="status-dot ${j.status}"></span> ${j.status}${unblockBtn}</td>
      <td style="${waitClass}">${formatDuration(waitTime)}</td>
      <td>${formatDuration(runTime)}</td>
      <td>${j.session_id ? `<span class="hover-popup"><a href="#chat/${j.session_id}" onclick="selectSession('${j.session_id}');switchMainTab(document.querySelector('[data-pane=chat]'));return false">${j.session_id.slice(0,8)}</a><span class="popup-card" style="text-align:left;white-space:normal;min-width:280px;max-width:400px"><div><strong>${j.type}</strong> — ${j.status}</div><div style="color:var(--fg3);margin-top:.2rem">ID: ${j.session_id}</div>${j.started_at ? `<div>Started: ${formatAge(j.started_at)}</div>` : ''}${j.finished_at ? `<div>Duration: ${formatDuration(j.finished_at - j.started_at)}</div>` : ''}${popupSummary}${popupBlocker}${popupNextSteps}${popupLegacy}</span></span>` : '—'}</td>
      <td title="${j.created_at ? new Date(j.created_at*1000).toLocaleString() : ''}">${formatAge(j.created_at)}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="11" class="empty-state">No jobs</td></tr>';

  // Infinite scroll sentinel (replaces Prev/Next pager)
  const pager = document.getElementById('jobs-pager');
  if (pager) pager.innerHTML = _jobsTotal > 0 ? `<span class="page-info">${jobs.length} / ${_jobsTotal} jobs</span>` : '';
  if (_jobsHasMore) {
    // sentinel goes in the scrollable container (parent of the table)
    const scrollEl = document.getElementById('jobs-table')?.closest('[style*="overflow-y"]') || document.getElementById('jobs-pager')?.parentElement;
    if (scrollEl) {
      _makeInfiniteScrollSentinel(scrollEl, scrollEl, () => {
        jobPage++;
        loadJobs(true);
      });
    }
  }
}

// --- Tab switching + URL routing ---

// ═══════════════════════════════════════════════════════════
// Mobile navigation — floating topbar + bottom tabs + project list
// ═══════════════════════════════════════════════════════════

// State for mobile navigation
let _ghUser = '';  // current GitHub login (from /api/settings), used to sort Author first
// Fetch once at boot
(async () => { try { const s = await api('/settings'); _ghUser = s.gh_user || ''; } catch(_) {} })();

let _mobileProjectTab = 'prs';  // current bottom-tab: 'prs' | 'issues' | 'chat'

function isMobile() { return window.innerWidth <= 899; }

function setMobileTitle(text, showBack, subtitle) {
  const titleEl = document.getElementById('mobile-topbar-title');
  const subEl   = document.getElementById('mobile-topbar-subtitle');
  const backBtn = document.getElementById('mobile-back-btn');
  if (titleEl) titleEl.textContent = text || 'ForgeBot';
  if (subEl) {
    if (subtitle) { subEl.textContent = subtitle; subEl.classList.remove('hidden'); }
    else { subEl.textContent = ''; subEl.classList.add('hidden'); }
  }
  if (backBtn) {
    if (showBack) backBtn.classList.remove('hidden');
    else backBtn.classList.add('hidden');
  }
}

function toggleMobileMenu(e) {
  e.stopPropagation();
  document.getElementById('mobile-topbar-dropdown').classList.toggle('open');
}

// ── Mobile filter bar ────────────────────────────────────────
// Each pill is a col-header-style button that opens a col-dropdown.
// pills: [{ tableId, col, label, noSort }]
function _setMobileFilterBar(pills) {
  const bar = document.getElementById('mobile-filter-bar');
  if (!bar) return;
  if (!pills || !pills.length || !isMobile()) {
    bar.innerHTML = '';
    document.body.classList.remove('mobile-filterbar-active');
    return;
  }
  document.body.classList.add('mobile-filterbar-active');
  bar.innerHTML = pills.map(p => {
    const fKey = `${p.tableId}.${p.col}`;
    const activeVals = _colFilters[fKey];
    const hasFilter = activeVals && activeVals.size > 0;
    const isSorted = _colSort.key === fKey;
    const sortArrow = isSorted ? (_colSort.dir === 'asc' ? '↑' : '↓') : '';
    const iconCls = hasFilter ? 'col-icon active' : 'col-icon';
    // When filtered: show the selected value(s) instead of the column name
    let labelText = escHtml(p.label);
    if (hasFilter) {
      const vals = [...activeVals];
      const joined = vals.map(v => escHtml(v)).join(', ');
      // Truncate at ~20 chars to fit the pill
      labelText = joined.length > 20 ? joined.slice(0, 18) + '…' : joined;
    }
    return `<div class="mfb-pill${hasFilter || isSorted ? ' active' : ''}" style="position:relative"
      onclick="_openMFBDropdown(event,'${p.tableId}','${p.col}',${!!p.noSort})">
      <span class="col-header">
        ${labelText}<span class="${iconCls}">▼</span>${sortArrow ? `<span class="col-sort active">${sortArrow}</span>` : ''}
      </span>
    </div>`;
  }).join('');
}

// Open a col-dropdown anchored on a mfb-pill — rendered as a body portal
// to escape overflow:hidden on the filter bar.
function _openMFBDropdown(e, tableId, col, noSort) {
  e.stopPropagation();
  const pill = e.currentTarget;

  // Toggle: close if already open for this pill
  const existing = document.getElementById('mfb-portal-dd');
  if (existing) {
    const wasThisPill = existing.dataset.pill === `${tableId}.${col}`;
    existing.remove();
    _openDropdown = null;
    if (wasThisPill) return;
  }
  _closeDropdowns();

  const fKey = `${tableId}.${col}`;
  const activeVals = _colFilters[fKey] || new Set();
  let allVals = _colFilterValues[fKey] || [];
  // For Author columns: put the current user first
  if (col === 'Author' && _ghUser) {
    allVals = [_ghUser, ...allVals.filter(v => v !== _ghUser)];
  }

  const isSortAsc  = _colSort.key === fKey && _colSort.dir === 'asc';
  const isSortDesc = _colSort.key === fKey && _colSort.dir === 'desc';
  const sortRows = noSort ? '' : `
    <div class="col-dd-sort ${isSortAsc?'active':''}"  onclick="_setColSort('${tableId}','${col}','asc')">↑ Sort ascending</div>
    <div class="col-dd-sort ${isSortDesc?'active':''}" onclick="_setColSort('${tableId}','${col}','desc')">↓ Sort descending</div>
    <div class="col-dd-divider"></div>`;

  const dd = document.createElement('div');
  dd.id = 'mfb-portal-dd';
  dd.dataset.pill = fKey;
  dd.className = 'col-dropdown open mfb-dropdown';
  dd.onclick = e2 => e2.stopPropagation();
  dd.innerHTML = sortRows +
    (allVals.length
      ? allVals.map(v => `<div class="col-dd-item ${activeVals.has(v)?'selected':''}" onclick="_toggleColFilter('${tableId}','${col}',this)" data-val="${escHtml(v)}">${activeVals.has(v)?'✓ ':''}${escHtml(v)}</div>`).join('')
      : `<div class="col-dd-item" style="color:var(--fg3);cursor:default">No values</div>`);

  // Position below the pill using viewport coords
  document.body.appendChild(dd);
  const rect = pill.getBoundingClientRect();
  dd.style.position = 'fixed';
  dd.style.top  = (rect.bottom + 4) + 'px';
  dd.style.left = rect.left + 'px';
  // Clamp to viewport right edge
  const ddW = Math.max(180, rect.width);
  dd.style.minWidth = ddW + 'px';
  const overflowRight = rect.left + ddW - window.innerWidth + 8;
  if (overflowRight > 0) dd.style.left = (rect.left - overflowRight) + 'px';

  _openDropdown = dd;
}

// Build filter pills for the PRs list view
function _buildPRFilterPills() {
  if (!isMobile() || activeProject === '__all__') return null;
  const tid = 'pr-table';
  return [
    { tableId: tid, col: 'State',   label: 'State' },
    { tableId: tid, col: 'CI',      label: 'CI' },
    { tableId: tid, col: 'Author',  label: 'Author' },
    { tableId: tid, col: 'Labels',  label: 'Labels' },
    { tableId: tid, col: 'Reviews', label: 'Reviews' },
  ];
}

// Build filter pills for the Issues list view
function _buildIssueFilterPills() {
  if (!isMobile()) return null;
  const tid = _ISSUE_TABLE_ID;
  return [
    { tableId: tid, col: 'State',  label: 'State' },
    { tableId: tid, col: 'Labels', label: 'Labels' },
    { tableId: tid, col: 'Author', label: 'Author' },
  ];
}

function _syncMobileFilterBar() {
  if (!isMobile()) return;
  const { section } = _nav;
  if (section === 'prs') {
    _setMobileFilterBar(_buildPRFilterPills());
  } else if (section === 'issues') {
    _setMobileFilterBar(_buildIssueFilterPills());
  } else {
    _setMobileFilterBar(null);
  }
}

function mobileNavTo(pane) {
  document.getElementById('mobile-topbar-dropdown')?.classList.remove('open');
  if (pane === 'projects') {
    _selectProjectMobile('__all__');
    return;
  }
  if (pane === 'prs') {
    if (activeProject !== '__all__') {
      navigateTo('prs', activeProject);
    } else {
      _selectProjectMobile('__all__');
    }
    return;
  }
  if (pane === 'issues') {
    if (activeProject !== '__all__') {
      navigateTo('issues', activeProject);
    } else {
      const tabEl = document.querySelector('[data-pane="issues"]');
      if (tabEl) switchMainTab(tabEl);
    }
    return;
  }
  // All other panes (settings, crons, gateway, jobs, costs, triage, worktrees, chat):
  // route via _deskNavGlobal so hash + mobile chrome are always in sync.
  _deskNavGlobal(pane);
}

function mobileGoBack() {
  if (!isMobile()) return;
  const { section } = _nav;

  // Chat detail → chat list (not part of _nav yet)
  if (document.getElementById('pane-chat')?.classList.contains('chat-view-open')) {
    chatGoBack(); return;
  }

  // All project-section back navigation goes through navigateBack()
  if (['hub','prs','pr','issues','issue','sessions','session','jobs'].includes(section)) {
    navigateBack(); return;
  }

  // Global panes (settings, gateway, crons, costs, etc.) → back to Projects hub
  _deskNavGlobal('projects');
}

// Animate target pane sliding in from the left, then run callback
function _mobileSlideInFromLeft(targetPane, afterSwitch) {
  const targetEl = document.getElementById('pane-' + targetPane);
  if (!targetEl) {
    const tabEl = document.querySelector(`[data-pane="${targetPane}"]`);
    if (tabEl) switchMainTab(tabEl, true);
    if (afterSwitch) afterSwitch();
    return;
  }
  // Position the target pane off-screen to the left instantly, make it visible
  targetEl.style.transition = 'none';
  targetEl.style.transform = 'translateX(-100%)';
  targetEl.style.display = 'flex';
  const tabEl = document.querySelector(`[data-pane="${targetPane}"]`);
  if (tabEl) switchMainTab(tabEl, true);
  // Force reflow, then animate to position
  void targetEl.offsetWidth;
  targetEl.style.transition = 'transform .22s cubic-bezier(.2,0,.4,1)';
  targetEl.style.transform = '';
  setTimeout(() => {
    targetEl.style.transition = '';
    if (afterSwitch) afterSwitch();
  }, 220);
}

// Mobile bottom tab: switch between PRs / Issues / Sessions within the current project
function mobileBottomTab(tab) {
  _mobileProjectTab = tab;
  document.querySelectorAll('.mobile-bottom-tab').forEach(b => {
    b.classList.toggle('active', b.dataset.mbt === tab);
  });
  if (tab === 'prs') {
    navigateTo('prs', activeProject);
  } else if (tab === 'issues') {
    navigateTo('issues', activeProject);
  } else if (tab === 'chat') {
    navigateTo('sessions', activeProject);
  }
}

// Called when selecting a project on mobile (from project-list cards)
function _selectProjectMobile(name) {
  activeProject = name;
  renderProjectTabs();
  if (name !== '__all__') {
    navigateTo('hub', name);
    _slideTo(1);
  } else {
    _nav = { section: 'prs', repo: '', id: null };
    _slideTo(0);
    renderMobileProjectList();
    setMobileTitle('Projects', false);
    _updateNavHash();
  }
}

// Render L1: project hub overview tiles
// Silently fetch issues for a repo and re-render the hub tile once loaded
const _hubIssueFetchInFlight = new Set();
async function _fetchIssueCountForHub(repo) {
  if (_hubIssueFetchInFlight.has(repo)) return;
  _hubIssueFetchInFlight.add(repo);
  try {
    // Use /api/items which returns total_count from GitHub GraphQL
    const data = await api(`/items?repo=${encodeURIComponent(repo)}&type=issue&state=OPEN&limit=50`);
    if (!_issuesData) _issuesData = {};
    _issuesData[repo] = data.items || [];
    // Store total_count in _itemsPages so _getIssueTotal picks it up
    const st = _getItemsState(repo, 'issue');
    if (data.total_count != null) st.total_count = data.total_count;
    if (!st.items.length) {
      st.items = data.items || [];
      st.next_cursor = data.next_cursor || null;
      st.has_more = !!data.has_more;
    }
    // Re-render hub if still showing this repo (mobile + desktop)
    if (activeProject === repo) renderMobileProjectHub(repo);
    if (!isMobile() && _nav.section === 'hub' && _nav.repo === repo) {
      const contentEl = document.getElementById('proj-content');
      if (contentEl) renderDeskProjectHub(repo, contentEl);
    }
  } catch(e) {
    // silently ignore — hub will just keep showing '…'
  } finally {
    _hubIssueFetchInFlight.delete(repo);
  }
}

function renderMobileProjectHub(repo) {
  const el = document.getElementById('mobile-project-hub');
  if (!el) return;
  const short = repo.split('/').pop();

  // Gather counts from already-loaded data
  const proj = projectsData.find(p => p.repos.includes(repo));
  const prs = proj ? proj.prs.filter(pr => pr.repo === repo) : [];
  const prOpen = prs.length;
  const issueCount = _getIssueTotal(repo) ?? '…';
  const sessionCount = sessions.filter(s => s.repo === repo || (s.context && s.context.repo === repo)).length;
  const jobCount = _jobsAll.filter(j => j.repo === repo || (j.context && j.context.repo === repo)).length;

  // If issues not yet loaded, fetch them silently and re-render the hub
  if (!_issuesData || _issuesData[repo] == null) {
    _fetchIssueCountForHub(repo);
  }

  function tile(icon, label, count, hasBadge, action) {
    const badge = hasBadge && count > 0
      ? `<span class="mph-tile-badge">${count}</span>`
      : `<span class="mph-tile-count">${count}</span>`;
    return `<div class="mph-tile" onclick="${action}">
      <div class="mph-tile-icon">${icon}</div>
      <span class="mph-tile-label">${label}</span>
      ${badge}
      <span class="mph-tile-arrow">›</span>
    </div>`;
  }

  el.innerHTML = `
    <div class="mph-repo-header">${escHtml(short)}</div>
    <div class="mph-group">
      ${tile('📋', 'Pull Requests', prOpen, true, `_mobileHubNav('prs','${escHtml(repo)}')`)}
      ${tile('🐛', 'Issues', issueCount, true, `_mobileHubNav('issues','${escHtml(repo)}')`)}
      ${tile('💬', 'Sessions', sessionCount, false, `_mobileHubNav('sessions','${escHtml(repo)}')`)}
      ${tile('⚙', 'Jobs', jobCount, false, `_mobileHubNav('jobs','${escHtml(repo)}')`)}
    </div>`;
  el.scrollTop = 0;
}

// Navigate from hub tile to a sub-view (slide L1 → L2)
function _mobileHubNav(section, repo) {
  if (repo && repo !== '__all__') activeProject = repo;
  document.getElementById('mobile-topbar-dropdown')?.classList.remove('open');
  if (section === 'chat') {
    _mobileSlideOutThenSwitch('chat', `${activeProject}/sessions`);
  } else {
    navigateTo(section, repo || activeProject);
  }
}

// Animate the current pane sliding out to the left, then switch to target pane
function _mobileSlideOutThenSwitch(targetPane, hashPath) {
  const paneEl = document.getElementById('pane-projects');
  if (!paneEl) {
    const tabEl = document.querySelector(`[data-pane="${targetPane}"]`);
    if (tabEl) switchMainTab(tabEl);
    return;
  }
  // Slide out leftward
  paneEl.style.transition = 'transform .22s cubic-bezier(.4,0,.6,1)';
  paneEl.style.transform = 'translateX(-100%)';
  setTimeout(() => {
    paneEl.style.transition = '';
    paneEl.style.transform = '';
    const tabEl = document.querySelector(`[data-pane="${targetPane}"]`);
    if (tabEl) switchMainTab(tabEl, true);
    if (hashPath) { _lastHash = hashPath; history.pushState(null, '', '#' + hashPath); }
  }, 220);
}

// Render the mobile project-list screen
function renderMobileProjectList() {
  const el = document.getElementById('mobile-project-list');
  if (!el) return;
  if (!projectsData || projectsData.length === 0) {
    el.innerHTML = '<div class="chat-empty" style="margin-top:2rem">Loading projects…</div>';
    return;
  }

  // Build per-project groups (iOS grouped list style)
  const groups = projectsData.map(p => {
    const repos = p.repos.map(repo => {
      const prs = p.prs.filter(pr => pr.repo === repo);
      const isWatched = watchedRepos.has(repo);
      const loading = !p.prs.length && p.loading > 0;
      return { repo, short: repo.split('/').pop(), count: prs.length, isWatched, loading };
    });
    return { name: p.name, repos };
  }).filter(g => g.repos.length > 0);

  // Repo icon: pick based on repo name
  function repoIcon(short) {
    if (short.includes('camel'))  return '🐪';
    if (short.includes('maven'))  return '🪶';
    if (short.includes('jline'))  return '📟';
    if (short.includes('scalpel'))return '⚔️';
    if (short.includes('domtrip'))return '🗺️';
    if (short.includes('pilot'))  return '🧭';
    return '📁';
  }

  el.innerHTML = groups.map(g => {
    const cards = g.repos.map(r => {
      const badge = r.count > 0 ? `<span class="mpc-badge">${r.count}</span>` : '';
      const watch = r.isWatched ? '<span class="mpc-watch">👁</span>' : '';
      const load  = r.loading   ? '<span style="color:var(--yellow);font-size:.75rem">…</span>' : '';
      const issueStr = (_issuesData && _issuesData[r.repo]) ? `${_issuesData[r.repo].length} issue${_issuesData[r.repo].length !== 1 ? 's' : ''}` : '';
      const meta  = [watch, load, issueStr ? `<span>${issueStr}</span>` : ''].filter(Boolean).join('');
      return `<div class="mobile-project-card" onclick="_selectProjectMobile('${r.repo}')">
        <div class="mpc-icon">${repoIcon(r.short)}</div>
        <div class="mpc-body">
          <div class="mpc-name">${escHtml(r.short)}</div>
          <div class="mpc-meta">${meta}</div>
        </div>
        ${badge}
        <span class="mpc-arrow">›</span>
      </div>`;
    }).join('');
    return `<div class="mobile-project-list-header">${escHtml(g.name)}</div>
      <div class="mobile-project-group">${cards}</div>`;
  }).join('');
}

// _syncMobileState: legacy shim — delegates to _updateNavMobileChrome which derives
// all state from _nav. Kept for call sites not yet migrated.
function _syncMobileState() {
  _updateNavMobileChrome();
  _syncMobileFilterBar();
}


// Close mobile topbar dropdown on outside click
document.addEventListener('click', () => {
  document.getElementById('mobile-topbar-dropdown')?.classList.remove('open');
});

function _dismissTooltips() {
  clearTimeout(_prTooltipTimer); clearTimeout(_prTooltipHideTimer);
  _prTooltipEl.style.display = 'none'; _prTooltipLink = null;
  clearTimeout(_issueTooltipTimer); clearTimeout(_issueTooltipHideTimer);
  _issueTooltipEl.style.display = 'none'; _issueTooltipLink = null;
  // _refTooltip timers/state declared later but we guard with typeof
  if (typeof _refTooltipTimer !== 'undefined') clearTimeout(_refTooltipTimer);
  if (typeof _refTooltipHideTimer !== 'undefined') clearTimeout(_refTooltipHideTimer);
  if (typeof _refTooltipLink !== 'undefined') _refTooltipLink = null;
}

// ══════════════════════════════════════════════════════════════
// ── Desktop contextual nav (_renderDeskNav) ───────────────────
// ══════════════════════════════════════════════════════════════

// Starred projects stored in localStorage
let _deskStarred = new Set(JSON.parse(localStorage.getItem('deskStarred') || '[]'));
function _saveDeskStarred() { localStorage.setItem('deskStarred', JSON.stringify([..._deskStarred])); }
function _toggleDeskStar(repo, e) {
  e.stopPropagation();
  if (_deskStarred.has(repo)) _deskStarred.delete(repo);
  else _deskStarred.add(repo);
  _saveDeskStarred();
  _renderDeskNav();
}

// Global pane definitions for the ⋯ menu
// Chat and Jobs are per-project; they don't appear at the top level
const _GLOBAL_PANES = [
  { pane: 'projects', icon: '📋', label: 'Projects' },
  { pane: 'gateway',  icon: '🔗', label: 'Gateway' },
  { pane: 'crons',    icon: '⏱', label: 'Crons' },
  { pane: 'triage',   icon: '📬', label: 'Triage' },
  { pane: 'costs',    icon: '💰', label: 'Costs' },
  { pane: 'worktrees',icon: '🌿', label: 'Worktrees' },
  { pane: 'settings', icon: '⚙',  label: 'Settings' },
];

// Section sub-tabs for the project context
const _PROJ_SECTIONS = [
  { section: 'prs',      label: 'PRs' },
  { section: 'issues',   label: 'Issues' },
  { section: 'sessions', label: 'Chat' },
  { section: 'jobs',     label: 'Jobs' },
];

function _renderDeskNav() {
  const el = document.getElementById('desk-nav');
  if (!el) return;

  const { section, repo, id } = _nav;
  const activePaneName = document.querySelector('.pane.active')?.id?.replace('pane-', '') || 'projects';

  // Navigation levels:
  //   global    — not in projects pane (chat, jobs, gateway, etc.)
  //   projects  — projects pane, no repo selected (project list)
  //   hub/list  — projects pane, repo selected, at hub or section list
  //   detail    — projects pane, repo selected, item open
  const PROJECT_SECTIONS = new Set(['hub','prs','pr','issues','issue','sessions','session','jobs']);
  const inProjectsPane   = activePaneName === 'projects';
  const inDetail         = section === 'pr' || section === 'issue' || section === 'session';
  const inHubOrList      = inProjectsPane && !!repo && !inDetail;
  const inProjectsList   = inProjectsPane && !repo;
  const inGlobal         = !inProjectsPane;

  // Collect all repos from projectsData
  const allRepos = [];
  for (const p of (projectsData || [])) {
    for (const r of (p.repos || [])) {
      const prs = p.prs ? p.prs.filter(pr => pr.repo === r) : [];
      allRepos.push({ repo: r, short: r.split('/').pop(), count: prs.length });
    }
  }
  const starred   = allRepos.filter(r => _deskStarred.has(r.repo));
  const unstarred = allRepos.filter(r => !_deskStarred.has(r.repo));

  // ── Build HTML pieces ──

  // 1. Back button
  let backHtml = '';
  if (inDetail) {
    const listSection  = section === 'pr' ? 'prs' : section === 'issue' ? 'issues' : 'sessions';
    const listLabel    = section === 'pr' ? 'PRs' : section === 'issue' ? 'Issues' : 'Chat';
    backHtml = `<div class="desk-nav-back" onclick="navigateTo('${listSection}','${escHtml(repo)}')" title="Back">
      <span class="dnb-arrow">‹</span> <span>${listLabel}</span>
    </div><span class="desk-nav-sep">›</span>`;
  } else if (inHubOrList) {
    backHtml = `<div class="desk-nav-back" onclick="deskNavToProjects()" title="Projects">
      <span class="dnb-arrow">‹</span> <span>Projects</span>
    </div><span class="desk-nav-sep">›</span>`;
  }

  // 2. Project chips (starred + active if unstarred + overflow)
  let projHtml = '';
  if (repo && (inHubOrList || inDetail)) {
    const activeIsStarred = _deskStarred.has(repo);

    const starredChips = starred.map(r => {
      const isActive = r.repo === repo;
      const badge = r.count > 0 ? `<span class="dnp-badge">${r.count}</span>` : '';
      return `<div class="desk-nav-proj${isActive ? ' active' : ''}" onclick="deskNavSelectProject('${escHtml(r.repo)}')">
        ${escHtml(r.short)}${badge}
        <span class="dnp-star starred" onclick="_toggleDeskStar('${escHtml(r.repo)}',event)" title="Unstar">★</span>
      </div>`;
    }).join('');

    let activeChip = '';
    if (!activeIsStarred) {
      const info  = allRepos.find(r => r.repo === repo);
      const badge = info && info.count > 0 ? `<span class="dnp-badge">${info.count}</span>` : '';
      activeChip = `<div class="desk-nav-proj active" onclick="deskNavSelectProject('${escHtml(repo)}')">
        ${escHtml(repo.split('/').pop())}${badge}
        <span class="dnp-star" onclick="_toggleDeskStar('${escHtml(repo)}',event)" title="Star">★</span>
      </div>`;
    }

    const overflow = unstarred.filter(r => r.repo !== repo);
    let overflowHtml = '';
    if (overflow.length) {
      const items = overflow.map(r => {
        const badge = r.count > 0 ? `<span class="dnp-badge" style="background:var(--bg3);color:var(--fg2)">${r.count}</span>` : '';
        return `<div class="desk-nav-overflow-dd-item" onclick="deskNavSelectProject('${escHtml(r.repo)}');_closeDeskNavDropdowns()">
          <span>${escHtml(r.short)}${badge}</span>
          <span class="dnp-star${_deskStarred.has(r.repo)?' starred':''}" onclick="_toggleDeskStar('${escHtml(r.repo)}',event)"
                title="${_deskStarred.has(r.repo)?'Unstar':'Star'}">★</span>
        </div>`;
      }).join('');
      overflowHtml = `<div class="desk-nav-overflow" onclick="_toggleDeskOverflow(event)">
        +${overflow.length} <span style="font-size:.65rem">▾</span>
        <div class="desk-nav-overflow-dd" id="desk-nav-overflow-dd">${items}</div>
      </div>`;
    }
    projHtml = `<div class="desk-nav-projects">${starredChips}${activeChip}${overflowHtml}</div>`;
  }

  // 3. Section sub-tabs (PRs / Issues / Chat / Jobs) — at hub/list/detail level
  let sectionsHtml = '';
  if (repo && (inHubOrList || inDetail)) {
    const tabs = _PROJ_SECTIONS.map(s => {
      const isActive = s.section === section
        || (s.section === 'prs'      && section === 'pr')
        || (s.section === 'issues'   && section === 'issue')
        || (s.section === 'sessions' && section === 'session')
        || (s.section === 'prs'      && section === 'hub');
      return `<div class="desk-nav-section${isActive?' active':''}" onclick="navigateTo('${s.section}','${escHtml(repo)}')">${s.label}</div>`;
    }).join('');
    sectionsHtml = `<span class="desk-nav-sep" style="margin:0 .2rem">│</span><div class="desk-nav-sections">${tabs}</div>`;
  }

  // 4. Detail title
  let detailHtml = '';
  if (inDetail && _nav.title) {
    detailHtml = `<span class="desk-nav-detail-title" title="${escHtml(_nav.title)}">${escHtml(_nav.title)}</span>`;
  }

  // 5. Global tabs — shown when NOT in a project (i.e. at the Projects list level OR on a non-projects pane)
  if (inGlobal || inProjectsList) {
    const tabs = _GLOBAL_PANES.map(p => {
      // "Projects" tab is active when we're on the project list (hub, no repo) OR on the projects pane
      const isActive = inProjectsList ? p.pane === 'projects' : activePaneName === p.pane;
      return `<div class="desk-nav-section${isActive?' active':''}" onclick="_deskNavGlobal('${p.pane}')">${p.label}</div>`;
    }).join('');
    sectionsHtml = `<div class="desk-nav-sections" style="margin-left:.5rem">${tabs}</div>`;
  }

  // 6. ⋯ menu (always at far right) — includes Chat and Jobs too
  const allMenuPanes = [
    ..._GLOBAL_PANES,
    { pane: 'chat', icon: '💬', label: 'Chat' },
    { pane: 'jobs', icon: '⚙',  label: 'Jobs' },
  ];
  const menuItems = allMenuPanes.map(p => {
    const isActive = activePaneName === p.pane;
    return `<div class="desk-nav-menu-item${isActive?' active':''}" onclick="_deskNavGlobal('${p.pane}');_closeDeskNavDropdowns()">${p.icon} ${p.label}</div>`;
  }).join('');
  const menuHtml = `<div class="desk-nav-menu-btn" onclick="_toggleDeskMenu(event)" id="desk-nav-menu-btn" title="All views">
    ⋯
    <div class="desk-nav-menu-dd" id="desk-nav-menu-dd">
      <div class="desk-nav-menu-label">Views</div>
      ${menuItems}
    </div>
  </div>`;

  el.innerHTML = backHtml + projHtml + sectionsHtml + detailHtml + menuHtml;
}

function deskNavToProjects() {
  // Navigate back to the project list (no repo selected)
  navigateTo('hub', '', null, false);
  _renderDeskNav();
  _updateNavHash();
}

function deskNavSelectProject(repo) {
  _closeDeskNavDropdowns();
  if (!repo) return;
  activeProject = repo;
  const { section } = _nav;
  // If already in a list section for a different repo, stay in same section
  const targetSection = ['prs','issues','sessions','jobs'].includes(section) ? section : 'hub';
  navigateTo(targetSection, repo);
}

function _deskNavGlobal(pane) {
  _closeDeskNavDropdowns();
  _nav = { section: pane, repo: '', id: null };
  const tabEl = document.querySelector(`.main-tab[data-pane="${pane}"]`) ||
                { dataset: { pane }, classList: { add(){}, remove(){} } };
  // Manually activate pane since we may not have a real tab element anymore
  document.querySelectorAll('.pane').forEach(p => p.classList.remove('active'));
  const paneEl = document.getElementById('pane-' + pane);
  if (paneEl) paneEl.classList.add('active');
  if (pane === 'projects') { loadProjects(); }
  if (pane === 'costs')    { loadCosts(); }
  if (pane === 'jobs')     { loadJobs(); }
  if (pane === 'gateway')  { loadGateway(); }
  if (pane === 'crons')    { loadCrons(); }
  if (pane === 'triage')   { loadTriageState(); }
  if (pane === 'worktrees'){ loadWorktrees(); }
  if (pane === 'settings') { loadSettings(); }
  if (pane === 'chat')     { /* already loaded */ }
  if (isMobile()) window.scrollTo(0, 0);
  _renderDeskNav();
  _syncMobileState();
  _updateNavHash();
}

function _toggleDeskMenu(e) {
  e.stopPropagation();
  const dd = document.getElementById('desk-nav-menu-dd');
  if (dd) dd.classList.toggle('open');
}

function _toggleDeskOverflow(e) {
  e.stopPropagation();
  const dd = document.getElementById('desk-nav-overflow-dd');
  if (dd) dd.classList.toggle('open');
}

function _closeDeskNavDropdowns() {
  document.getElementById('desk-nav-menu-dd')?.classList.remove('open');
  document.getElementById('desk-nav-overflow-dd')?.classList.remove('open');
}

document.addEventListener('click', _closeDeskNavDropdowns);

// ══════════════════════════════════════════════════════════════
// ── Unified navigation — navigateTo / navigateBack ────────────
// ══════════════════════════════════════════════════════════════

// ── Desktop pane routing for project sub-sections ─────────────
// Each section has its own pane on desktop — zero shared content elements,
// zero ownership conflicts. Mobile always uses pane-projects (slide rail).
const _SECTION_PANE = {
  hub:      'projects',
  prs:      'proj-prs',
  pr:       'proj-prs',
  issues:   'proj-prs',   // issues reuse proj-prs pane on desktop (own #proj-content slot below)
  issue:    'proj-prs',
  sessions: 'proj-sessions',
  session:  'proj-sessions',
  jobs:     'proj-jobs',
};

// Content-element selectors.
// Mobile: always the slide rail screens (shared across sections — the rail position controls what's visible).
// Desktop: each section has its own pane with its own content element — no sharing.
function _listContentEl() {
  if (isMobile()) return document.getElementById('mobile-proj-content');
  const s = _nav.section;
  if (s === 'sessions' || s === 'session') return document.getElementById('proj-sessions-content');
  if (s === 'jobs')                        return document.getElementById('proj-jobs-content');
  return document.getElementById('proj-prs-content');  // prs, pr, issues, issue, hub
}
function _detailContentEl() {
  if (isMobile()) return document.getElementById('mobile-proj-detail');
  const s = _nav.section;
  if (s === 'sessions' || s === 'session') return document.getElementById('proj-sessions-content');
  if (s === 'jobs')                        return document.getElementById('proj-jobs-content');
  return document.getElementById('proj-prs-content');  // pr, issue detail share list pane on desktop
}

/**
 * Navigate to a section.
 * @param {string} section  'hub'|'prs'|'pr'|'issues'|'issue'|'sessions'|'session'|'jobs'
 * @param {string} repo     'owner/repo'
 * @param {number|string|null} id  PR number, issue number, session ID or null
 * @param {boolean} animate  Animate the slide transition (mobile)
 */
async function navigateTo(section, repo, id = null, animate = true) {
  _nav = { section, repo: repo || '', id, title: null };
  if (repo && repo !== '__all__') activeProject = repo;

  _updateNavHash();
  await _updateNavContent(animate);
  _updateNavMobileChrome();
}

/**
 * Go back one level in the navigation hierarchy.
 */
function navigateBack() {
  const { section, repo } = _nav;
  switch (section) {
    case 'pr':
    case 'issue':
    case 'session':
      // Detail → List
      navigateTo(section.endsWith('s') ? section : section + 's', repo);
      break;
    case 'prs':
    case 'issues':
    case 'sessions':
    case 'jobs':
      // List → Hub
      navigateTo('hub', repo);
      break;
    case 'hub':
      // Hub → Project list (L0)
      _selectProjectMobile('__all__');
      break;
    default:
      navigateTo('hub', repo);
  }
}

/** Hide the proj-tabs repo bar on desktop (not needed outside the PRs list). */
function _hideDeskProjTabs() {
  const el = document.getElementById('proj-tabs');
  if (el) el.style.display = 'none';
}

/** Show the proj-tabs repo bar (PRs list mode). */
function _showDeskProjTabs() {
  const el = document.getElementById('proj-tabs');
  if (el) el.style.display = '';
}

/** Reuse the mobile project-list icon helper. */
function _repoIcon(short) {
  if (short.includes('camel'))  return '🐪';
  if (short.includes('maven'))  return '🪶';
  if (short.includes('jline'))  return '📟';
  if (short.includes('scalpel'))return '⚔️';
  if (short.includes('domtrip'))return '🗺️';
  if (short.includes('pilot'))  return '🧭';
  return '📁';
}

/** Render the project list (all projects, groups) into el on desktop. */
function renderDeskProjectList(el) {
  if (!el) return;
  if (!projectsData || projectsData.length === 0) {
    el.innerHTML = '<div class="chat-empty" style="margin-top:2rem">Loading projects…</div>';
    return;
  }
  const groups = projectsData.map(p => {
    const repos = p.repos.map(repo => {
      const prs = p.prs.filter(pr => pr.repo === repo);
      const isWatched = watchedRepos.has(repo);
      const loading = !p.prs.length && p.loading > 0;
      return { repo, short: repo.split('/').pop(), count: prs.length, isWatched, loading };
    });
    return { name: p.name, repos };
  }).filter(g => g.repos.length > 0);

  el.innerHTML = `<div class="desk-proj-list">${groups.map(g => {
    const cards = g.repos.map(r => {
      const badge = r.count > 0 ? `<span class="mpc-badge">${r.count}</span>` : '';
      const watch = r.isWatched ? ' <span style="font-size:.7rem">👁</span>' : '';
      const issueStr = (_issuesData && _issuesData[r.repo]) ? `${_issuesData[r.repo].length} issue${_issuesData[r.repo].length !== 1 ? 's' : ''}` : '';
      const star = _deskStarred.has(r.repo) ? '<span class="dnp-star starred" style="font-size:.8rem">★</span>' : '';
      return `<div class="desk-proj-card" onclick="deskNavSelectProject('${escHtml(r.repo)}')">
        <div class="mpc-icon">${_repoIcon(r.short)}</div>
        <div class="mpc-body">
          <div class="mpc-name">${escHtml(r.short)}${watch} ${star}</div>
          <div class="mpc-meta">${issueStr ? escHtml(issueStr) : ''}</div>
        </div>
        ${badge}
        <span class="mpc-arrow">›</span>
      </div>`;
    }).join('');
    return `<div class="mobile-project-list-header">${escHtml(g.name)}</div>
      <div class="mobile-project-group desk-proj-group">${cards}</div>`;
  }).join('')}</div>`;
}

/** Render the project hub (tiles: PRs, Issues, Chat, Jobs) into el on desktop. */
function renderDeskProjectHub(repo, el) {
  if (!el) return;
  const short = repo.split('/').pop();
  const proj = projectsData.find(p => p.repos.includes(repo));
  const prs  = proj ? proj.prs.filter(pr => pr.repo === repo) : [];
  const prOpen = prs.length;
  const issueCount    = _getIssueTotal(repo) ?? '…';
  const sessionCount  = sessions.filter(s => s.repo === repo || (s.context && s.context.repo === repo)).length;
  const jobCount      = _jobsAll.filter(j => j.repo === repo || (j.context && j.context.repo === repo)).length;
  const isStarred     = _deskStarred.has(repo);

  if (!_issuesData || _issuesData[repo] == null) _fetchIssueCountForHub(repo);

  function tile(icon, label, count, hasBadge, action) {
    const badge = hasBadge && count > 0
      ? `<span class="mph-tile-badge">${count}</span>`
      : `<span class="mph-tile-count">${count}</span>`;
    return `<div class="mph-tile" onclick="${action}">
      <div class="mph-tile-icon">${icon}</div>
      <span class="mph-tile-label">${label}</span>
      ${badge}
      <span class="mph-tile-arrow">›</span>
    </div>`;
  }

  el.innerHTML = `<div class="desk-proj-hub">
    <div class="desk-hub-header">
      <div class="desk-hub-icon">${_repoIcon(short)}</div>
      <div class="desk-hub-info">
        <div class="desk-hub-name">${escHtml(short)}</div>
        <div class="desk-hub-full">${escHtml(repo)}</div>
      </div>
      <button class="desk-hub-star${isStarred ? ' starred' : ''}"
              onclick="_toggleDeskStar('${escHtml(repo)}',event);navigateTo('hub','${escHtml(repo)}')"
              title="${isStarred ? 'Unstar' : 'Star'}">
        ${isStarred ? '★' : '☆'}
      </button>
    </div>
    <div class="mph-group" style="max-width:420px">
      ${tile('📋', 'Pull Requests', prOpen, true, `navigateTo('prs','${escHtml(repo)}')`)}
      ${tile('🐛', 'Issues', issueCount, true, `navigateTo('issues','${escHtml(repo)}')`)}
      ${tile('💬', 'Chat', sessionCount, false, `navigateTo('sessions','${escHtml(repo)}')`)}
      ${tile('⚙', 'Jobs', jobCount, false, `navigateTo('jobs','${escHtml(repo)}')`)}
    </div>
  </div>`;
}

/** Dispatch navigation to the right renderer and mobile slide level. */
async function _updateNavContent(animate = true) {
  const { section, repo, id } = _nav;

  // Ensure the projects pane is active for all project sections
  _ensureProjectsPane(true);

  // Update desktop contextual nav
  if (!isMobile()) _renderDeskNav();

  if (isMobile()) {
    const level = _NAV_LEVEL[section] ?? 2;
    _slideTo(level, animate);
  }

  switch (section) {
    case 'hub':
      if (isMobile()) {
        renderMobileProjectHub(repo);
      } else {
        // Desktop: show project list (no repo) or project hub (with repo)
        // Hub uses pane-projects with #proj-content (not a sub-pane).
        _hideDeskProjTabs();
        const contentEl = document.getElementById('proj-content');
        if (contentEl) {
          contentEl.style.display = '';
          if (repo) {
            renderDeskProjectHub(repo, contentEl);
          } else {
            renderDeskProjectList(contentEl);
          }
        }
      }
      break;

    case 'prs': {
      if (!isMobile()) _showDeskProjTabs();
      renderProjectTabs();
      const listEl = _listContentEl();
      if (listEl) listEl.innerHTML = '';
      renderProjectPRs();
      break;
    }

    case 'pr': {
      _dismissTooltips();
      const detEl = _detailContentEl();
      if (detEl) detEl.innerHTML = `<div class="chat-empty">Loading PR…</div>`;
      setMobileTitle(`#${id}`, true, repo);
      const pr = await api(`/pr/${repo}/${id}`);
      if (pr.error) {
        window.open(`https://github.com/${repo}/issues/${id}`, '_blank');
        navigateTo('prs', repo);
        return;
      }
      if (detEl) detEl.innerHTML = renderPRView(pr);
      if (pr.title) { _nav.title = pr.title; setMobileTitle(pr.title, true, repo); if (!isMobile()) _renderDeskNav(); }
      if (!isMobile() && pr.title) {
        // Desktop: inject a back button at the top of proj-content
        const backBar = `<div class="proj-detail-back-bar">
          <button onclick="navigateTo('prs','${escHtml(repo)}')" class="proj-back-btn">← PRs</button>
          <span class="proj-detail-back-title">${escHtml(pr.title)}</span>
        </div>`;
        if (detEl) detEl.innerHTML = backBar + detEl.innerHTML;
      }
      break;
    }

    case 'issues': {
      if (!isMobile()) _hideDeskProjTabs(); else renderProjectTabs();
      _issuesRepo = repo;
      const listEl = _listContentEl();
      if (!isMobile()) {
        // Desktop: render issue list directly into proj-content
        if (listEl) listEl.innerHTML = '<div class="chat-empty">Loading issues…</div>';
        if (!_issuesPaneInited) {
          await initIssuesPane();
          // initIssuesPane writes into #issues-content (standalone pane); re-render into proj-content
          _renderIssuesInto(listEl);
        } else {
          if (!_issuesData[repo]) { await loadIssues(); _renderIssuesInto(listEl); }
          else { _renderIssuesInto(listEl); }
        }
      } else {
        await _mobileRenderIssueList();
      }
      break;
    }

    case 'issue': {
      _dismissTooltips();
      const detEl = _detailContentEl();
      if (detEl) detEl.innerHTML = '<div class="chat-empty">Loading…</div>';
      setMobileTitle(`#${id}`, true, repo);
      try {
        const data = await api(`/issues/detail?repo=${encodeURIComponent(repo)}&number=${id}`);
        const html = `<div class="issue-detail-body">${renderIssueDetailContent(data)}</div>`;
        if (data.title) { _nav.title = data.title; setMobileTitle(data.title, true, repo); if (!isMobile()) _renderDeskNav(); }
        if (!isMobile()) {
          const backBar = `<div class="proj-detail-back-bar">
            <button onclick="navigateTo('issues','${escHtml(repo)}')" class="proj-back-btn">← Issues</button>
            <span class="proj-detail-back-title">${data.title ? escHtml(data.title) : `#${id}`}</span>
          </div>`;
          if (detEl) detEl.innerHTML = backBar + html;
        } else {
          if (detEl) detEl.innerHTML = html;
        }
      } catch(e) {
        if (detEl) detEl.innerHTML = `<div class="chat-empty" style="color:var(--red)">Error: ${escHtml(String(e))}</div>`;
      }
      break;
    }

    case 'sessions': {
      if (!isMobile()) _hideDeskProjTabs(); else renderProjectTabs();
      const listEl = _listContentEl();
      if (listEl) {
        const repoSessions = sessions.filter(s => s.repo === repo || (s.context && s.context.repo === repo));
        const backBar = !isMobile() ? `<div class="proj-detail-back-bar">
          <button onclick="navigateTo('hub','${escHtml(repo)}')" class="proj-back-btn">← ${escHtml(repo.split('/').pop())}</button>
          <span class="proj-detail-back-title">Sessions</span>
        </div>` : '';
        if (!repoSessions.length) {
          listEl.innerHTML = backBar + '<div class="chat-empty">No sessions for this repo.</div>';
        } else {
          listEl.innerHTML = backBar + repoSessions.map(s => _renderSessionCard(s, repo)).join('');
        }
      }
      break;
    }

    case 'session': {
      // Render the session detail inside the slide rail (L3 mobile / proj-content desktop)
      _hideDeskProjTabs();
      const detEl = _detailContentEl();
      if (detEl) detEl.innerHTML = '<div class="chat-empty">Loading session…</div>';
      setMobileTitle('Session', true, repo);
      await _renderSessionDetail(id, repo);
      break;
    }

    case 'jobs': {
      if (!isMobile()) _hideDeskProjTabs(); else renderProjectTabs();
      const listEl = _listContentEl();
      if (listEl) listEl.innerHTML = '<div class="chat-empty">Loading jobs…</div>';
      // Ensure jobs are loaded (they may not be if we came directly via hash)
      if (!_jobsAll.length) await loadJobs();
      if (listEl) {
        const repoJobs = _jobsAll.filter(j => j.repo === repo || (j.context && j.context.repo === repo));
        const backBar = !isMobile() ? `<div class="proj-detail-back-bar">
          <button onclick="navigateTo('hub','${escHtml(repo)}')" class="proj-back-btn">← ${escHtml(repo.split('/').pop())}</button>
          <span class="proj-detail-back-title">Jobs</span>
        </div>` : '';
        if (!repoJobs.length) {
          listEl.innerHTML = backBar + '<div class="chat-empty">No jobs for this repo.</div>';
        } else {
          listEl.innerHTML = backBar + `<table class="jobs-table"><thead><tr>
            <th>#</th><th>Type</th><th>Status</th><th>Created</th><th>Session</th>
          </tr></thead><tbody>${repoJobs.map(j => {
            const sessLink = j.session_id
              ? `<a href="#${encodeURIComponent(repo)}/sessions/${j.session_id}" onclick="navigateTo('session','${escHtml(repo)}','${j.session_id}');return false" style="font-size:.72rem">${j.session_id.slice(0,8)}</a>`
              : '—';
            return `<tr>
              <td>${j.id}</td><td>${escHtml(j.type||'')}</td>
              <td><span class="status-dot ${j.status}"></span>${escHtml(j.status||'')}</td>
              <td style="font-size:.72rem;color:var(--fg3)">${formatAge(j.created_at)}</td>
              <td>${sessLink}</td>
            </tr>`;
          }).join('')}</tbody></table>`;
        }
      }
      break;
    }
  }
}

/**
 * Render a session's transcript + meta inside the in-project slide rail (L3 on mobile,
 * #proj-content on desktop). Does NOT switch to the chat pane.
 */
async function _renderSessionDetail(id, repo) {
  const detEl = _detailContentEl();
  if (!detEl) return;

  let s;
  try {
    s = await api(`/sessions/${id}`);
  } catch(e) {
    if (detEl) detEl.innerHTML = `<div class="chat-empty" style="color:var(--red)">Error: ${escHtml(String(e))}</div>`;
    return;
  }

  // Update title
  const title = (s.original_prompt || s.prompt || '').slice(0, 60) || 'Session';
  _nav.title = title;
  setMobileTitle(title, true, repo);
  if (!isMobile()) _renderDeskNav();

  // Build HTML
  const modelShort = (s.model || '?').replace('claude-','').replace('[1m]',' 1M');
  const cost = s.cost_usd > 0 ? `$${s.cost_usd.toFixed(3)}` : '';
  const elapsed = s.started_at ? formatDuration((s.finished_at || Date.now()/1000) - s.started_at) : '';
  const isAuto = !!s.job_id;
  const modeBadge = isAuto
    ? '<span style="font-size:.65rem;padding:1px 5px;border-radius:3px;background:#33415533;color:var(--fg3)">auto</span>'
    : '<span style="font-size:.65rem;padding:1px 5px;border-radius:3px;background:#05966933;color:var(--green)">interactive</span>';

  const metaBar = `<div class="chat-session-bar" style="flex-wrap:wrap;gap:.35rem;padding:.5rem 1rem;border-bottom:1px solid var(--bg3);font-size:.75rem;display:flex;align-items:center">
    <span class="status-dot ${s.status}"></span>
    <span style="font-weight:600">${s.status}</span>
    <span class="type-badge ${s.type||''}">${escHtml(s.type||'manual')}</span>
    ${modeBadge}
    ${s.pr ? `<a href="#${escHtml(repo)}/prs/${s.pr}" onclick="navigateTo('pr','${escHtml(repo)}',${s.pr});return false" style="color:var(--accent)">#${s.pr}</a>` : ''}
    <span style="color:var(--fg3)">model:</span> <strong>${modelShort}</strong>
    ${s.turns ? `<span style="color:var(--fg3)">turns:</span> <strong>${s.turns}</strong>` : ''}
    ${cost ? `<span style="color:var(--fg3)">cost:</span> <strong style="color:var(--accent)">${cost}</strong>` : ''}
    ${elapsed ? `<span style="color:var(--fg3)">${elapsed}</span>` : ''}
    <a href="#chat/${s.id}" onclick="selectSession('${s.id}');_deskNavGlobal('chat');return false" style="margin-left:auto;font-size:.72rem;color:var(--accent)">Open in Chat ↗</a>
  </div>`;

  let headerHtml = '';
  if (s.system_prompt) {
    headerHtml += `<div class="tool-call" style="margin:.5rem 1rem">
      <div class="tool-header" onclick="this.nextElementSibling.classList.toggle('open')" style="color:var(--fg3)">
        <span class="icon">⚙</span> System prompt <span style="font-weight:400;color:var(--fg3)">(click to expand)</span>
      </div>
      <div class="tool-body"><pre style="white-space:pre-wrap">${escHtml(s.system_prompt)}</pre></div>
    </div>`;
  }
  if (s.prompt) {
    headerHtml += `<div class="msg user" style="padding:0 1rem"><div class="bubble gfm-content">${renderGFM(s.prompt, s.repo || repo)}</div>
      <span class="msg-time">${s.started_at ? formatTime(s.started_at) : ''}</span></div>`;
  }

  let transcriptHtml = '';
  if (!s.transcript?.length) {
    transcriptHtml = '<div class="chat-empty">Session starting…</div>';
  } else {
    // Temporarily set currentSession for renderEvent (it reads currentSession.repo for GFM links)
    const prevSession = currentSession;
    currentSession = s;
    transcriptHtml = s.transcript.map(t => {
      try { return renderEvent(JSON.parse(t.data), t.ts); } catch(e) { return ''; }
    }).filter(Boolean).join('');
    currentSession = prevSession;
  }

  const backBar = !isMobile() ? `<div class="proj-detail-back-bar">
    <button onclick="navigateTo('sessions','${escHtml(repo)}')" class="proj-back-btn">← Sessions</button>
    <span class="proj-detail-back-title">${escHtml(title)}</span>
  </div>` : '';

  detEl.innerHTML = backBar + metaBar +
    `<div class="session-detail-transcript">${headerHtml}${transcriptHtml}</div>`;
}

/** Minimal session card for the in-project sessions list. */
function _renderSessionCard(s, repo) {
  const age = formatAge(s.updated_at || s.created_at);
  const dot = `<span class="status-dot ${s.status}"></span>`;
  return `<div class="pr-card" onclick="navigateTo('session','${escHtml(repo)}','${s.id}')" style="cursor:pointer">
    <div class="pr-card-header">
      ${dot}<span class="type-badge ${escHtml(s.type||'')}">${escHtml(s.type||'manual')}</span>
      <span style="margin-left:auto;font-size:.72rem;color:var(--fg3)">${age}</span>
    </div>
    <div style="font-size:.8rem;padding:.25rem 0">${escHtml((s.prompt||'').slice(0,120))}</div>
  </div>`;
}

/** Render filtered issues into an arbitrary element (desktop issues-in-proj-content). */
function _renderIssuesInto(el) {
  if (!el) return;
  const st = _getItemsState(_issuesRepo, 'issue');
  const issues = st.items;
  if (!issues.length) { el.innerHTML = '<div class="chat-empty">No issues found.</div>'; return; }
  el.innerHTML = issues.map(i => renderIssueCard(i)).join('');
  if (st.has_more) {
    const state = document.getElementById('issues-state-filter')?.value || 'OPEN';
    _makeInfiniteScrollSentinel(el, el, async () => {
      await loadItemsPage(_issuesRepo, 'issue', { append: true, state });
      _renderIssuesInto(el);
    });
  }
}

// --- PredicateEngine — shared filtering primitives ───────────────────────────
//
// A predicate describes a condition on a context dict:
//   { field: 'author', op: 'eq',       value: 'gnodet' }
//   { field: 'labels', op: 'contains', value: 'port/main' }
//   { field: 'base_branch', op: 'matches', value: 'camel-4\\..*' }
//   { field: 'ci',    op: 'in',        value: ['failure', 'pending'] }
//   { field: 'files', op: 'any_matches', value: '.*\\.md' }
//   { op: 'and', predicates: [...] }
//   { op: 'or',  predicates: [...] }
//   { op: 'not', predicate:  {...} }
//
// evaluate(predicate, ctx) → bool
// toColFilter(predicate)   → { tableId, col, vals } | null   (UI integration)

const PredicateEngine = (() => {
  function _getField(ctx, field) {
    // Support dot notation: 'checks.conclusion'
    return field.split('.').reduce((o, k) => (o == null ? undefined : o[k]), ctx);
  }

  function evaluate(pred, ctx) {
    if (!pred) return true;
    const { op, field, value, predicates, predicate } = pred;

    // Logical combinators
    if (op === 'and') return (predicates || []).every(p => evaluate(p, ctx));
    if (op === 'or')  return (predicates || []).some(p => evaluate(p, ctx));
    if (op === 'not') return !evaluate(predicate, ctx);

    // Leaf predicates
    const actual = _getField(ctx, field);
    switch (op) {
      case 'eq':
        return String(actual ?? '') === String(value ?? '');
      case 'ne':
        return String(actual ?? '') !== String(value ?? '');
      case 'in': {
        const arr = Array.isArray(value) ? value : [value];
        return arr.map(String).includes(String(actual ?? ''));
      }
      case 'not_in': {
        const arr = Array.isArray(value) ? value : [value];
        return !arr.map(String).includes(String(actual ?? ''));
      }
      case 'contains': {
        // actual is an array: check if any element matches value
        const list = Array.isArray(actual) ? actual : (actual != null ? [actual] : []);
        return list.some(v => String(v) === String(value));
      }
      case 'matches': {
        // regex match
        try { return new RegExp(value).test(String(actual ?? '')); } catch { return false; }
      }
      case 'any_matches': {
        // any element of an array field matches regex
        const list = Array.isArray(actual) ? actual : (actual != null ? [actual] : []);
        try {
          const re = new RegExp(value);
          return list.some(v => re.test(String(v)));
        } catch { return false; }
      }
      case 'gt':  return Number(actual) >  Number(value);
      case 'gte': return Number(actual) >= Number(value);
      case 'lt':  return Number(actual) <  Number(value);
      case 'lte': return Number(actual) <= Number(value);
      case 'exists': return actual != null && actual !== '';
      case 'missing': return actual == null || actual === '';
      default: return false;
    }
  }

  /**
   * Convert a list of leaf predicates to the _colFilters format used by the UI tables.
   * Returns a patch object: { [fKey]: Set<string> } to be merged into _colFilters.
   * Only 'eq' and 'in' on simple fields are supported (others return null entry).
   */
  function toColFilters(predicates, tableId) {
    const patch = {};
    for (const pred of predicates) {
      const { op, field, value } = pred;
      if (!field || !op) continue;
      const fKey = `${tableId}.${field}`;
      if (op === 'eq') {
        patch[fKey] = new Set([String(value)]);
      } else if (op === 'in') {
        const arr = Array.isArray(value) ? value : [value];
        patch[fKey] = new Set(arr.map(String));
      }
    }
    return patch;
  }

  /**
   * Build a PR context dict from a PR object (for dispatch rule evaluation).
   * Maps PR fields to the predicate namespace.
   */
  function prContext(pr) {
    return {
      repo:        pr.repo || '',
      author:      pr.author || '',
      base_branch: pr.base_ref || pr.base_branch || '',
      head_branch: pr.head_ref || pr.head_branch || '',
      title:       pr.title || '',
      labels:      (pr.labels || []).map(l => l.name || l),
      ci:          pr.ci || 'none',
      state:       pr.state || 'open',
      draft:       pr.draft || false,
      number:      pr.number || 0,
      files:       pr.files || [],
    };
  }

  /**
   * Filter a list of PRs by a predicate. Convenience wrapper.
   */
  function filterPRs(prs, pred) {
    if (!pred) return prs;
    return prs.filter(pr => evaluate(pred, prContext(pr)));
  }

  return { evaluate, toColFilters, prContext, filterPRs };
})();

// --- Filter URL serialization ---

/** Table IDs that serialize their filters+sort+search to the hash. */
const _FILTER_URL_TABLES = {
  'prs':      { tableId: 'pr-table',  searchId: 'pf-search' },
  'issues':   { tableId: 'issues-table', searchId: 'issues-search' },
  'jobs':     { tableId: 'jobs',      searchId: null },
  'sessions': { tableId: 'sessions',  searchId: null },
};

/** Serialize active filters/sort/search for the current nav section to a query string. */
function _serializeFilterQS() {
  const cfg = _FILTER_URL_TABLES[_nav.section];
  if (!cfg) return '';
  const { tableId, searchId } = cfg;
  const parts = [];

  // Column filters: f=Col1:val1|val2,Col2:val3
  const fParts = [];
  for (const [fKey, vals] of Object.entries(_colFilters)) {
    if (!fKey.startsWith(tableId + '.') || !vals || vals.size === 0) continue;
    const col = fKey.slice(tableId.length + 1);
    fParts.push(`${encodeURIComponent(col)}:${[...vals].map(v => encodeURIComponent(v)).join('|')}`);
  }
  if (fParts.length) parts.push('f=' + fParts.join(','));

  // Sort: s=Col:dir
  if (_colSort.key && _colSort.key.startsWith(tableId + '.')) {
    const col = _colSort.key.slice(tableId.length + 1);
    parts.push(`s=${encodeURIComponent(col)}:${_colSort.dir}`);
  }

  // Search text
  if (searchId) {
    const q = document.getElementById(searchId)?.value?.trim();
    if (q) parts.push('q=' + encodeURIComponent(q));
  }

  return parts.length ? '?' + parts.join('&') : '';
}

/** Restore filters/sort/search from query string (call after navigateTo sets the pane). */
function _restoreFilterQS(qs) {
  if (!qs) return;
  const cfg = _FILTER_URL_TABLES[_nav.section];
  if (!cfg) return;
  const { tableId, searchId } = cfg;

  // Clear existing filters for this table
  for (const k of Object.keys(_colFilters)) {
    if (k.startsWith(tableId + '.')) delete _colFilters[k];
  }
  if (_colSort.key && _colSort.key.startsWith(tableId + '.')) _colSort = { key: '', dir: '' };

  const params = new URLSearchParams(qs);

  // Restore column filters
  const fStr = params.get('f');
  if (fStr) {
    for (const part of fStr.split(',')) {
      const colon = part.indexOf(':');
      if (colon < 0) continue;
      const col = decodeURIComponent(part.slice(0, colon));
      const vals = part.slice(colon + 1).split('|').map(v => decodeURIComponent(v));
      const fKey = `${tableId}.${col}`;
      _colFilters[fKey] = new Set(vals);
    }
  }

  // Restore sort
  const sStr = params.get('s');
  if (sStr) {
    const colon = sStr.indexOf(':');
    if (colon > 0) {
      const col = decodeURIComponent(sStr.slice(0, colon));
      const dir = sStr.slice(colon + 1);
      _colSort = { key: `${tableId}.${col}`, dir: dir === 'desc' ? 'desc' : 'asc' };
    }
  }

  // Restore search text
  if (searchId) {
    const q = params.get('q');
    if (q) {
      const inp = document.getElementById(searchId);
      if (inp) {
        inp.value = decodeURIComponent(q);
        // Show the search bar if it was hidden
        if (searchId === 'pf-search') {
          document.querySelector('.proj-filters')?.classList.add('pf-search-open');
        }
      }
    }
  }
}

/** Push filter state into the hash whenever filters change — called by _colFilterCallbacks. */
function _pushFilterHash() {
  // Recompute the full hash including filter QS
  _updateNavHash();
}

/** Update the URL hash from _nav state. */
function _updateNavHash() {
  const { section, repo, id } = _nav;
  let hash;
  if (!repo) {
    hash = section === 'prs' ? '' : section;
  } else {
    switch (section) {
      case 'hub':      hash = repo; break;
      case 'prs':      hash = `${repo}/prs`; break;
      case 'pr':       hash = `${repo}/prs/${id}`; break;
      case 'issues':   hash = `${repo}/issues`; break;
      case 'issue':    hash = `${repo}/issues/${id}`; break;
      case 'sessions': hash = `${repo}/sessions`; break;
      case 'session':  hash = `${repo}/sessions/${id}`; break;
      case 'jobs':     hash = `${repo}/jobs`; break;
      default:         hash = repo;
    }
  }
  // Append filter query string for list views
  const qs = _serializeFilterQS();
  hash = hash + qs;
  if (hash === _lastHash) return;
  _lastHash = hash;
  history.pushState(null, '', hash ? '#' + hash : location.pathname);
}

/** Update topbar title, back button, bottom tabs from _nav. */
function _updateNavMobileChrome() {
  if (!isMobile()) return;
  const { section, repo, id } = _nav;
  const short = repo ? repo.split('/').pop() : '';

  // Detect current active pane for non-project panes
  const activePaneName = document.querySelector('.pane.active')?.id?.replace('pane-', '') || '';

  // Global pane labels (not project-section based)
  const GLOBAL_PANE_LABELS = {
    chat:      'Chat',
    jobs:      'Jobs',
    gateway:   'Gateway',
    crons:     'Crons',
    triage:    'Triage',
    costs:     'Costs',
    worktrees: 'Worktrees',
    settings:  'Settings',
  };

  // If we're on a global pane (not inside the projects slide rail), update title accordingly
  if (activePaneName && GLOBAL_PANE_LABELS[activePaneName]) {
    // Settings: show sub-tab name in title + back button (back → Projects)
    if (activePaneName === 'settings' && typeof activeSettingsTab !== 'undefined') {
      const STAB_LABELS = { general:'General', projects:'Projects', actions:'Actions',
                            listeners:'Listeners', prompts:'Prompts', rules:'Rules', files:'Files & Skills' };
      setMobileTitle('Settings · ' + (STAB_LABELS[activeSettingsTab] || activeSettingsTab), true);
    } else {
      // All other global panes get a back button that returns to Projects
      setMobileTitle(GLOBAL_PANE_LABELS[activePaneName], true);
    }
    document.body.classList.remove('mobile-bottom-tabs-active');
    return;
  }

  switch (section) {
    case 'hub':
      setMobileTitle(short || 'Projects', true);
      break;
    case 'prs':
      if (!repo) {
        setMobileTitle('Projects', false);
      } else {
        setMobileTitle(short + ' · PRs', true);
        _syncMobileFilterBar();
      }
      break;
    case 'pr':
      setMobileTitle(_nav.title || `#${id}`, true, repo);
      break;
    case 'issues':
      setMobileTitle(short + ' · Issues', true, repo);
      _syncMobileFilterBar();
      break;
    case 'issue':
      setMobileTitle(_nav.title || `#${id}`, true, repo);
      break;
    case 'sessions':
      setMobileTitle(short + ' · Sessions', true);
      break;
    case 'session':
      setMobileTitle('Session', true, repo);
      break;
    case 'jobs':
      setMobileTitle(short + ' · Jobs', true);
      break;
  }

  // Bottom tabs: show at L2 (list level) for prs/issues/sessions
  const showBottomTabs = ['prs','issues','sessions'].includes(section) && !!repo;
  document.body.classList.toggle('mobile-bottom-tabs-active', showBottomTabs);
}

// ══════════════════════════════════════════════════════════════

function switchMainTab(el, skipHash) {
  // Dismiss any open tooltips immediately on page change
  _dismissTooltips();

  document.querySelectorAll('.main-tab').forEach(t => t.classList.remove('active'));
  document.querySelectorAll('.pane').forEach(p => p.classList.remove('active'));
  el.classList.add('active');
  const pane = el.dataset.pane;
  document.getElementById('pane-' + pane).classList.add('active');
  // Update mobile nav label + active item (legacy compatibility)
  const label = document.getElementById('main-tab-mobile-label');
  if (label) label.textContent = el.textContent.trim();
  document.querySelectorAll('.main-tab-mobile-item').forEach(i => {
    i.classList.toggle('active', i.dataset.pane === pane);
  });
  document.getElementById('main-tab-mobile-dropdown')?.classList.remove('open');
  if (pane === 'projects') loadProjects();
  // 'issues' pane is now unified into the projects pane — redirect to navigateTo
  if (pane === 'issues') {
    // Switch back to projects pane and navigate to issues for the active project
    const projectsTab = document.querySelector('.main-tab[data-pane="projects"]');
    if (projectsTab) {
      document.querySelectorAll('.main-tab').forEach(t => t.classList.remove('active'));
      document.querySelectorAll('.pane').forEach(p => p.classList.remove('active'));
      projectsTab.classList.add('active');
      document.getElementById('pane-projects').classList.add('active');
    }
    const repo = activeProject && activeProject !== '__all__' ? activeProject : (_issuesRepo || '');
    if (repo) navigateTo('issues', repo, null, false);
    else loadProjects();
    return;
  }
  if (pane === 'costs') loadCosts();
  if (pane === 'jobs') loadJobs();
  if (pane === 'gateway') loadGateway();
  if (pane === 'crons') loadCrons();
  if (pane === 'triage') loadTriageState();
  if (pane === 'worktrees') loadWorktrees();
  if (pane === 'settings') loadSettings();
  // Reset scroll to top on the activated pane
  const paneEl = document.getElementById('pane-' + pane);
  if (paneEl) paneEl.scrollTop = 0;
  // On mobile, also reset body scroll (non-slide panes scroll via body)
  if (isMobile()) window.scrollTo(0, 0);
  // Update desktop contextual nav
  if (!isMobile()) _renderDeskNav();
  // Sync mobile UI (topbar title, bottom-tabs, project-list mode)
  _syncMobileState();
  if (!skipHash) updateHash();
}

let _lastHash = '';

// updateHash: legacy shim — now derives hash from _nav via _updateNavHash.
// Kept for call sites in non-project panes (chat, jobs, etc.) that still set hash directly.
function updateHash() {
  // Detect active pane from the DOM (pane.active) since .main-tab may not exist anymore
  const activePaneEl = document.querySelector('.pane.active');
  const tab = activePaneEl?.id?.replace('pane-', '') || _nav.section || 'projects';

  // Project pane: delegate to _updateNavHash which reads _nav
  if (tab === 'projects') {
    _updateNavHash();
    return;
  }

  // Non-project panes: build hash directly (unchanged logic)
  let hash;
  if (tab === 'chat') {
    if (currentSession) {
      hash = `chat/${currentSession.id}`;
    } else if (activeProject && activeProject !== '__all__') {
      hash = `${activeProject}/sessions`;
    } else {
      hash = 'chat';
    }
  } else if (tab === 'jobs') {
    hash = activeProject && activeProject !== '__all__' ? `${activeProject}/jobs` : 'jobs';
  } else if (tab === 'issues') {
    // issues pane is now inside proj-content; keep old hash for backward compat
    if (_issuesRepo) hash = `${_issuesRepo}/issues`;
    else hash = 'issues';
  } else {
    hash = tab;
  }
  if (hash === _lastHash) return;
  _lastHash = hash;
  history.pushState(null, '', hash ? '#' + hash : location.pathname);
}

// Detect if a string looks like owner/repo (two segments, both non-numeric, no leading keywords)
const _TOP_LEVEL_KEYS = new Set(['chat','issues','jobs','gateway','crons','triage','costs','worktrees','settings']);
function _isRepoPath(parts) {
  return parts.length >= 2
    && !_TOP_LEVEL_KEYS.has(parts[0])
    && !/^\d+$/.test(parts[0])
    && !/^\d+$/.test(parts[1]);
}

function restoreFromHash() {
  const rawHash = location.hash;
  if (!rawHash || rawHash === '#') {
    _navigateToProjectList();
    return;
  }
  const hash = rawHash.slice(1);
  if (hash === _lastHash) return;
  _lastHash = hash;

  // Split path from filter query string: #apache/camel/prs?f=Author:gnodet
  const qIdx = hash.indexOf('?');
  const path = qIdx >= 0 ? hash.slice(0, qIdx) : hash;
  const qs   = qIdx >= 0 ? hash.slice(qIdx + 1) : '';

  const parts = path.split('/');

  // #owner/repo[/section[/N]]
  if (_isRepoPath(parts)) {
    const repo = `${parts[0]}/${parts[1]}`;
    const section = parts[2]; // 'prs' | 'issues' | 'sessions' | 'jobs' | undefined
    const rawId = parts[3];
    const id = rawId ? (isNaN(rawId) ? rawId : parseInt(rawId, 10)) : null;

    activeProject = repo;

    if (section === 'prs' && id) {
      navigateTo('pr', repo, id, false);
    } else if (section === 'prs') {
      navigateTo('prs', repo, null, false);
      if (qs) _restoreFilterQS(qs);
    } else if (section === 'issues' && id) {
      navigateTo('issue', repo, id, false);
    } else if (section === 'issues') {
      navigateTo('issues', repo, null, false);
      if (qs) _restoreFilterQS(qs);
    } else if (section === 'sessions' && id) {
      navigateTo('session', repo, id, false);
    } else if (section === 'sessions') {
      navigateTo('sessions', repo, null, false);
      if (qs) _restoreFilterQS(qs);
    } else if (section === 'jobs') {
      navigateTo('jobs', repo, null, false);
      if (qs) _restoreFilterQS(qs);
    } else {
      // #owner/repo — project hub
      navigateTo('hub', repo, null, false);
    }
    return;
  }

  // Top-level panes: #chat[/SESSION_ID], #issues, #jobs, #gateway, …
  if (parts[0] === 'chat') {
    _deskNavGlobal('chat');
    if (parts[1]) selectSession(parts[1]);
    return;
  }
  // #settings[/TAB]
  if (parts[0] === 'settings') {
    _deskNavGlobal('settings');
    if (parts[1]) switchSettingsTab(parts[1]);
    return;
  }
  // #issues top-level hash: redirect to issues for the active project (unified into projects pane)
  if (parts[0] === 'issues') {
    const repo = activeProject && activeProject !== '__all__' ? activeProject : (_issuesRepo || '');
    if (repo) { navigateTo('issues', repo, null, false); return; }
    _ensureProjectsPane(true);
    return;
  }
  // Global jobs pane with filters
  if (parts[0] === 'jobs') {
    _deskNavGlobal('jobs');
    if (qs) { _nav.section = 'jobs'; _restoreFilterQS(qs); }
    return;
  }
  // Other known global panes
  const knownPanes = ['gateway','crons','triage','costs','worktrees','settings','projects'];
  if (knownPanes.includes(parts[0])) {
    _deskNavGlobal(parts[0]);
    return;
  }
}

function _navigateToProjectList() {
  _ensureProjectsPane(true);
  if (!isMobile()) {
    // Desktop: show project list (hub without repo)
    navigateTo('hub', '', null, false);
  } else {
    _selectProjectMobile('__all__');
  }
}

function _ensureProjectsPane(skipHash) {
  // Mobile: always keep pane-projects active (the slide rail lives there).
  // Desktop: activate the pane that owns this section — each section has its own pane,
  // so there is never any shared content element between concurrent renders.
  const targetId = isMobile() ? 'projects' : (_SECTION_PANE[_nav.section] || 'projects');
  const activePaneEl = document.querySelector('.pane.active');
  if (activePaneEl?.id !== 'pane-' + targetId) {
    document.querySelectorAll('.pane').forEach(p => p.classList.remove('active'));
    document.getElementById('pane-' + targetId)?.classList.add('active');
    if (!skipHash) updateHash();
  }
}

window.addEventListener('hashchange', restoreFromHash);
// popstate fires when the user navigates with the browser back/forward buttons;
// pushState does NOT trigger hashchange, so we need this separately.
window.addEventListener('popstate', restoreFromHash);

// --- Helpers ---
function escHtml(s) { const d = document.createElement('div'); d.textContent = s; return d.innerHTML; }
function formatAge(ts) {
  if (!ts) return '—';
  const s = Math.floor(Date.now()/1000 - ts);
  if (s < 0) return 'just now';
  if (s < 60) return s + 's ago';
  if (s < 3600) return Math.floor(s/60) + 'm ago';
  if (s < 86400) return Math.floor(s/3600) + 'h ago';
  return Math.floor(s/86400) + 'd ago';
}

// --- Shared helper: deduplicate review states per author ---
function getReviewStates(pr) {
  const states = {};
  const decisive = new Set(['APPROVED','CHANGES_REQUESTED','DISMISSED']);
  (pr.reviews||[]).forEach(r => {
    if (r.author) {
      if (decisive.has(r.state) || !decisive.has(states[r.author])) states[r.author] = r.state;
    }
  });
  return states;
}

// --- Shared helper: position tooltip above or below an anchor ---
function positionTooltip(tooltipEl, anchorRect) {
  const tt = tooltipEl.getBoundingClientRect();
  let top = anchorRect.top - tt.height - 8;
  if (top < 4) top = anchorRect.bottom + 8;
  let left = anchorRect.left + anchorRect.width / 2 - tt.width / 2;
  left = Math.max(4, Math.min(left, window.innerWidth - tt.width - 4));
  tooltipEl.style.top = top + 'px';
  tooltipEl.style.left = left + 'px';
}

// --- Shared helper: render pending job cards for a PR ---
function renderPendingJobs(pjobs) {
  if (!pjobs || !pjobs.length) return '';
  return pjobs.map(j =>
    `<div class="pr-session" style="border-left:2px solid var(--accent);padding-left:.5rem;margin:.3rem 0">
      <span class="type-badge ${j.type}">${j.type}</span>
      <a href="#jobs" onclick="switchMainTab(document.querySelector('[data-pane=jobs]'));return false" style="color:var(--fg2);font-size:.72rem">#${j.id}</a>
      <span style="color:var(--fg3)">${j.signal||''}</span>
      <span class="status-dot ${j.status}"></span> ${j.status}
      ${j.session_id ? `<a href="#chat/${j.session_id}" onclick="selectSession('${j.session_id}');switchMainTab(document.querySelector('[data-pane=chat]'));return false" style="font-size:.72rem">session ${j.session_id.slice(0,8)}</a>` : ''}
      <button onclick="cancelJob(${j.id})" style="margin-left:auto;padding:1px 8px;font-size:.7rem;border:1px solid var(--red);color:var(--red);background:transparent;border-radius:3px;cursor:pointer">Cancel</button>
    </div>`
  ).join('');
}

// --- Shared helper: render PR action buttons ---
function renderPRActions(pr, dis) {
  const repo = pr.repo || '';
  const babysitting = activeBabysits.has(`${repo}#${pr.number}`);
  const ciClass = pr.ci || 'none';
  const threads = (pr.unresolved_threads||[]).length;
  return `
    <button class="primary" ${dis} title="Code review: read the diff, post findings as GitHub PR review comments" onclick="prAction('review','${repo}',${pr.number},'${pr.head_ref}')">Review</button>
    ${babysitting
      ? `<button title="Stop watching this PR for events" style="background:#d9770633;color:var(--yellow);border-color:var(--yellow)" onclick="stopBabysit('${repo}',${pr.number})">Stop Babysit</button>`
      : `<button title="Register this PR in the gateway — Claude sessions are auto-created when CI fails, comments arrive, etc." onclick="startBabysit('${repo}',${pr.number},'${pr.head_ref}')">Babysit</button>`
    }
    ${ciClass==='failure'?`<button ${dis} title="Investigate the CI failure, fix the code, and push" onclick="prAction('babysit','${repo}',${pr.number},'${pr.head_ref}','CI_FAILED')">Fix CI</button>`:''}
    ${pr.mergeable==='CONFLICTING'?`<button ${dis} title="Merge base branch into PR branch to resolve conflicts" onclick="prAction('babysit','${repo}',${pr.number},'${pr.head_ref}','CONFLICTING')">Resolve Conflicts</button>`:''}
    ${threads>0?`<button ${dis} title="Read unresolved review comments, address each one, and push fixes" onclick="prAction('babysit','${repo}',${pr.number},'${pr.head_ref}','CHANGES_REQUESTED')">Address Comments</button>`:''}
    <button title="Open a session with custom prompt, repo and PR pre-filled" onclick="openPRSession('${repo}',${pr.number},'${pr.head_ref}','${escHtml(pr.title)}')">Custom...</button>`;
}

function renderMarkdown(text, repo) {
  // Lightweight markdown: code blocks, inline code, bold, links, PR/issue refs
  // Extract code blocks first to protect their newlines from <br> conversion
  const blocks = [];
  let result = text.replace(/```(\w*)\n([\s\S]*?)```/g, (_, lang, code) => {
    const cls = lang ? ` class="language-${lang}"` : '';
    const placeholder = `\x00CODEBLOCK${blocks.length}\x00`;
    blocks.push(`<pre class="hljs-block"><code${cls}>${escHtml(code)}</code></pre>`);
    return placeholder;
  });
  result = result
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2" target="_blank">$1</a>')
    .replace(/https:\/\/github\.com\/([a-zA-Z0-9_.-]+\/[a-zA-Z0-9_.-]+)\/(?:pull|issues)\/(\d+)/g,
      (_, r, n) => `<a href="#ref/${r}/${n}" title="${r}#${n}">#${n}</a>`)
    .replace(/([a-zA-Z0-9_.-]+\/[a-zA-Z0-9_.-]+)#(\d+)/g,
      (_, r, n) => `<a href="#ref/${r}/${n}" title="${r}#${n}">${r}#${n}</a>`)
    .replace(/(?<![/"#\w])#(\d+)\b/g,
      (_, n) => repo ? `<a href="#ref/${repo}/${n}" title="#${n}">#${n}</a>` : `#${n}`)
    .replace(/\n/g, '<br>');
  // Restore code blocks (no <br> conversion inside them)
  result = result.replace(/\x00CODEBLOCK(\d+)\x00/g, (_, i) => blocks[+i]);
  return result;
}
const _EMOJI_MAP = {
  '+1':'👍','-1':'👎','100':'💯','1234':'🔢',
  'arrow_right':'➡️','arrow_left':'⬅️','arrow_up':'⬆️','arrow_down':'⬇️',
  'bangbang':'‼️','bell':'🔔','bomb':'💣','book':'📖','bookmark':'🔖',
  'bug':'🐛','bulb':'💡','camel':'🐫','camera':'📷',
  'chart_with_upwards_trend':'📈','check':'✔️','checkered_flag':'🏁',
  'clipboard':'📋','clock1':'🕐','cloud':'☁️','clown_face':'🤡',
  'coffee':'☕','construction':'🚧','cop':'👮','cross_mark':'❌',
  'dart':'🎯','email':'📧','exclamation':'❗','eyes':'👀',
  'fire':'🔥','floppy_disk':'💾','gem':'💎','gift':'🎁',
  'gear':'⚙️','globe_with_meridians':'🌐','green_heart':'💚','hammer':'🔨',
  'hash':'#️⃣','heart':'❤️','heavy_check_mark':'✅',
  'heavy_exclamation_mark':'❗','heavy_minus_sign':'➖','heavy_plus_sign':'➕',
  'hourglass':'⌛','info':'ℹ️','information_source':'ℹ️','key':'🔑','label':'🏷️',
  'left_right_arrow':'↔️','lightbulb':'💡','link':'🔗','lock':'🔒',
  'mag':'🔍','mega':'📣','memo':'📝','microscope':'🔬','muscle':'💪',
  'no_entry':'⛔','no_entry_sign':'🚫','ok':'🆗','ok_hand':'👌',
  'package':'📦','page_facing_up':'📄','pencil':'✏️','pencil2':'✏️',
  'point_right':'👉','pray':'🙏','pushpin':'📌','question':'❓',
  'recycle':'♻️','red_circle':'🔴','rocket':'🚀','robot':'🤖',
  'rotating_light':'🚨','round_pushpin':'📍',
  'scissors':'✂️','seedling':'🌱','shield':'🛡️','ship':'🚢',
  'skull':'💀','smile':'😄','sparkles':'✨','speech_balloon':'💬',
  'star':'⭐','star2':'🌟','stop_sign':'🛑','sun':'☀️',
  'tada':'🎉','target':'🎯','test_tube':'🧪','thumbsup':'👍','thumbsdown':'👎',
  'tools':'🛠️','trophy':'🏆','truck':'🚚',
  'unlock':'🔓','up':'🆙',
  'warning':'⚠️','wave':'👋','white_check_mark':'✅','wrench':'🔧',
  'x':'❌','zap':'⚡',
};
function _replaceEmoji(text) {
  return text.replace(/:([a-z0-9_+-]+):/g, (m, code) => _EMOJI_MAP[code] || m);
}

function renderGFM(text, repo) {
  if (typeof marked !== 'undefined') {
    // GitHub emoji shortcodes
    text = _replaceEmoji(text);
    // Strip HTML comments
    text = text.replace(/<!--[\s\S]*?-->/g, '');
    // GitHub alert syntax → styled blockquotes
    text = text.replace(/^> \[!(NOTE|TIP|IMPORTANT|WARNING|CAUTION)\]\s*\n?/gm, (_, type) => {
      const icons = {NOTE:'ℹ️',TIP:'💡',IMPORTANT:'❗',WARNING:'⚠️',CAUTION:'🔴'};
      return `> **${icons[type] || ''} ${type}**\n`;
    });
    // PR/issue linkification at markdown level (before parsing, to avoid corrupting HTML attributes)
    // All replacements use a shared placeholder pool so each result is immediately
    // protected from subsequent regexes (prevents double-wrapping like [[#N](#ref/...)](#ref/...)).
    const _lph = [];  // placeholder pool
    // 1. Protect ALL existing [label](url) links first
    text = text.replace(/\[([^\]]*?)\]\(([^)]*?)\)/g, m => {
      const ph = `\x00L${_lph.length}\x00`;
      _lph.push(m);
      return ph;
    });
    // 2. Bare GitHub PR/issue URLs → ref links (protected immediately)
    text = text.replace(/https:\/\/github\.com\/([a-zA-Z0-9_.-]+\/[a-zA-Z0-9_.-]+)\/(?:pull|issues)\/(\d+)/g,
      (_, r, n) => { const ph = `\x00L${_lph.length}\x00`; _lph.push(`[#${n}](#ref/${r}/${n})`); return ph; });
    // 3. repo#NNN → ref links (protected immediately)
    text = text.replace(/(?<![\\/\w])([a-zA-Z0-9_.-]+\/[a-zA-Z0-9_.-]+)#(\d+)(?![)\w])/g,
      (_, r, n) => { const ph = `\x00L${_lph.length}\x00`; _lph.push(`[${r}#${n}](#ref/${r}/${n})`); return ph; });
    // 4. Bare #NNN → ref links (safe now — all existing refs are placeholders)
    if (repo) {
      text = text.replace(/(?<![\/\w&])#(\d+)(?![)\w;])/g,
        (_, n) => { const ph = `\x00L${_lph.length}\x00`; _lph.push(`[#${n}](#ref/${repo}/${n})`); return ph; });
    }
    // 5. Fix spaces in hrefs (e.g. [label](my link) → [label](my%20link)) so marked doesn't drop them
    for (let i = 0; i < _lph.length; i++) {
      _lph[i] = _lph[i].replace(/\[([^\]]*?)\]\(([^)]*?)\)/, (m, lbl, href) =>
        `[${lbl}](${href.replace(/ /g, '%20')})`);
    }
    // 6. Restore all placeholders
    text = text.replace(/\x00L(\d+)\x00/g, (_, i) => _lph[+i]);
    const renderer = new marked.Renderer();
    // Syntax-highlighted code blocks
    renderer.code = function(token) {
      const lang = (token.lang || '').trim();
      const code = token.text || '';
      let highlighted = null;
      if (lang && typeof hljs !== 'undefined') {
        const hljsLang = hljs.getLanguage(lang) ? lang
          // common aliases not registered by hljs
          : lang === 'sh' ? 'bash'
          : lang === 'yml' ? 'yaml'
          : lang === 'ts' ? 'typescript'
          : lang === 'js' ? 'javascript'
          : null;
        if (hljsLang) {
          try { highlighted = hljs.highlight(code, { language: hljsLang, ignoreIllegals: true }).value; }
          catch(e) { highlighted = null; }
        }
      }
      // No auto-detection fallback: too noisy on arbitrary text
      const inner = highlighted !== null ? highlighted : escHtml(code);
      const langAttr = lang ? ` class="language-${escHtml(lang)}"` : '';
      return `<pre class="hljs-block"><code${langAttr}>${inner}</code></pre>\n`;
    };
    const origLink = renderer.link.bind(renderer);
    renderer.link = function(token) {
      const href = token.href || '';
      // GitHub PR/issue URLs not already rewritten → convert to internal ref link
      const mGH = href.match(/https:\/\/github\.com\/([a-zA-Z0-9_.-]+\/[a-zA-Z0-9_.-]+)\/(?:pull|issues)\/(\d+)/);
      if (mGH) { token.href = `#ref/${mGH[1]}/${mGH[2]}`; }
      const html = origLink(token);
      // External links open in new tab; internal #ref/ and repo hash links stay in-page
      // Use the final href (token.href) after any rewrite, not the original
      const finalHref = token.href || href;
      if (!finalHref.startsWith('#')) return html.replace('<a ', '<a target="_blank" ');
      return html;
    };
    let html = marked.parse(text, { renderer, breaks: true, gfm: true });
    // Sanitize: let the browser close any unclosed tags from truncated input
    const tmp = document.createElement('div');
    tmp.innerHTML = html;
    return tmp.innerHTML;
  }
  return renderMarkdown(escHtml(text));
}

// --- PR hover tooltip ---
const _prTooltipCache = {};
let _prTooltipTimer = null;
const _prTooltipEl = document.getElementById('pr-tooltip');

function _findPRInProjects(repo, number) {
  for (const p of projectsData) {
    for (const pr of (p.prs || [])) {
      if (pr.repo === repo && pr.number === number) return pr;
    }
  }
  return null;
}

function _showPRTooltip(pr, anchorRect) {
  const ciLabel = {success:'CI passed', failure:'CI failed', pending:'CI pending', none:'No CI'}[pr.ci||'none'];
  const ciColor = {success:'var(--green)', failure:'var(--red)', pending:'var(--yellow)'}[pr.ci||'none'] || 'var(--fg3)';
  const labels = (pr.labels||[]).map(l => `<span class="pr-label" style="background:#${l.color}33;color:#${l.color}">${escHtml(l.name)}</span>`).join('');
  const bodyClean = pr.body ? pr.body.replace(/<!--[\s\S]*?-->/g, '').trim() : '';
  const bodyHtml = bodyClean ? renderGFM(bodyClean, pr.repo) : '';

  _prTooltipEl.innerHTML = `
    <div class="pr-tt-title"><a href="#${pr.repo}/prs/${pr.number}" style="color:var(--fg);text-decoration:none" onmousedown="_prTooltipEl.style.display='none'">${escHtml(pr.title)}</a></div>
    <div class="pr-tt-meta">
      <span>${escHtml(pr.author)}</span>
      <span>+${pr.additions} -${pr.deletions}</span>
      <span>${formatAge(new Date(pr.updated_at).getTime()/1000)}</span>
    </div>
    ${labels ? `<div class="pr-tt-labels">${labels}</div>` : ''}
    ${renderPRStatusBar(pr, true)}
    ${bodyHtml ? `<div class="pr-tt-body">${bodyHtml}</div>` : ''}
  `;
  _prTooltipEl.style.display = 'block';
  positionTooltip(_prTooltipEl, anchorRect);
}

let _prTooltipLink = null;
let _prTooltipHideTimer = null;

function _hideTooltipSoon() {
  clearTimeout(_prTooltipHideTimer);
  _prTooltipHideTimer = setTimeout(() => {
    _prTooltipEl.style.display = 'none';
    _prTooltipLink = null;
  }, 200);
}

_prTooltipEl.addEventListener('mouseenter', () => clearTimeout(_prTooltipHideTimer));
_prTooltipEl.addEventListener('mouseleave', _hideTooltipSoon);

document.addEventListener('mouseover', (e) => {
  if (_prTooltipEl.contains(e.target)) { clearTimeout(_prTooltipHideTimer); return; }
  const link = e.target.closest('a[href*="/prs/"]');
  if (!link) {
    if (_prTooltipLink && !_prTooltipLink.contains(e.target)) {
      clearTimeout(_prTooltipTimer);
      _hideTooltipSoon();
    }
    return;
  }
  clearTimeout(_prTooltipHideTimer);
  if (link === _prTooltipLink) return;
  _prTooltipLink = link;
  const m = link.getAttribute('href').match(/^#pr\/([^/]+\/[^/]+)\/(\d+)$/);
  if (!m) return;
  const [, repo, numStr] = m;
  const number = parseInt(numStr, 10);
  const cacheKey = `${repo}#${number}`;

  clearTimeout(_prTooltipTimer);
  _prTooltipTimer = setTimeout(async () => {
    let pr = _prTooltipCache[cacheKey] || _findPRInProjects(repo, number);
    if (!pr) {
      try { pr = await api(`/pr/${repo}/${number}`); } catch(e) { return; }
      if (pr.error) return;
    }
    _prTooltipCache[cacheKey] = pr;
    if (_prTooltipLink === link) _showPRTooltip(pr, link.getBoundingClientRect());
  }, 300);
});

// --- Issue tooltip ---
const _issueTooltipEl = document.getElementById('issue-tooltip');
let _issueTooltipTimer = null;
let _issueTooltipLink = null;
let _issueTooltipHideTimer = null;

function _showIssueTooltip(issue, anchorRect) {
  const stateClass = issue.state === 'OPEN' ? 'issue-state-open' : 'issue-state-closed';
  const stateLabel = issue.state === 'OPEN' ? 'Open' : 'Closed';
  const age = formatAge(new Date(issue.updated_at).getTime() / 1000);
  const labelsHtml = (issue.labels || []).slice(0, 6).map(l => {
    const hex = issue.label_colors?.[l] || '888888';
    return `<span class="issue-label" style="background:#${hex}22;color:#${hex};border-color:#${hex}44">${escHtml(l)}</span>`;
  }).join('');
  const bodyClean = (issue.body || '').replace(/<!--[\s\S]*?-->/g, '').replace(/^#{1,6}\s+/gm, '').trim();
  const bodyPreview = bodyClean.slice(0, 300) + (bodyClean.length > 300 ? '…' : '');

  _issueTooltipEl.innerHTML = `
    <div class="pr-tt-title"><span style="color:var(--fg)">${escHtml(issue.title)}</span></div>
    <div class="pr-tt-meta">
      <span class="issue-state-badge ${stateClass}" style="font-size:.65rem;padding:1px 5px">${stateLabel}</span>
      <span>👤 ${escHtml(issue.author || '?')}</span>
      <span>🕒 ${escHtml(age)}</span>
      ${issue.comments ? `<span>💬 ${issue.comments}</span>` : ''}
    </div>
    ${labelsHtml ? `<div class="pr-tt-labels">${labelsHtml}</div>` : ''}
    ${bodyPreview ? `<div class="pr-tt-body" style="margin-top:.4rem;font-size:.72rem;color:var(--fg2);white-space:pre-wrap;max-height:120px;overflow:hidden">${escHtml(bodyPreview)}</div>` : ''}
  `;
  _issueTooltipEl.style.display = 'block';
  positionTooltip(_issueTooltipEl, anchorRect);
}

function _hideIssueTooltipSoon() {
  clearTimeout(_issueTooltipHideTimer);
  _issueTooltipHideTimer = setTimeout(() => {
    _issueTooltipEl.style.display = 'none';
    _issueTooltipLink = null;
  }, 200);
}

_issueTooltipEl.addEventListener('mouseenter', () => clearTimeout(_issueTooltipHideTimer));
_issueTooltipEl.addEventListener('mouseleave', _hideIssueTooltipSoon);

document.addEventListener('mouseover', (e) => {
  if (_issueTooltipEl.contains(e.target)) { clearTimeout(_issueTooltipHideTimer); return; }
  const link = e.target.closest('a[data-issue-tt]');
  if (!link) {
    if (_issueTooltipLink && !_issueTooltipLink.contains(e.target)) {
      clearTimeout(_issueTooltipTimer);
      _hideIssueTooltipSoon();
    }
    return;
  }
  clearTimeout(_issueTooltipHideTimer);
  if (link === _issueTooltipLink) return;
  _issueTooltipLink = link;
  const repo = link.dataset.repo;
  const number = parseInt(link.dataset.number, 10);
  clearTimeout(_issueTooltipTimer);
  _issueTooltipTimer = setTimeout(() => {
    // Look up from in-memory cache first
    const issues = _issuesData[repo] || [];
    const issue = issues.find(i => i.number === number);
    if (issue && _issueTooltipLink === link) _showIssueTooltip(issue, link.getBoundingClientRect());
  }, 300);
});

// --- Ref tooltip (PR-or-issue, for #N links in rendered markdown) ---
const _refTooltipCache = {};
let _refTooltipTimer = null;
let _refTooltipLink = null;
let _refTooltipHideTimer = null;

function _showRefTooltip(ref, anchorRect) {
  // Reuse PR or issue tooltip rendering depending on type
  if (ref.type === 'pr') {
    // Build a minimal PR-shaped object for _showPRTooltip
    _showPRTooltip({
      repo: ref.repo,
      number: ref.number,
      title: ref.title,
      state: ref.state,
      author: ref.author,
      labels: ref.labels,
      label_colors: ref.label_colors,
      additions: ref.additions || 0,
      deletions: ref.deletions || 0,
      updated_at: new Date(ref.updated_at).getTime() / 1000,
      reviews: [],
      ci_status: null,
    }, anchorRect);
  } else {
    _showIssueTooltip({
      number: ref.number,
      title: ref.title,
      state: ref.state,
      author: ref.author,
      labels: ref.labels,
      label_colors: ref.label_colors,
      comments: ref.comments,
      updated_at: ref.updated_at,
      body: ref.body_preview || '',
    }, anchorRect);
  }
}

function _hideRefTooltipSoon() {
  clearTimeout(_refTooltipHideTimer);
  _refTooltipHideTimer = setTimeout(() => {
    // Both PR and issue tooltip els may have been used — hide whichever is showing
    _prTooltipEl.style.display = 'none';
    _issueTooltipEl.style.display = 'none';
    _refTooltipLink = null;
  }, 200);
}

document.addEventListener('mouseover', (e) => {
  if (_prTooltipEl.contains(e.target) || _issueTooltipEl.contains(e.target)) {
    clearTimeout(_refTooltipHideTimer);
    return;
  }
  const link = e.target.closest('a[href^="#ref/"]');
  if (!link) {
    if (_refTooltipLink && !_refTooltipLink.contains(e.target)) {
      clearTimeout(_refTooltipTimer);
      _hideRefTooltipSoon();
    }
    return;
  }
  clearTimeout(_refTooltipHideTimer);
  if (link === _refTooltipLink) return;
  _refTooltipLink = link;
  const m = link.getAttribute('href').match(/^#ref\/([^/]+\/[^/]+)\/(\d+)$/);
  if (!m) return;
  const [, repo, numStr] = m;
  const number = parseInt(numStr, 10);
  const cacheKey = `${repo}#${number}`;
  clearTimeout(_refTooltipTimer);
  _refTooltipTimer = setTimeout(async () => {
    let ref = _refTooltipCache[cacheKey];
    if (!ref) {
      try { ref = await api(`/ref/${repo}/${number}`); } catch(e) { return; }
      if (!ref || ref.error) return;
      ref.repo = repo;
      _refTooltipCache[cacheKey] = ref;
    }
    if (_refTooltipLink === link) _showRefTooltip(ref, link.getBoundingClientRect());
  }, 300);
});

// Click on a #ref/ link navigates internally (PR view or issue detail)
document.addEventListener('click', async (e) => {
  const link = e.target.closest('a[href^="#ref/"]');
  if (!link) return;
  e.preventDefault();
  const m = link.getAttribute('href').match(/^#ref\/([^/]+\/[^/]+)\/(\d+)$/);
  if (!m) return;
  const [, repo, numStr] = m;
  const number = parseInt(numStr, 10);
  _dismissTooltips();
  const cacheKey = `${repo}#${number}`;
  // Use tooltip cache if already populated (from hover), else fetch type via /api/ref/
  let ref = _refTooltipCache[cacheKey];
  if (!ref) {
    try { ref = await api(`/ref/${repo}/${number}`); } catch(_) {}
    if (ref && !ref.error) { ref.repo = repo; _refTooltipCache[cacheKey] = ref; }
  }
  if (ref && ref.type === 'issue') {
    openIssueDetail(repo, number);
  } else {
    // PR (or unknown — showPRView falls back to GitHub on 404)
    showPRView(repo, number);
  }
});
let projectsData = [];
let activeProject = '__all__';
let expandedPR = null;
function currentPRView() {
  const m = location.hash.match(/^#([^/]+\/[^/]+)\/prs\/(\d+)/);
  return m ? { repo: m[1], number: parseInt(m[2], 10) } : null;
}

async function loadProjects() {
  try {
    projectsData = await api('/projects');
    renderProjectTabs();
    // Only overwrite proj-content with PRs when the active section is 'prs'.
    // Other sections (issue, issues, pr, hub, sessions, jobs) render their own content
    // into proj-content; a late-resolving loadProjects() must not stomp on them.
    if (isMobile()) {
      renderProjectPRs();
      if (_nav.section === 'prs' && !_nav.repo) {
        renderMobileProjectList();
        _slideTo(0, false);
      }
      _syncMobileState();
    } else if (_nav.section === 'prs' || !_nav.section) {
      renderProjectPRs();
    } else if (_nav.section === 'hub') {
      // Desktop hub: re-render with fresh data via navigateTo to get correct pane
      const contentEl = document.getElementById('proj-content');
      if (contentEl) {
        if (_nav.repo) renderDeskProjectHub(_nav.repo, contentEl);
        else renderDeskProjectList(contentEl);
      }
    }
    // Refresh desktop nav chips with updated PR counts
    if (!isMobile()) _renderDeskNav();
  } catch(e) { showToast('Failed to load projects', 'red'); }
}

function renderProjectTabs() {
  const el = document.getElementById('proj-tabs');
  // On desktop, proj-tabs is only shown in the PRs list section.
  // All other sections render their own content; hide the tab bar.
  if (!isMobile() && _nav.section !== 'prs') {
    if (el) el.style.display = 'none';
    return;
  }
  if (!isMobile()) el && (el.style.display = '');
  const anyLoading = projectsData.some(p => p.loading > 0);
  const allTotal = projectsData.reduce((s, p) => s + p.total, 0);
  const allLoading = projectsData.reduce((s, p) => s + (p.loading || 0), 0);
  const allDot = allLoading > 0 ? ' <span style="color:var(--yellow)">⟳</span>' : '';

  // In issues/issue section, tabs navigate to issues for that repo
  const inIssues = _nav.section === 'issues' || _nav.section === 'issue';

  // Build a list of all repos across projects with their PR counts
  const repoInfos = [];
  for (const p of projectsData) {
    for (const repo of p.repos) {
      const prs = p.prs.filter(pr => pr.repo === repo);
      repoInfos.push({ repo, short: repo.split('/').pop(), count: prs.length, project: p.name, loading: !p.prs.length && p.loading > 0 });
    }
  }

  // Mobile: render a compact <select> dropdown instead of a tab row
  if (window.innerWidth <= 640) {
    const loadingMark = anyLoading ? ' ⟳' : '';
    const opts = [`<option value="__all__"${activeProject==='__all__'?' selected':''}>All (${allTotal})${loadingMark}</option>`]
      .concat(repoInfos.map(r => {
        const sel = activeProject === r.repo ? ' selected' : '';
        const watched = watchedRepos.has(r.repo) ? ' 👁' : '';
        const loading = r.loading ? ' ⟳' : '';
        return `<option value="${escHtml(r.repo)}"${sel}>${escHtml(r.short)}${watched} (${r.count})${loading}</option>`;
      }));
    const onchange = inIssues
      ? `navigateTo('issues', this.value);updateHash()`
      : `selectProject(this.value);updateHash()`;
    el.innerHTML = `<select class="proj-mobile-select" onchange="${onchange}">${opts.join('')}</select>`;
    if (anyLoading) setTimeout(loadProjects, 3000);
    return;
  }

  if (inIssues) {
    // Issues mode: All tab is hidden (issues always need a repo), repos navigate to their issues
    el.innerHTML = repoInfos.map(r => {
      const isActive = activeProject === r.repo || _issuesRepo === r.repo;
      const isWatched = watchedRepos.has(r.repo);
      const watchIcon = isWatched ? '<span style="color:var(--yellow)" title="Polling active">👁</span> ' : '';
      const issueCount = _getIssueTotal(r.repo);
      const countBadge = issueCount != null && issueCount > 0 ? ` <span class="count">${issueCount}</span>` : '';
      return `<div class="proj-tab${isActive?' active':''}" onclick="navigateTo('issues','${r.repo}')">
        ${watchIcon}${escHtml(r.short)}${countBadge}
      </div>`;
    }).join('');
  } else {
    el.innerHTML =
      `<div class="proj-tab${activeProject==='__all__'?' active':''}" onclick="selectProject('__all__');updateHash()">
        All <span class="count">${allTotal}</span>${allDot}
      </div>` +
      repoInfos.map(r => {
        const isActive = activeProject === r.repo;
        const isWatched = watchedRepos.has(r.repo);
        const watchIcon = isWatched ? '<span style="color:var(--yellow)" title="Polling active">👁</span> ' : '';
        const loadingDot = r.loading ? ' <span style="color:var(--yellow)">⟳</span>' : '';
        return `<div class="proj-tab${isActive?' active':''}" onclick="selectProject('${r.repo}');updateHash()">
          ${watchIcon}${escHtml(r.short)} <span class="count">${r.count}</span>${loadingDot}
        </div>`;
      }).join('');
  }
  if (anyLoading) setTimeout(loadProjects, 3000);
}

function selectProject(name) {
  _dismissTooltips();
  if (_nav.section === 'pr') _nav = { section: 'prs', repo: name, id: null };
  activeProject = name;
  _prsShown = 50;  // reset paging when project changes
  renderProjectTabs();
  renderProjectPRs();
  // Sync mobile state (project-list → PR list transition)
  _syncMobileState();
}

function getAllPRs() {
  const all = [];
  projectsData.forEach(p => p.prs.forEach(pr => { const c = {...pr}; c._project = p.name; all.push(c); }));
  return all;
}

function getActivePRs() {
  if (activeProject === '__all__') return getAllPRs();
  // activeProject is a full repo name like "apache/maven"
  return getAllPRs().filter(pr => pr.repo === activeProject);
}


function getFilteredPRs() {
  let prs = getActivePRs();

  // Text search
  const q = (document.getElementById('pf-search')?.value || '').toLowerCase();
  if (q) {
    prs = prs.filter(pr =>
      pr.title.toLowerCase().includes(q) ||
      pr.author.toLowerCase().includes(q) ||
      pr.head_ref.toLowerCase().includes(q) ||
      String(pr.number).includes(q) ||
      (pr.repo||'').toLowerCase().includes(q)
    );
  }

  // Apply column filters and sort (table mode)
  const tableId = 'pr-table';
  _colFilterValues[tableId + '.Repo'] = [...new Set(prs.map(p => (p.repo||'').split('/').pop()))].sort();
  _colFilterValues[tableId + '.CI'] = [...new Set(prs.map(p => p.ci || 'none'))].sort();
  _colFilterValues[tableId + '.Author'] = [...new Set(prs.map(p => p.author))].sort();
  _colFilterValues[tableId + '.Labels'] = [...new Set(prs.flatMap(p => (p.labels||[]).map(l => l.name)))].sort();
  _colFilterValues[tableId + '.Reviews'] = ['approved', 'changes_requested', 'commented', 'none'];

  prs = _applyColFilters(tableId, prs, (row, col) => {
    if (col === 'Repo') return (row.repo||'').split('/').pop();
    if (col === 'CI') return row.ci || 'none';
    if (col === 'Author') return row.author;
    if (col === '#') return row.number;
    if (col === 'Title') return row.title;
    if (col === 'Threads') return row.unresolved_threads?.length || 0;
    if (col === 'Updated') return row.updated_at || '';
    if (col === 'Labels') return (row.labels||[]).map(l => l.name);
    if (col === 'Reviews') {
      const states = {};
      (row.reviews||[]).forEach(r => { if(r.author) states[r.author] = r.state; });
      const vals = Object.values(states);
      if (vals.includes('APPROVED')) return 'approved';
      if (vals.includes('CHANGES_REQUESTED')) return 'changes_requested';
      if (vals.includes('COMMENTED')) return 'commented';
      return 'none';
    }
    return '';
  });

  // Default sort by PR number descending if no column sort active
  const sortKey = _colSort.key;
  if (!sortKey || !sortKey.startsWith(tableId + '.')) {
    prs.sort((a,b) => b.number - a.number);
  }

  return prs;
}

let prViewMode = 'table';
let _prsShown = 50;  // client-side paging for PR list
_colFilterCallbacks['pr-table'] = () => { _prsShown = 50; renderProjectPRs(); _pushFilterHash(); };

function togglePFSearch() {
  const bar = document.querySelector('.proj-filters');
  const open = bar.classList.toggle('pf-search-open');
  if (open) {
    document.getElementById('pf-search').focus();
  } else {
    const inp = document.getElementById('pf-search');
    inp.value = '';
    renderProjectPRs();
  }
}

function setPRView(mode) {
  prViewMode = mode;
  document.getElementById('pf-view-cards').style.background = mode === 'cards' ? 'var(--bg3)' : 'var(--bg)';
  document.getElementById('pf-view-cards').style.color = mode === 'cards' ? 'var(--fg)' : 'var(--fg3)';
  document.getElementById('pf-view-table').style.background = mode === 'table' ? 'var(--bg3)' : 'var(--bg)';
  document.getElementById('pf-view-table').style.color = mode === 'table' ? 'var(--fg)' : 'var(--fg3)';
  renderProjectPRs();
}

// On mobile, PR content lives in #mobile-proj-content (inside the slide rail).
// On desktop, it lives in #proj-content (normal flow).
function _projContentEl() {
  return isMobile()
    ? document.getElementById('mobile-proj-content')
    : document.getElementById('proj-content');
}

function renderProjectPRs() {
  // On mobile, #mobile-proj-content is shared across all L2 sections (the slide rail position
  // controls what's visible). Guard against stomping a non-PR L2 view.
  if (isMobile()) {
    const s = _nav.section;
    if (s && s !== 'prs' && s !== 'pr' && s !== 'hub') return;
  }
  // On desktop, renderProjectPRs only ever writes into #proj-prs-content (its own pane) —
  // no guard needed; other sections have their own panes.
  const el = _listContentEl();
  const allPRs = getActivePRs();
  const totalLoading = activeProject === '__all__'
    ? projectsData.reduce((s, p) => s + (p.loading||0), 0)
    : (projectsData.find(p => p.name === activeProject)?.loading || 0);

  updateWatchButton();
  if (!allPRs.length && totalLoading > 0) {
    el.innerHTML = `<div class="chat-empty">Loading ${totalLoading} repositories...</div>`;
    document.getElementById('pr-filter-bar').innerHTML = '';
    return;
  }
  const prs = getFilteredPRs();
  document.getElementById('pr-filter-bar').innerHTML = _renderFilterBar('pr-table');
  document.getElementById('pf-count').textContent = `${prs.length} / ${allPRs.length} PRs`;
  if (!prs.length) {
    el.innerHTML = '<div class="chat-empty">No PRs match filters</div>';
    return;
  }
  // Client-side paging
  const page = prs.slice(0, _prsShown);
  const hasMore = prs.length > _prsShown;
  const useTable = prViewMode === 'table' && window.innerWidth >= 900;
  if (useTable) {
    el.innerHTML = renderPRTable(page);
  } else {
    el.innerHTML = page.map(pr => renderPRCard(pr)).join('');
  }
  if (hasMore) {
    _makeInfiniteScrollSentinel(el, el, () => {
      _prsShown += 50;
      renderProjectPRs();
    });
  }
  // Update mobile filter bar pills (active states may have changed)
  if (isMobile()) _syncMobileFilterBar();
}

function renderPRTable(prs) {
  const rows = prs.map(pr => {
    const ciClass = pr.ci || 'none';
    const ciDot = {success:'🟢', failure:'🔴', pending:'🟡', none:'⚪'}[ciClass] || '⚪';
    const threads = pr.unresolved_threads?.length || 0;
    const threadsBadge = threads > 0 ? `<span style="color:var(--orange);font-weight:600">${threads}</span>` : '<span style="color:var(--fg3)">0</span>';
    const repoShort = (pr.repo||'').split('/').pop();
    const updatedAgo = formatAge(new Date(pr.updated_at).getTime()/1000);
    const labels = pr.labels.slice(0, 3).map(l => `<span style="background:#${l.color}22;color:#${l.color};font-size:.6rem;padding:0 4px;border-radius:3px">${escHtml(l.name)}</span>`).join(' ');

    const reviewIcons = Object.entries(getReviewStates(pr)).map(([a,s]) => {
      const icon = {APPROVED:'✓',CHANGES_REQUESTED:'✗',COMMENTED:'💬'}[s]||'';
      const color = {APPROVED:'var(--green)',CHANGES_REQUESTED:'var(--red)',COMMENTED:'var(--fg3)'}[s]||'var(--fg3)';
      return icon ? `<span style="color:${color}" title="${a}: ${s}">${icon}</span>` : '';
    }).filter(Boolean).join('');

    let sessionBadge = '';
    if (pr.active_session) {
      const s = pr.active_session;
      const sCost = s.cost_usd > 0 ? `$${s.cost_usd.toFixed(3)}` : '';
      sessionBadge = `<span class="hover-popup"><a href="#chat/${s.id}" onclick="event.stopPropagation();selectSession('${s.id}');switchMainTab(document.querySelector('[data-pane=chat]'),true);return false" style="font-size:.65rem;font-weight:600;padding:1px 5px;border-radius:9px;background:${s.status==='running'?'var(--yellow)33':'var(--bg3)'};color:${s.status==='running'?'var(--yellow)':'var(--fg3)'}">${s.type}</a><span class="popup-card" style="text-align:left;white-space:normal;min-width:180px"><div><strong>${s.type}</strong> — ${s.status}</div><div style="color:var(--fg3);margin-top:.2rem">ID: ${s.id.slice(0,12)}</div>${sCost ? `<div>Cost: <strong style="color:var(--accent)">${sCost}</strong></div>` : ''}${s.started_at ? `<div>Started: ${formatAge(s.started_at)}</div>` : ''}</span></span>`;
    }

    pr._babysitting = activeBabysits.has(`${pr.repo}#${pr.number}`);
    const babysitDot = pr._babysitting ? '<span style="color:var(--yellow)" title="Babysitting">●</span> ' : '';

    return `<tr style="cursor:pointer" onclick="showPRView('${pr.repo}',${pr.number})">
      <td>${babysitDot}<a href="#${pr.repo}/prs/${pr.number}" onclick="event.stopPropagation();showPRView('${pr.repo}',${pr.number});return false" style="font-weight:700;color:var(--accent)">#${pr.number}</a></td>
      <td><span style="font-size:.7rem;color:var(--fg3)">${escHtml(repoShort)}</span></td>
      <td style="max-width:400px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap"><a href="#${pr.repo}/prs/${pr.number}" onclick="event.stopPropagation();showPRView('${pr.repo}',${pr.number});return false" style="color:var(--fg);text-decoration:none">${escHtml(pr.title)}</a></td>
      <td style="text-align:center">${ciDot}</td>
      <td>${escHtml(pr.author)}</td>
      <td style="text-align:center">${threadsBadge}</td>
      <td>${reviewIcons}</td>
      <td><span style="font-size:.7rem">${labels}</span></td>
      <td>${sessionBadge}</td>
      <td style="font-size:.72rem;color:var(--fg3)">${updatedAgo}</td>
    </tr>`;
  }).join('');

  const tid = 'pr-table';
  return `<table class="jobs-table" id="${tid}">
    <thead><tr>
      <th>${_renderColHeader(tid,'#','#')}</th>
      <th>${_renderColHeader(tid,'Repo','Repo')}</th>
      <th>${_renderColHeader(tid,'Title','Title')}</th>
      <th>${_renderColHeader(tid,'CI','CI')}</th>
      <th>${_renderColHeader(tid,'Author','Author')}</th>
      <th>${_renderColHeader(tid,'Threads','Threads')}</th>
      <th>${_renderColHeader(tid,'Reviews','Reviews')}</th>
      <th>${_renderColHeader(tid,'Labels','Labels')}</th>
      <th>Session</th>
      <th>${_renderColHeader(tid,'Updated','Updated')}</th>
    </tr></thead>
    <tbody>${rows}</tbody>
  </table>`;
}

function renderPRCard(pr) {
  const ciClass = pr.ci || 'none';
  const ciLabel = {success:'CI passed', failure:'CI failed', pending:'CI pending', none:'No CI'}[ciClass];
  const isExpanded = expandedPR === `${pr.repo}#${pr.number}`;
  const updatedAgo = formatAge(new Date(pr.updated_at).getTime()/1000);
  const labels = pr.labels.map(l => `<span class="pr-label" style="background:#${l.color}33;color:#${l.color}">${escHtml(l.name)}</span>`).join('');
  const threads = pr.unresolved_threads?.length || 0;
  const threadsBadge = threads > 0 ? `<span class="pr-threads">${threads} unresolved</span>` : '';

  const reviewBadges = Object.entries(getReviewStates(pr)).map(([a,s]) => {
    const icon = {APPROVED:'✓',CHANGES_REQUESTED:'✗',COMMENTED:'💬',PENDING:'⏳',DISMISSED:'—'}[s]||'?';
    const color = {APPROVED:'var(--green)',CHANGES_REQUESTED:'var(--red)',COMMENTED:'var(--fg2)'}[s]||'var(--fg3)';
    return `<span style="color:${color}" title="${a}: ${s}">${icon}${a}</span>`;
  }).join(' ');

  let sessionHtml = '';
  if (pr.active_session) {
    const s = pr.active_session;
    const sCost = s.cost_usd > 0 ? `$${s.cost_usd.toFixed(3)}` : '';
    sessionHtml = `<div class="pr-session">
      <span class="status-dot ${s.status}"></span>
      <span class="type-badge ${s.type}">${s.type}</span>
      session ${s.id.slice(0,8)}
      <span class="hover-popup">
        <a href="#chat/${s.id}" onclick="selectSession('${s.id}');return false">View</a>
        <span class="popup-card" style="text-align:left;white-space:normal;min-width:200px">
          <div><strong>${s.type}</strong> — ${s.status}</div>
          <div style="color:var(--fg3);margin-top:.2rem">ID: ${s.id}</div>
          ${sCost ? `<div>Cost: <strong style="color:var(--accent)">${sCost}</strong></div>` : ''}
          ${s.started_at ? `<div>Started: ${formatAge(s.started_at)}</div>` : ''}
        </span>
      </span>
    </div>`;
  }

  let detailHtml = '';
  if (isExpanded) {
    const checksHtml = (pr.checks||[]).map(c => {
      const cls = c.status === 'success' ? 'success' : c.status === 'failure' ? 'failure' : 'pending';
      return `<a href="${c.url||'#'}" target="_blank" class="pr-check ${cls}" title="${c.name}: ${c.status}">${escHtml(c.name.slice(0,30))}</a>`;
    }).join('');

    const commentsHtml = (pr.last_comments||[]).slice(-3).reverse().map(c =>
      `<div class="pr-comment gfm-content"><strong>${escHtml(c.author)}</strong> <span style="color:var(--fg3)">${formatAge(new Date(c.created_at).getTime()/1000)}</span><br>${escHtml(c.body.slice(0,200))}</div>`
    ).join('');

    const unresolvedHtml = (pr.unresolved_threads||[]).slice().sort((a,b) => (a.path||'').localeCompare(b.path||'') || (a.line||0)-(b.line||0)).map(t =>
      `<div class="pr-comment gfm-content" style="border-left:3px solid var(--orange)"><strong>${escHtml(t.author)}</strong> ${t.path ? `<code>${escHtml(t.path)}${t.line?':'+t.line:''}</code>` : ''}<br>${renderGFM(t.body, pr.repo)}</div>`
    ).join('');

    detailHtml = `<div class="pr-detail">
      ${checksHtml ? '<div class="pr-checks">'+checksHtml+'</div>' : ''}
      ${unresolvedHtml ? '<div class="pr-reviews" style="margin-top:.5rem"><strong style="color:var(--orange)">Unresolved threads</strong>'+unresolvedHtml+'</div>' : ''}
      ${commentsHtml ? '<div class="pr-reviews" style="margin-top:.5rem"><strong>Recent comments</strong>'+commentsHtml+'</div>' : ''}
    </div>`;
  }

  const repoShort = (pr.repo||'').split('/').pop();
  pr._babysitting = activeBabysits.has(`${pr.repo}#${pr.number}`);
  const pjobs = pr.pending_jobs || [];
  const hasPending = pjobs.length > 0;
  const dis = hasPending ? 'disabled style="opacity:.5;pointer-events:none"' : '';

  const pendingHtml = renderPendingJobs(pjobs);

  return `<div class="pr-card"${pr._babysitting?' style="border-left:3px solid var(--yellow)"':''}>
    <div class="pr-header">
      <a class="pr-num" href="#${pr.repo}/prs/${pr.number}" onclick="showPRView('${pr.repo}',${pr.number});return false">#${pr.number}</a>
      ${activeProject === '__all__' ? `<span class="hover-popup">
        <span class="pr-repo-badge">${escHtml(repoShort)}</span>
        <span class="popup-card">${escHtml(pr.repo)}</span>
      </span>` : ''}
      <span class="pr-ci ${ciClass}">${ciLabel}</span>
      ${pr.mergeable==='CONFLICTING'?'<span class="pr-conflict">Conflicts</span>':''}
      ${reviewBadges ? `<span class="pr-si-reviews">${reviewBadges}</span>` : ''}
      ${threads>0?`<span class="pr-threads">${threads} 💬</span>`:''}
      <span class="card-author">${escHtml(pr.author)}</span>
      <span class="card-age">${updatedAgo}</span>
    </div>
    <a class="pr-title-line" href="#${pr.repo}/prs/${pr.number}" onclick="showPRView('${pr.repo}',${pr.number});return false">${escHtml(pr.title)}</a>
    <div class="pr-meta">
      <span class="pr-branch"><code>${escHtml(pr.base_ref)}</code> ← <code>${escHtml(pr.head_ref)}</code></span>
      <span class="pr-stats"><span class="add">+${pr.additions}</span> <span class="del">-${pr.deletions}</span> ${pr.changed_files} files</span>
      ${labels ? '<span class="pr-labels">'+labels+'</span>' : ''}
    </div>
    ${sessionHtml}
    ${pendingHtml}
    <div class="pr-actions">
      ${renderPRActions(pr, dis)}
      <span class="hover-popup">
        <button onclick="window.open('${pr.url}','_blank')">GitHub ↗</button>
        <span class="popup-card">${escHtml(pr.url)}</span>
      </span>
    </div>
    ${detailHtml}
  </div>`;
}

function renderPRStatusBar(pr, compact) {
  const checks = pr.checks || [];
  const total = checks.length;
  const counts = { success: 0, failure: 0, pending: 0, skipped: 0 };
  checks.forEach(c => {
    const s = (c.status || '').toLowerCase();
    if (s === 'success') counts.success++;
    else if (s === 'failure' || s === 'cancelled' || s === 'timed_out' || s === 'startup_failure' || s === 'action_required' || s === 'error') counts.failure++;
    else if (s === 'skipped' || s === 'neutral') counts.skipped++;
    else counts.pending++;
  });

  const pct = (n) => total ? (n / total * 100).toFixed(1) + '%' : '0%';
  const checksBar = total ? `
    <div class="pr-status-bar-track">
      ${counts.success ? `<div class="seg seg-success" style="width:${pct(counts.success)}"></div>` : ''}
      ${counts.failure ? `<div class="seg seg-failure" style="width:${pct(counts.failure)}"></div>` : ''}
      ${counts.pending ? `<div class="seg seg-pending" style="width:${pct(counts.pending)}"></div>` : ''}
      ${counts.skipped ? `<div class="seg seg-skipped" style="width:${pct(counts.skipped)}"></div>` : ''}
    </div>` : '<div class="pr-status-bar-track"></div>';

  const checksCountsHtml = `<div class="pr-status-counts">
    ${counts.success ? `<span><span class="dot" style="background:var(--green)"></span>${counts.success}</span>` : ''}
    ${counts.failure ? `<span><span class="dot" style="background:var(--red)"></span>${counts.failure}</span>` : ''}
    ${counts.pending ? `<span><span class="dot" style="background:var(--yellow)"></span>${counts.pending}</span>` : ''}
    ${counts.skipped ? `<span><span class="dot" style="background:var(--fg3)"></span>${counts.skipped}</span>` : ''}
    ${!total ? '<span style="color:var(--fg3)">—</span>' : ''}
  </div>`;

  let checksDropdown = '';
  if (!compact && total) {
    const order = {failure:0, cancelled:0, timed_out:0, startup_failure:0, action_required:0, error:0, pending:1, in_progress:1, queued:1, skipped:2, neutral:2, success:3};
    const sorted = [...checks].sort((a, b) => (order[(a.status||'').toLowerCase()]??1) - (order[(b.status||'').toLowerCase()]??1));
    const dotColor = (s) => {
      s = (s||'').toLowerCase();
      if (s === 'success') return 'var(--green)';
      if (s === 'failure' || s === 'cancelled' || s === 'timed_out' || s === 'startup_failure' || s === 'action_required' || s === 'error') return 'var(--red)';
      if (s === 'skipped' || s === 'neutral') return 'var(--fg3)';
      return 'var(--yellow)';
    };
    checksDropdown = `<div class="pr-status-checks-dropdown">${sorted.map(c =>
      `<div class="pr-status-check-row"><span class="dot" style="background:${dotColor(c.status)}"></span><a href="${c.url||'#'}" target="_blank" title="${escHtml(c.name)}: ${c.status}">${escHtml(c.name)}</a></div>`
    ).join('')}</div>`;
  }

  const checksWrap = compact ? 'div' : 'div class="pr-status-checks-wrap"';
  const checksBox = `<${checksWrap}>
    <div class="pr-status-box">
      <div class="pr-status-box-header">
        <span class="pr-status-box-label">Checks ${total ? `(${total})` : ''}</span>
        ${checksCountsHtml}
      </div>
      ${checksBar}
    </div>
    ${checksDropdown}
  </div>`;

  // Reviews box
  const reviewEntries = Object.entries(getReviewStates(pr));
  const reviewIcons = { APPROVED: ['✓', 'var(--green)'], CHANGES_REQUESTED: ['✗', 'var(--red)'], COMMENTED: ['💬', 'var(--fg3)'], PENDING: ['⏳', 'var(--fg3)'], DISMISSED: ['—', 'var(--fg3)'] };
  const reviewsHtml = reviewEntries.length ? reviewEntries.map(([author, state]) => {
    const [icon, color] = reviewIcons[state] || ['?', 'var(--fg3)'];
    return `<span class="pr-status-reviewer" style="color:${color}" title="${author}: ${state}">${icon} ${escHtml(author)}</span>`;
  }).join('') : '<span style="color:var(--fg3);font-size:.7rem">No reviews</span>';

  const reviewsBox = `<div class="pr-status-box">
    <div class="pr-status-box-header">
      <span class="pr-status-box-label">Reviews</span>
      <div class="pr-status-reviews">${reviewsHtml}</div>
    </div>
  </div>`;

  // Threads box
  const unresolved = (pr.unresolved_threads || []).length;
  const totalThreads = pr.total_threads || unresolved;
  const resolved = totalThreads - unresolved;
  const tPct = (n) => totalThreads ? (n / totalThreads * 100).toFixed(1) + '%' : '0%';
  const threadsBar = totalThreads ? `
    <div class="pr-status-bar-track">
      ${resolved ? `<div class="seg seg-success" style="width:${tPct(resolved)}"></div>` : ''}
      ${unresolved ? `<div class="seg" style="width:${tPct(unresolved)};background:var(--orange)"></div>` : ''}
    </div>` : '<div class="pr-status-bar-track"></div>';

  const threadsCountsHtml = `<div class="pr-status-counts">
    ${resolved ? `<span><span class="dot" style="background:var(--green)"></span>${resolved} resolved</span>` : ''}
    ${unresolved ? `<span><span class="dot" style="background:var(--orange)"></span>${unresolved} open</span>` : ''}
    ${!totalThreads ? '<span style="color:var(--fg3)">—</span>' : ''}
  </div>`;

  const threadsBox = `<div class="pr-status-box">
    <div class="pr-status-box-header">
      <span class="pr-status-box-label">Threads</span>
      ${threadsCountsHtml}
    </div>
    ${threadsBar}
  </div>`;

  // Merge box — composite: conflicts + CI + reviews + threads
  const mergeIssues = [];
  const gitMerge = pr.mergeable || 'UNKNOWN';
  if (gitMerge === 'CONFLICTING') mergeIssues.push('Conflicts');
  if (counts.failure > 0) mergeIssues.push(`${counts.failure} CI fail`);
  if (counts.pending > 0) mergeIssues.push(`${counts.pending} CI pending`);
  const hasChangesRequested = reviewEntries.some(([, s]) => s === 'CHANGES_REQUESTED');
  const hasApproval = reviewEntries.some(([, s]) => s === 'APPROVED');
  if (hasChangesRequested) mergeIssues.push('Changes requested');
  else if (!hasApproval && reviewEntries.length > 0) mergeIssues.push('No approval');
  if (unresolved > 0) mergeIssues.push(`${unresolved} open thread${unresolved > 1 ? 's' : ''}`);

  let mergeColor, mergeLabel;
  if (mergeIssues.length === 0 && gitMerge === 'MERGEABLE' && total > 0) {
    mergeColor = 'var(--green)'; mergeLabel = 'Ready';
  } else if (gitMerge === 'UNKNOWN' && mergeIssues.length === 0) {
    mergeColor = 'var(--fg3)'; mergeLabel = 'Unknown';
  } else {
    mergeColor = (gitMerge === 'CONFLICTING' || counts.failure > 0 || hasChangesRequested) ? 'var(--red)' : 'var(--yellow)';
    mergeLabel = mergeIssues.join(' · ') || 'Not ready';
  }
  const mergeBox = `<div class="pr-status-box">
    <div class="pr-status-box-header">
      <span class="pr-status-box-label">Merge</span>
      <span style="color:${mergeColor};font-size:.7rem;font-weight:600">${mergeLabel}</span>
    </div>
  </div>`;

  return `<div class="pr-status-bar">${checksBox}${reviewsBox}${threadsBox}${mergeBox}</div>`;
}

function togglePR(key) {
  expandedPR = expandedPR === key ? null : key;
  renderProjectPRs();
}

async function showPRView(repo, number, refresh) {
  if (refresh) {
    // Force a refresh: clear cache signal via query param — navigateTo handles the rest
    _dismissTooltips();
    const detEl = _detailContentEl();
    if (detEl) detEl.innerHTML = '<div class="chat-empty">Refreshing PR…</div>';
    _nav = { section: 'pr', repo, id: number };
    _updateNavHash();
    if (isMobile()) _slideTo(3);
    const pr = await api(`/pr/${repo}/${number}?refresh=1`);
    if (pr.error) { window.open(`https://github.com/${repo}/issues/${number}`, '_blank'); navigateTo('prs', repo); return; }
    if (detEl) detEl.innerHTML = renderPRView(pr);
    if (pr.title) { _nav.title = pr.title; setMobileTitle(pr.title, true, repo); }
    _updateNavMobileChrome();
    return;
  }
  navigateTo('pr', repo, number);
}

function closePRView() {
  navigateTo('prs', _nav.repo || activeProject);
}

function renderReviewThreads(threads, repo) {
  if (!threads || threads.length === 0) return '';

  const fileGroups = {};
  for (const t of threads) {
    const path = t.path || '(general)';
    if (!fileGroups[path]) fileGroups[path] = [];
    fileGroups[path].push(t);
  }

  const nUnresolved = threads.filter(t => !t.is_resolved && !t.is_outdated).length;
  const nResolved = threads.filter(t => t.is_resolved).length;
  const nOutdated = threads.filter(t => t.is_outdated).length;

  let filterHtml = `<div class="pr-review-filter">
    <button class="active" onclick="filterReviewThreads(this,'all')">All (${threads.length})</button>
    ${nUnresolved ? `<button onclick="filterReviewThreads(this,'open')">Open (${nUnresolved})</button>` : ''}
    ${nResolved ? `<button onclick="filterReviewThreads(this,'resolved')">Resolved (${nResolved})</button>` : ''}
    ${nOutdated ? `<button onclick="filterReviewThreads(this,'outdated')">Outdated (${nOutdated})</button>` : ''}
  </div>`;

  const sortedFiles = Object.keys(fileGroups).sort((a, b) => {
    const aOpen = fileGroups[a].some(t => !t.is_resolved && !t.is_outdated);
    const bOpen = fileGroups[b].some(t => !t.is_resolved && !t.is_outdated);
    if (aOpen !== bOpen) return aOpen ? -1 : 1;
    return a.localeCompare(b);
  });

  let groupsHtml = '';
  for (const path of sortedFiles) {
    const fileThreads = fileGroups[path];
    const nOpen = fileThreads.filter(t => !t.is_resolved && !t.is_outdated).length;
    const countLabel = nOpen > 0 ? `${nOpen} open` : `${fileThreads.length} resolved`;
    const fileName = path === '(general)' ? path : path.split('/').pop();
    const filePath = path === '(general)' ? '' : path;

    let threadsHtml = '';
    for (const t of fileThreads) {
      const statusClass = t.is_outdated ? 'outdated' : t.is_resolved ? 'resolved' : 'open';
      const statusLabel = t.is_outdated ? 'Outdated' : t.is_resolved ? 'Resolved' : 'Open';
      const threadClass = t.is_resolved || t.is_outdated ? 'resolved' : '';
      const dataFilter = t.is_outdated ? 'outdated' : t.is_resolved ? 'resolved' : 'open';

      let commentsHtml = '';
      for (const c of (t.comments || [])) {
        const timeStr = c.created_at ? formatAge(new Date(c.created_at).getTime()/1000) : '';
        commentsHtml += `<div class="pr-review-thread-comment pr-comment">
          <strong>${escHtml(c.author)}</strong>${timeStr ? `<span class="comment-time">${timeStr}</span>` : ''}
          <div>${renderGFM(c.body, repo)}</div>
        </div>`;
      }

      const isCollapsed = t.is_resolved || t.is_outdated;
      const collapsedClass = isCollapsed ? ' collapsed' : '';
      const firstBody = (t.comments && t.comments[0]) ? t.comments[0].body : '';
      const previewText = firstBody.replace(/\n/g, ' ').slice(0, 120);

      let diffHunkHtml = '';
      if (t.diff_hunk) {
        const lines = escHtml(t.diff_hunk).split('\n').map(l => {
          if (l.startsWith('+')) return `<span class="diff-add">${l}</span>`;
          if (l.startsWith('-')) return `<span class="diff-del">${l}</span>`;
          if (l.startsWith('@@')) return `<span class="diff-hdr">${l}</span>`;
          return l;
        }).join('\n');
        diffHunkHtml = `<div class="pr-diff-hunk"><pre>${lines}</pre></div>`;
      }

      threadsHtml += `<div class="pr-review-thread ${threadClass}${collapsedClass}" data-thread-status="${dataFilter}">
        <div class="pr-review-thread-header" onclick="toggleReviewThread(this)">
          <span class="pr-review-thread-toggle">▼</span>
          ${t.line ? `<span class="pr-review-thread-line">L${t.line}</span>` : ''}
          <span class="pr-review-thread-status ${statusClass}">${statusLabel}</span>
          <span class="pr-review-thread-preview">${escHtml(previewText)}</span>
        </div>
        <div class="pr-review-thread-body">
          ${diffHunkHtml}
          ${commentsHtml}
        </div>
      </div>`;
    }

    groupsHtml += `<div class="pr-review-file-group">
      <div class="pr-review-file-header" onclick="toggleReviewFileGroup(this)" title="${escHtml(filePath)}">
        <span class="file-toggle">▼</span>
        <code style="font-size:.72rem">${escHtml(fileName)}</code>
        ${filePath && filePath !== fileName ? `<span style="color:var(--fg3);font-size:.65rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${escHtml(filePath.slice(0, filePath.length - fileName.length))}</span>` : ''}
        <span class="thread-count">${countLabel}</span>
      </div>
      <div class="pr-review-file-threads">${threadsHtml}</div>
    </div>`;
  }

  const titleColor = nUnresolved > 0 ? ' style="color:var(--orange)"' : '';
  return `<div class="pr-view-section pr-review-threads">
    <div class="pr-view-section-title"${titleColor}>Review Comments (${threads.length})</div>
    ${filterHtml}
    ${groupsHtml}
  </div>`;
}

function toggleReviewFileGroup(el) {
  el.classList.toggle('collapsed');
  const threads = el.nextElementSibling;
  threads.style.display = el.classList.contains('collapsed') ? 'none' : '';
}

function toggleReviewThread(headerEl) {
  headerEl.closest('.pr-review-thread').classList.toggle('collapsed');
}

function filterReviewThreads(btn, filter) {
  const section = btn.closest('.pr-review-threads');
  section.querySelectorAll('.pr-review-filter button').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  section.querySelectorAll('.pr-review-thread').forEach(t => {
    const status = t.dataset.threadStatus;
    t.style.display = (filter === 'all' || status === filter) ? '' : 'none';
  });
  section.querySelectorAll('.pr-review-file-group').forEach(g => {
    const visible = g.querySelectorAll('.pr-review-thread:not([style*="display: none"])').length;
    g.style.display = visible > 0 ? '' : 'none';
  });
}

function renderPRView(pr) {
  const repo = pr.repo || '';
  const repoShort = repo.split('/').pop();
  const ciClass = pr.ci || 'none';
  const ciLabel = {success:'CI passed', failure:'CI failed', pending:'CI pending', none:'No CI'}[ciClass];
  const labels = (pr.labels||[]).map(l => `<span class="pr-label" style="background:#${l.color}33;color:#${l.color}">${escHtml(l.name)}</span>`).join(' ');
  const updatedAgo = formatAge(new Date(pr.updated_at).getTime()/1000);
  const createdAgo = formatAge(new Date(pr.created_at).getTime()/1000);

  const pjobs = pr.pending_jobs || [];
  const hasPending = pjobs.length > 0;
  const dis = hasPending ? 'disabled style="opacity:.5;pointer-events:none"' : '';

  const reviewCommentsHtml = (pr.reviews||[]).filter(r => r.body && r.body.trim()).slice().reverse().map(r => {
    const [icon, color] = ({APPROVED:['✓','var(--green)'],CHANGES_REQUESTED:['✗','var(--red)'],COMMENTED:['💬','var(--fg3)']}[r.state]||['?','var(--fg3)']);
    return `<div class="pr-comment gfm-content"><strong>${escHtml(r.author)}</strong> <span style="color:${color}">${icon} ${r.state}</span> <span style="color:var(--fg3)">${r.submitted_at ? formatAge(new Date(r.submitted_at).getTime()/1000) : ''}</span><br>${renderGFM(r.body, repo)}</div>`;
  }).join('');

  const commentsHtml = (pr.last_comments||[]).slice().reverse().map(c =>
    `<div class="pr-comment gfm-content"><strong>${escHtml(c.author)}</strong> <span style="color:var(--fg3)">${formatAge(new Date(c.created_at).getTime()/1000)}</span><br>${renderGFM(c.body, repo)}</div>`
  ).join('');

  const reviewThreadsHtml = renderReviewThreads(pr.review_threads || [], repo);

  const sessionsHtml = (pr.sessions||[]).map(s => {
    const sCost = s.cost_usd > 0 ? `$${s.cost_usd.toFixed(3)}` : '';
    return `<div class="session-row" onclick="selectSession('${s.id}');switchMainTab(document.querySelector('[data-pane=chat]'))">
      <span class="status-dot ${s.status}"></span>
      <span class="type-badge ${s.type}">${s.type}</span>
      <span>${s.id.slice(0,8)}</span>
      <span style="color:var(--fg3)">${s.started_at ? formatAge(s.started_at) : ''}</span>
      ${sCost ? `<span style="color:var(--accent)">${sCost}</span>` : ''}
      ${s.finished_at ? `<span style="color:var(--fg3)">finished ${formatAge(s.finished_at)}</span>` : ''}
    </div>`;
  }).join('') || '<div style="color:var(--fg3);font-size:.78rem">No sessions for this PR</div>';

  const bodyHtml = pr.body
    ? `<div class="pr-view-body gfm-content">${renderGFM(pr.body, repo)}</div>`
    : '<div style="color:var(--fg3);font-size:.82rem;margin-bottom:1rem"><em>No description provided</em></div>';

  return `
    <div class="pr-view-header">
      <div class="pr-view-reponum">${escHtml(repo.split('/')[0])} / ${escHtml(repoShort)} <span class="pr-view-num">#${pr.number}</span></div>
      <div class="pr-view-title">${escHtml(pr.title)}</div>
      ${pr.draft ? '<span style="color:var(--yellow);font-size:.75rem;font-weight:600">Draft</span>' : ''}
      ${labels ? `<div class="pr-labels">${labels}</div>` : ''}
      <div class="pr-view-header-actions">
        <button onclick="showPRView('${repo}',${pr.number},true)" title="Refresh PR data from GitHub" style="background:none;border:1px solid var(--bg3);border-radius:4px;color:var(--fg2);cursor:pointer;padding:.2rem .5rem;font-size:.78rem">↻ Refresh</button>
        <a href="${pr.url || `https://github.com/${repo}/pull/${pr.number}`}" target="_blank" style="color:var(--accent);font-size:.78rem;white-space:nowrap">GitHub ↗</a>
      </div>
    </div>
    <div class="pr-meta" style="margin-bottom:.5rem">
      <span style="font-weight:600">${escHtml(pr.author)}</span>
      <span class="pr-branch"><code>${escHtml(pr.base_ref)}</code> ← <code>${escHtml(pr.head_ref)}</code></span>
      <span class="pr-stats"><span class="add">+${pr.additions}</span> <span class="del">-${pr.deletions}</span> ${pr.changed_files} files</span>
      <span>created <strong>${createdAgo}</strong></span>
      <span>updated <strong>${updatedAgo}</strong></span>
    </div>
    ${renderPRStatusBar(pr, false)}

    ${pjobs.length ? `<div style="margin-bottom:.5rem">${renderPendingJobs(pjobs)}</div>` : ''}
    <div class="pr-actions" style="margin-bottom:.75rem">
      ${renderPRActions(pr, dis)}
      ${(() => {
        const noThreads = (pr.unresolved_threads||[]).length === 0;
        const approved = (pr.reviews||[]).some(r => r.state==='APPROVED');
        const isBot = /^(dependabot|renovate|github-actions)\b/i.test(pr.author);
        const checksOk = (pr.checks||[]).length > 0 && (pr.checks||[]).every(c => {const st=(c.status||'').toLowerCase(); return st==='success'||st==='skipped'||st==='neutral';});
        const mergeReady = checksOk && noThreads && (approved || isBot);
        return mergeReady
          ? `<button style="background:#15803d33;color:var(--green);border-color:var(--green)" onclick="prAction('merge','${repo}',${pr.number},'${pr.head_ref}')">Merge</button>`
          : `<button onclick="prAction('merge','${repo}',${pr.number},'${pr.head_ref}')">Merge</button>`;
      })()}
    </div>

    ${bodyHtml}

    ${reviewCommentsHtml ? `<div class="pr-view-section"><div class="pr-view-section-title">Reviews</div>${reviewCommentsHtml}</div>` : ''}
    ${reviewThreadsHtml}
    ${commentsHtml ? `<div class="pr-view-section"><div class="pr-view-section-title">Recent Comments</div>${commentsHtml}</div>` : ''}

    <div class="pr-view-section pr-view-sessions">
      <div class="pr-view-section-title">Sessions</div>
      ${sessionsHtml}
    </div>
  `;
}

async function prAction(type, repo, pr, branch, signal) {
  const result = await api('/jobs', { method: 'POST', body: { type, repo, pr, branch, signal: signal || '' } });
  if (result.ok) {
    showToast(`Job #${result.job_id} queued: ${type} ${repo}#${pr}`, 'green');
    await loadProjects();
    const pv = currentPRView();
    if (pv && pv.repo === repo && pv.number === pr) {
      showPRView(repo, pr);
    } else {
      renderProjectPRs();
    }
  } else {
    showToast(result.error || 'Failed', 'red');
  }
}

async function cancelJob(jobId) {
  const result = await api('/jobs/cancel', { method: 'POST', body: { job_id: jobId } });
  if (result.ok) {
    showToast(`Job #${jobId} cancelled`, 'accent');
    await loadProjects();
    const pv = currentPRView();
    if (pv) {
      showPRView(pv.repo, pv.number);
    } else {
      renderProjectPRs();
    }
  } else {
    showToast(result.error || 'Failed', 'red');
  }
}

async function startBabysit(repo, pr, branch) {
  const result = await api('/babysit', { method: 'POST', body: { repo, pr, branch } });
  if (result.ok) {
    showToast(`Babysitting ${repo}#${pr} — events will auto-create sessions`, 'green');
    await loadWatches();
    const pv = currentPRView();
    if (pv && pv.repo === repo && pv.number === pr) {
      showPRView(repo, pr);
    } else {
      renderProjectPRs();
    }
  } else {
    showToast(`Failed: ${result.message}`, 'red');
  }
}

async function stopBabysit(repo, pr) {
  const result = await api('/babysit/stop', { method: 'POST', body: { repo, pr } });
  if (result.ok) {
    showToast(`Stopped babysitting ${repo}#${pr}`, 'accent');
    await loadWatches();
    const pv = currentPRView();
    if (pv && pv.repo === repo && pv.number === pr) {
      showPRView(repo, pr);
    } else {
      renderProjectPRs();
    }
  } else {
    showToast(`Failed: ${result.message}`, 'red');
  }
}

let activeBabysits = new Set();
let watchedRepos = new Set();
async function loadWatches() {
  try {
    const [watches, babysit] = await Promise.all([api('/watches'), api('/babysit')]);
    activeBabysits = new Set(babysit.map(b => `${b.repo}#${b.pr}`));
    watchedRepos = new Set(watches.filter(w => w.pr === 0).map(w => w.repo));
  } catch { activeBabysits = new Set(); watchedRepos = new Set(); }
}

function updateWatchButton() {
  const btn = document.getElementById('pf-watch-btn');
  if (!btn) return;
  if (activeProject === '__all__') {
    const allRepos = projectsData.flatMap(p => p.repos);
    const watchedCount = allRepos.filter(r => watchedRepos.has(r)).length;
    if (!allRepos.length) { btn.innerHTML = ''; return; }
    if (watchedCount === allRepos.length) {
      btn.innerHTML = `<button onclick="projectsData.forEach(p=>unwatchProject(p.name))" style="padding:3px 10px;border:1px solid var(--yellow);background:var(--yellow)22;color:var(--yellow);border-radius:4px;cursor:pointer;font-size:.75rem;font-weight:600" title="Stop polling all repos">👁 All watched</button>`;
    } else if (watchedCount === 0) {
      btn.innerHTML = `<button onclick="projectsData.forEach(p=>watchProject(p.name))" style="padding:3px 10px;border:1px solid var(--bg3);background:var(--bg);color:var(--fg2);border-radius:4px;cursor:pointer;font-size:.75rem;font-weight:600" title="Watch for review requests, CI green, and backport labels">Watch All</button>`;
    } else {
      btn.innerHTML = `<span style="font-size:.72rem;color:var(--fg3)">${watchedCount}/${allRepos.length} watched</span>`;
    }
    return;
  }
  // activeProject is a repo name
  const isWatched = watchedRepos.has(activeProject);
  if (isWatched) {
    btn.innerHTML = `<button onclick="unwatchRepo('${activeProject}')" style="padding:3px 10px;border:1px solid var(--yellow);background:var(--yellow)22;color:var(--yellow);border-radius:4px;cursor:pointer;font-size:.75rem;font-weight:600" title="Stop polling this repo">👁 Watching</button>`;
  } else {
    btn.innerHTML = `<button onclick="watchRepo('${activeProject}')" style="padding:3px 10px;border:1px solid var(--bg3);background:var(--bg);color:var(--fg2);border-radius:4px;cursor:pointer;font-size:.75rem;font-weight:600" title="Watch for review requests, CI green, and backport labels">Watch</button>`;
  }
}

async function watchProject(name) {
  const r = await api('/watch/project', { method: 'POST', body: { project: name } });
  if (r.ok) {
    showToast('Watching ' + name + ' — polling for events on all repos', 'green');
    await loadWatches();
    renderProjectTabs();
    renderProjectPRs();
  } else {
    showToast(r.error || 'Failed', 'red');
  }
}

async function unwatchProject(name) {
  const r = await api('/watch/project/stop', { method: 'POST', body: { project: name } });
  if (r.ok) {
    showToast('Stopped watching ' + name, 'accent');
    await loadWatches();
    renderProjectTabs();
    renderProjectPRs();
  } else {
    showToast(r.error || 'Failed', 'red');
  }
}

async function watchRepo(repo) {
  const r = await api('/watch', { method: 'POST', body: { repo, pr: 0, route: 'forgebot', signals: ['*'] } });
  if (r.ok) {
    showToast('Watching ' + repo.split('/').pop(), 'green');
    await loadWatches();
    renderProjectTabs();
    renderProjectPRs();
  } else {
    showToast(r.error || 'Failed', 'red');
  }
}

async function unwatchRepo(repo) {
  const r = await api('/gateway/remove', { method: 'POST', body: { repo, pr: 0, route: 'forgebot' } });
  if (r.ok) {
    showToast('Stopped watching ' + repo.split('/').pop(), 'accent');
    await loadWatches();
    renderProjectTabs();
    renderProjectPRs();
  } else {
    showToast(r.error || 'Failed', 'red');
  }
}

async function refreshProject(repo) {
  await api(`/pr/${repo}/refresh`, { method: 'POST' });
  loadProjects();
}

// --- Gateway ---
let gwData = null;
let gwHistoryData = [];
let gwHistoryTotal = 0;
let gwHistoryPage = 0;
let _gwHistoryHasMore = false;
let _gwHistoryLoading = false;
const GW_HISTORY_PAGE_SIZE = 100;
let gwTab = 'history';

function setGwTab(tab) {
  gwTab = tab;
  document.querySelectorAll('#gw-tabs .queue-tab').forEach(t => t.classList.toggle('active', t.dataset.gt === tab));
  document.getElementById('gw-listeners').style.display = tab === 'listeners' ? '' : 'none';
  document.getElementById('gw-history').style.display = tab === 'history' ? '' : 'none';
  if (tab === 'history') loadGwHistory();
}

async function loadGateway() {
  gwData = await api('/gateway');
  renderGateway(gwData);
  loadGwHistory();
}

const SIG_COLORS = {
  PUSHED:'#2563eb', CI_GREEN:'#15803d', CI_FAILED:'#dc2626', CI_CANCELLED:'#d97706',
  OPENED:'#16a34a', MERGED:'#7c3aed', CLOSED:'#6b7280', NEW_COMMENTS:'#0891b2',
  APPROVED:'#059669', CHANGES_REQUESTED:'#b45309', REVIEW_REQUESTED:'#7c3aed',
  LABELED:'#9333ea', DRAFT:'#92400e',
};

function renderGateway(data) {
  const h = data.health || {};
  const s = data.settings || {};
  const watches = data.watches || [];
  const babysitPrs = data.babysit_prs || [];

  document.getElementById('gw-header').innerHTML = `
    <div class="queue-stat"><div class="val" style="color:var(--green)">Embedded</div><div class="lbl">Gateway</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--accent)">${h.listeners||watches.length}</div><div class="lbl">Listeners</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--yellow)">${h.prs||0}</div><div class="lbl">PRs tracked</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--purple)">${h.babysitting||babysitPrs.length}</div><div class="lbl">Babysitting</div></div>
    <div class="queue-stat"><div class="val">${s.paused?'<span style="color:var(--red)">Paused</span>':'<span style="color:var(--green)">Active</span>'}</div><div class="lbl">Status</div></div>
    <button onclick="toggleGwPause()" style="margin-left:auto;padding:4px 12px;border:none;border-radius:4px;cursor:pointer;font-weight:600;font-size:.78rem;background:${s.paused?'var(--green)':'var(--orange)'};color:#0f172a">${s.paused?'&#9654; Resume':'&#9208; Pause'}</button>
  `;

  // Store watches for filtering
  _gwWatches = watches;
  const TID = 'gwl';
  const cols = ['repo','route'];
  for (const col of cols) {
    const fKey = `${TID}.${col}`;
    const vals = new Set();
    watches.forEach(w => { const v = w[col]; if (v) vals.add(String(v)); });
    _colFilterValues[fKey] = [...vals].sort();
  }
  _colFilterCallbacks[TID] = () => _renderListenersTable(_gwWatches);
  _renderListenersTable(watches);
}

let _gwWatches = [];

function _renderListenersTable(watches) {
  const TID = 'gwl';
  const listCols = [
    {key:'repo',label:'Repo',filter:true},
    {key:'pr',label:'PR'},
    {key:'route',label:'Route',filter:true},
    {key:'signals',label:'Signals'},
    {key:'branch',label:'Branch'},
    {key:'deliver',label:'Deliver'},
    {key:'added_at',label:'Registered'},
    {key:'_actions',label:''},
  ];
  document.getElementById('gw-listeners-thead').innerHTML = listCols.map(c =>
    `<th>${c.filter ? _renderColHeader(TID, c.key, c.label) : c.label}</th>`
  ).join('');
  document.getElementById('gw-listeners-filter-bar').innerHTML = _renderFilterBar(TID);

  const colAccessor = (w, col) => w[col];
  const filtered = _applyColFilters(TID, watches, colAccessor);

  document.getElementById('gw-body').innerHTML = filtered.map(w => {
    const isForgebot = w.route === 'forgebot';
    const prDisplay = w.pr === 0 ? '<span style="color:var(--fg3)">wildcard</span>' :
      `<a href="#${w.repo}/prs/${w.pr}">#${w.pr}</a>`;
    const signals = (w.signals||['*']).map(s =>
      s === '*' ? '<span style="background:#374151;color:#fff;font-size:.65rem;padding:1px 5px;border-radius:9px">* all</span>' :
      `<span style="background:${SIG_COLORS[s]||'#374151'}33;color:${SIG_COLORS[s]||'#94a3b8'};font-size:.65rem;font-weight:600;padding:1px 5px;border-radius:9px">${s}</span>`
    ).join(' ');
    const rowStyle = isForgebot ? 'border-left:3px solid var(--yellow)' : '';
    const isPaused = w.paused;
    const pauseStyle = isPaused ? 'opacity:.5' : '';
    const pauseBtn = isPaused
      ? `<button onclick="toggleWatchPause('${w.repo}',${w.pr},'${w.route}',false)" style="background:var(--green);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem" title="Resume this listener">&#9654;</button>`
      : `<button onclick="toggleWatchPause('${w.repo}',${w.pr},'${w.route}',true)" style="background:var(--orange);color:#0f172a;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem" title="Pause this listener">&#9208;</button>`;
    return `<tr style="${rowStyle};${pauseStyle}">
      <td><strong>${escHtml(w.repo)}</strong></td>
      <td>${prDisplay}</td>
      <td><code style="font-size:.78rem;${isForgebot?'color:var(--yellow)':''}">${escHtml(w.route)}</code></td>
      <td>${signals}</td>
      <td><code style="font-size:.72rem">${escHtml(w.branch||'—')}</code></td>
      <td><code style="font-size:.72rem">${escHtml(w.deliver||'—')}</code></td>
      <td>${w.added_at ? formatAge(w.added_at) : '—'}</td>
      <td style="white-space:nowrap">
        ${pauseBtn}
        <button onclick="removeGatewayWatch('${w.repo}',${w.pr},'${w.route}')" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem;margin-left:.25rem" title="Remove this listener">&#10005;</button>
      </td>
    </tr>`;
  }).join('') || '<tr><td colspan="8" class="empty-state">No listeners registered</td></tr>';
}

async function removeGatewayWatch(repo, pr, route) {
  if (!confirm('Remove this listener?')) return;
  await api('/gateway/remove', { method: 'POST', body: { repo, pr, route } });
  loadGateway();
  loadWatches();
  showToast('Removed ' + repo + '#' + pr + ' (' + route + ')', 'accent');
}

async function toggleGwPause() {
  await toggleGlobalPause();
  loadGateway();
}

async function toggleGlobalPause() {
  const settings = await api('/settings');
  const target = settings.paused ? '/resume' : '/pause';
  const result = await api(target, { method: 'POST' });
  if (result.ok) {
    showToast(result.message, settings.paused ? 'green' : 'orange');
    const activePane = document.querySelector('.main-tab.active')?.dataset?.pane;
    if (activePane === 'jobs') loadJobs();
    if (activePane === 'gateway') loadGateway();
    if (activePane === 'triage') loadTriageState();
    if (activePane === 'crons') loadCrons();
  }
}

async function toggleWatchPause(repo, pr, route, pause) {
  const target = pause ? '/watch/pause' : '/watch/resume';
  const result = await api(target, { method: 'POST', body: { repo, pr, route } });
  if (result.ok) {
    showToast(result.message, pause ? 'accent' : 'green');
    loadGateway();
  } else {
    showToast(result.message || 'Failed', 'red');
  }
}

async function loadGwHistory(append = false) {
  if (_gwHistoryLoading) return;
  if (!append) { gwHistoryData = []; gwHistoryPage = 0; }
  _gwHistoryLoading = true;
  try {
    const offset = gwHistoryPage * GW_HISTORY_PAGE_SIZE;
    const result = await api(`/history?limit=${GW_HISTORY_PAGE_SIZE}&offset=${offset}`);
    const items = Array.isArray(result) ? result : (result.items || []);
    const total = Array.isArray(result) ? items.length : (result.total || 0);
    gwHistoryTotal = total;
    _gwHistoryHasMore = (gwHistoryData.length + items.length) < total;
    gwHistoryData = [...gwHistoryData, ...items];

    const TID = 'gwh';
    const cols = ['kind','repo','signal','route','result'];
    for (const col of cols) {
      const fKey = `${TID}.${col}`;
      const vals = new Set();
      gwHistoryData.forEach(e => { const v = e[col]; if (v) vals.add(String(v)); });
      _colFilterValues[fKey] = [...vals].sort();
    }
    _colFilterCallbacks[TID] = renderGwHistoryTable;
    renderGwHistoryTable();
  } finally {
    _gwHistoryLoading = false;
  }
}


function renderGwHistoryTable() {
  const TID = 'gwh';
  const KIND_BG = {
    webhook_received:'#7c3aed', poll_signal:'#1d4ed8', coalesced:'#0891b2',
    dispatched:'#15803d', skipped:'#6b7280'
  };

  const gwCols = [
    {key:'ts',label:'Time'},
    {key:'kind',label:'Kind',filter:true},
    {key:'repo',label:'Repo',filter:true},
    {key:'pr',label:'PR'},
    {key:'signal',label:'Signal',filter:true},
    {key:'route',label:'Route',filter:true},
    {key:'result',label:'Result',filter:true},
    {key:'detail',label:'Detail'},
  ];
  document.getElementById('gw-history-thead').innerHTML = gwCols.map(c =>
    `<th>${c.filter ? _renderColHeader(TID, c.key, c.label) : c.label}</th>`
  ).join('');
  document.getElementById('gw-history-filter-bar').innerHTML = _renderFilterBar(TID);

  const colAccessor = (e, col) => e[col];
  const rows = _applyColFilters(TID, gwHistoryData, colAccessor);

  document.getElementById('gw-history-body').innerHTML = rows.length ? rows.map(e => `<tr>
    <td style="white-space:nowrap;font-size:.78rem">${new Date(e.ts*1000).toLocaleTimeString()}</td>
    <td><span style="background:${KIND_BG[e.kind]||'#374151'};color:#fff;font-size:.65rem;padding:1px 5px;border-radius:9px">${e.kind}</span></td>
    <td><strong>${escHtml(e.repo)}</strong></td>
    <td>${e.pr === 0 ? 'wildcard' : `<a href="#${e.repo}/prs/${e.pr}">#${e.pr}</a>`}</td>
    <td><span style="background:${SIG_COLORS[e.signal]||'#374151'}33;color:${SIG_COLORS[e.signal]||'#94a3b8'};font-size:.65rem;font-weight:600;padding:1px 5px;border-radius:9px">${e.signal}</span></td>
    <td>${e.route ? '<code>'+escHtml(e.route)+'</code>' : '\u2014'}</td>
    <td>${e.result}</td>
    <td style="font-size:.78rem;color:var(--fg3)">${escHtml(e.detail||'')}${e.job_id ? ` <a href="javascript:void(0)" onclick="setJobFilter('');switchMainTab(document.querySelector('[data-pane=jobs]'));return false" title="Job #${e.job_id}">job&nbsp;#${e.job_id}</a>` : ''}</td>
  </tr>`).join('') : '<tr><td colspan="8" style="color:var(--fg3);text-align:center;padding:2rem">No events</td></tr>';

  // Infinite scroll sentinel (replaces Prev/Next pager)
  const pager = document.getElementById('gw-history-pager');
  if (pager) pager.innerHTML = gwHistoryTotal > 0 ? `<span class="page-info">${gwHistoryData.length} / ${gwHistoryTotal} events</span>` : '';
  if (_gwHistoryHasMore) {
    const scrollEl = document.getElementById('gw-history')?.closest('[style*="overflow-y"]') || pager?.parentElement;
    if (scrollEl) {
      _makeInfiniteScrollSentinel(scrollEl, scrollEl, () => {
        gwHistoryPage++;
        loadGwHistory(true);
      });
    }
  }
}

// --- Worktrees ---
async function loadWorktrees() {
  const data = await api('/worktrees');
  const managed = data.managed || [];
  const projects = data.projects || {};

  // Sync project paths state
  _wtProjects = { ...projects };
  _renderWtProjects();

  const active = managed.filter(w => w.status === 'active' && w.exists);
  const stale = managed.filter(w => !w.exists);
  const lastCleanup = data.last_cleanup
    ? formatAge(data.last_cleanup)
    : 'never';
  const lastRemoved = data.last_cleanup_removed || 0;

  document.getElementById('wt-header').innerHTML = `
    <div class="queue-stat"><div class="val" style="color:var(--accent)">${active.length}</div><div class="lbl">Active</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--fg3)">${stale.length}</div><div class="lbl">Stale</div></div>
    <div class="queue-stat"><div class="val">${Object.keys(projects).length}</div><div class="lbl">Projects</div></div>
    <div class="queue-stat"><div class="val" style="font-size:.85rem">${lastCleanup}</div><div class="lbl">Last Cleanup${lastRemoved ? ` (${lastRemoved} removed)` : ''}</div></div>
    <button onclick="cleanupWorktrees()" style="margin-left:auto;padding:4px 12px;border:none;border-radius:4px;cursor:pointer;font-weight:600;font-size:.78rem;background:var(--orange);color:#0f172a">Cleanup Now</button>
  `;

  document.getElementById('wt-body').innerHTML = managed.length ? managed.map(w => {
    const prLink = w.pr
      ? `<a href="#${w.repo}/prs/${w.pr}" onclick="showPRView('${w.repo}',${w.pr});switchMainTab(document.querySelector('[data-pane=projects]'),true);return false">#${w.pr}</a>`
      : '';
    const branchBadge = w.branch
      ? `<code style="font-size:.72rem;background:var(--bg2);padding:1px 5px;border-radius:3px">${escHtml(w.branch)}</code>`
      : '';
    const statusColor = !w.exists ? 'var(--red)' : w.status === 'active' ? 'var(--green)' : 'var(--fg3)';
    const statusText = !w.exists ? 'missing' : w.status;
    const shortPath = w.path.replace(/^.*\.forgebot\/worktrees\//, '');
    return `<tr>
      <td><strong>${escHtml(w.project)}</strong></td>
      <td>${prLink} ${branchBadge}</td>
      <td><code style="font-size:.72rem" title="${escHtml(w.path)}">${escHtml(shortPath)}</code></td>
      <td>${formatAge(w.last_used_at)}</td>
      <td>${formatAge(w.created_at)}</td>
      <td><span style="color:${statusColor};font-weight:600;font-size:.75rem">${statusText}</span></td>
      <td>
        <button onclick="removeWorktree(${w.id})" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem;line-height:1" title="Remove worktree"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="vertical-align:middle"><polyline points="3 6 5 6 21 6"/><path d="M19 6v14a2 2 0 01-2 2H7a2 2 0 01-2-2V6m3 0V4a2 2 0 012-2h4a2 2 0 012 2v2"/></svg></button>
      </td>
    </tr>`;
  }).join('') : '<tr><td colspan="7" class="empty-state">No managed worktrees</td></tr>';
}

async function removeWorktree(id) {
  if (!confirm('Remove this worktree? Active sessions using it may break.')) return;
  const r = await api('/worktrees/remove', { method: 'POST', body: { id } });
  if (r.ok) {
    showToast('Worktree removed', 'green');
    loadWorktrees();
  } else {
    showToast(r.error || 'Failed to remove', 'red');
  }
}

async function cleanupWorktrees() {
  const r = await api('/worktrees/cleanup', { method: 'POST', body: {} });
  showToast(`Cleaned up ${r.removed} worktree(s)`, r.removed > 0 ? 'green' : 'accent');
  loadWorktrees();
}

// --- Project worktree path management ---
let _wtProjects = {}; // {project: path}

function _renderWtProjects() {
  const tbody = document.getElementById('wt-projects-body');
  if (!tbody) return;
  const entries = Object.entries(_wtProjects);
  if (entries.length === 0) {
    tbody.innerHTML = '<tr><td colspan="3" class="empty-state">No project paths configured — click + Add</td></tr>';
    return;
  }
  tbody.innerHTML = entries.map(([proj, path]) => `<tr>
    <td><input type="text" value="${escHtml(proj)}" data-orig="${escHtml(proj)}" class="wt-proj-name" style="width:120px;background:var(--bg2);border:1px solid var(--border);border-radius:3px;color:var(--fg1);padding:2px 6px;font-size:.82rem"></td>
    <td><input type="text" value="${escHtml(path)}" class="wt-proj-path" style="width:100%;background:var(--bg2);border:1px solid var(--border);border-radius:3px;color:var(--fg1);padding:2px 6px;font-size:.82rem;font-family:monospace"></td>
    <td><button onclick="wtRemoveProjectRow(this)" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.78rem">✕</button></td>
  </tr>`).join('');
}

function wtAddProjectRow() {
  _wtProjects[''] = '';
  _renderWtProjects();
  // focus the last name input
  const inputs = document.querySelectorAll('.wt-proj-name');
  if (inputs.length) inputs[inputs.length - 1].focus();
}

function wtRemoveProjectRow(btn) {
  const row = btn.closest('tr');
  const nameInput = row.querySelector('.wt-proj-name');
  const orig = nameInput?.dataset.orig || nameInput?.value || '';
  delete _wtProjects[orig];
  _renderWtProjects();
}

async function wtSaveProjects() {
  // Collect current values from DOM
  const rows = document.querySelectorAll('#wt-projects-body tr');
  const updated = {};
  rows.forEach(row => {
    const name = row.querySelector('.wt-proj-name')?.value?.trim();
    const path = row.querySelector('.wt-proj-path')?.value?.trim();
    if (name && path) updated[name] = path;
  });
  const r = await api('/worktrees', { method: 'POST', body: updated });
  if (r && !r.error) {
    _wtProjects = updated;
    showToast('Project paths saved', 'green');
    loadWorktrees();
  } else {
    showToast(r?.error || 'Save failed', 'red');
  }
}

// --- Settings ---
let rulesData = [];
let promptsData = {};
const PROMPT_KEYS = [
  {key: 'review', label: 'Review', desc: 'When a review is requested'},
  {key: 'CI_FAILED', label: 'CI Failed', desc: 'When CI fails on a PR'},
  {key: 'CHANGES_REQUESTED', label: 'Changes Requested', desc: 'When a reviewer requests changes'},
  {key: 'NEW_COMMENTS', label: 'New Comments', desc: 'When new comments are posted'},
  {key: 'CI_GREEN', label: 'CI Green', desc: 'When CI passes'},
  {key: 'APPROVED', label: 'Approved', desc: 'When a PR is approved'},
  {key: 'merge', label: 'Merge', desc: 'Squash-merge a PR'},
  {key: 'backport', label: 'Backport', desc: 'When a backport is needed'},
  {key: 'default', label: 'Default', desc: 'Fallback for unknown signals'},
];

let activeSettingsTab = 'general';

function switchSettingsTab(tab, el) {
  activeSettingsTab = tab;
  document.querySelectorAll('#settings-tabs .proj-tab').forEach(t => t.classList.remove('active'));
  if (el) el.classList.add('active');
  else {
    // Called programmatically (e.g. from restoreFromHash) — sync the tab bar highlight
    document.querySelectorAll('#settings-tabs .proj-tab').forEach(t => {
      if (t.getAttribute('onclick')?.includes(`'${tab}'`)) t.classList.add('active');
    });
  }
  document.querySelectorAll('.settings-sub').forEach(s => {
    s.style.display = 'none';
    s.classList.remove('active');
  });
  const pane = document.getElementById('stab-' + tab);
  if (pane) {
    pane.style.display = tab === 'files' ? 'flex' : '';
    pane.classList.add('active');
  }
  loadSettingsTab(tab);
  // Update hash and mobile topbar
  const hash = `settings/${tab}`;
  if (hash !== _lastHash) {
    _lastHash = hash;
    history.pushState(null, '', '#' + hash);
  }
  if (isMobile()) {
    const LABELS = { general:'General', projects:'Projects', actions:'Actions',
                     listeners:'Listeners', prompts:'Prompts', rules:'Rules', files:'Files & Skills' };
    setMobileTitle('Settings · ' + (LABELS[tab] || tab), true);
  }
}

async function loadSettingsTab(tab) {
  if (tab === 'files') loadFileExplorer();
  if (tab === 'prompts') {
    if (!promptsData || !Object.keys(promptsData).length) {
      promptsData = await api('/prompts');
    }
    renderPrompts();
  }
  if (tab === 'rules') {
    if (!rulesData || !rulesData.length) {
      rulesData = await api('/rules');
    }
    renderRules();
  }
  if (tab === 'actions') loadActions();
  if (tab === 'listeners') loadListeners();
  if (tab === 'projects') renderProjectsConfig();
  if (tab === 'general') {
    const [settings, models, envData] = await Promise.all([api('/settings'), api('/models'), api('/env')]);
    document.getElementById('sw-max-workers').value = settings.max_workers;
    document.getElementById('sw-coalesce').value = settings.coalesce_window || '15';
    document.getElementById('sw-poll').value = settings.poll_interval || '30';
    const ghPortEl = document.getElementById('sw-gh-port');
    if (ghPortEl) ghPortEl.textContent = location.hostname + ':8646';
    const gwStatus = document.getElementById('sw-gw-status');
    if (gwStatus) gwStatus.innerHTML = settings.paused
      ? '<span style="color:var(--red)">Paused</span>'
      : '<span style="color:var(--green)">Active (embedded)</span>';
    renderModels(models);
    document.getElementById('env-editor').value = envData.content || '';
  }
}

async function loadSettings() {
  try {
    [rulesData, promptsData, modelsData] = await Promise.all([api('/rules'), api('/prompts'), api('/models')]);
    loadSettingsTab(activeSettingsTab);
  } catch(e) { showToast('Failed to load settings', 'red'); }
}

function renderPrompts() {
  document.getElementById('sp-system').value = promptsData.system || '';
  const el = document.getElementById('prompt-templates');
  el.innerHTML = PROMPT_KEYS.map(({key, label, desc}) => `
    <div class="prompt-template">
      <label>${label} <code>${key}</code> <span style="font-weight:400;color:var(--fg3)">— ${desc}</span></label>
      <textarea rows="3" oninput="promptsData['${key}']=this.value">${escHtml(promptsData[key]||'')}</textarea>
    </div>
  `).join('');
}

async function savePrompts() {
  promptsData.system = document.getElementById('sp-system').value;
  await api('/prompts', { method: 'POST', body: promptsData });
  showToast('Prompts saved', 'green');
}

// --- Action Definitions ---
let actionsData = [];

function updateActionBadgeStyles() {
  let css = '';
  for (const action of actionsData) {
    if (action.color) css += `.type-badge.${action.id} { background: ${action.color}33; color: ${action.color}; }\n`;
  }
  let el = document.getElementById('action-badge-styles');
  if (!el) { el = document.createElement('style'); el.id = 'action-badge-styles'; document.head.appendChild(el); }
  el.textContent = css;
}

async function loadActions() {
  try {
    actionsData = await api('/actions');
    updateActionBadgeStyles();
    if (document.getElementById('stab-actions')?.classList.contains('active')) renderActions();
  } catch(e) { showToast('Failed to load actions', 'red'); }
}

function renderActions() {
  const el = document.getElementById('actions-list');
  if (!actionsData.length) {
    el.innerHTML = '<div style="color:var(--fg3);font-size:.82rem">No actions defined yet.</div>';
    return;
  }
  el.innerHTML = actionsData.map(a => {
    const color = a.color || '#666';
    const model = a.model ? a.model.replace('claude-','') : '(default)';
    return `<div class="action-card" style="border-left-color:${color}">
      <div class="action-card-header">
        <span class="action-color" style="background:${color}"></span>
        <span class="action-label">${escHtml(a.label || a.id)}</span>
        <span class="action-id">${escHtml(a.id)}</span>
        <span style="font-size:.7rem;color:var(--fg3)">priority ${a.priority || '—'}</span>
      </div>
      <div class="action-card-meta">
        <span>Model: <strong>${model}</strong></span>
        <span>Turns: <strong>${a.max_turns || '—'}</strong></span>
        <span>Effort: <strong>${a.effort || '—'}</strong></span>
        ${a.allow_merge ? '<span style="color:var(--green)">merge allowed</span>' : ''}
      </div>
      <div class="action-card-prompt">${escHtml((a.prompt || '').slice(0, 120))}${(a.prompt || '').length > 120 ? '...' : ''}</div>
      <div class="action-card-footer">
        <button onclick="openActionEditor('${a.id}')">Edit</button>
        <button class="del" onclick="deleteAction('${a.id}')">Delete</button>
      </div>
    </div>`;
  }).join('');
}

async function openActionEditor(actionId) {
  if (!modelsData.length) modelsData = await api('/models');
  const modal = document.getElementById('action-editor-modal');
  const title = document.getElementById('action-editor-title');
  const body = document.getElementById('action-editor-body');
  const action = actionId ? actionsData.find(a => a.id === actionId) : null;
  const isNew = !action;
  title.textContent = isNew ? 'New Action' : `Edit: ${action.label || action.id}`;

  const models = (modelsData || []).filter(m => m.enabled);
  const modelOpts = `<option value="">(default)</option>` +
    models.map(m => `<option value="${escHtml(m.id)}"${(action?.model||'')===m.id?' selected':''}>${escHtml(m.label || m.id)}</option>`).join('');

  const effortOpts = ['', 'low', 'medium', 'high', 'xhigh', 'max'].map(e =>
    `<option value="${e}"${(action?.effort||'')===e?' selected':''}>${e || '(default)'}</option>`
  ).join('');

  const ctx = action?.context || {};

  body.innerHTML = `
    <div class="action-editor-row">
      <label title="Unique identifier used as the job type. Lowercase, no spaces. Cannot be changed after creation.">ID</label>
      <input id="ae-id" value="${escHtml(action?.id || '')}" ${isNew ? '' : 'readonly style="opacity:.6"'} placeholder="lowercase-no-spaces">
    </div>
    <div class="action-editor-row">
      <label title="Display name shown in the UI badges and dropdowns.">Label</label>
      <input id="ae-label" value="${escHtml(action?.label || '')}" placeholder="Human-readable name">
    </div>
    <div class="action-editor-row">
      <label title="Badge color for this action type throughout the UI.">Color</label>
      <div style="display:flex;align-items:center;gap:.5rem">
        <input type="color" id="ae-color" value="${action?.color || '#7c3aed'}" style="width:40px;height:30px;border:1px solid var(--bg3);border-radius:4px;padding:2px;cursor:pointer;background:var(--bg)"
          oninput="document.getElementById('ae-color-hex').textContent=this.value;document.getElementById('ae-color-swatch').style.background=this.value">
        <span id="ae-color-swatch" style="width:24px;height:24px;border-radius:4px;background:${action?.color || '#7c3aed'}"></span>
        <span id="ae-color-hex" style="font-size:.72rem;font-family:monospace;color:var(--fg3)">${action?.color || '#7c3aed'}</span>
      </div>
    </div>
    <div class="action-editor-row" style="align-items:flex-start">
      <label style="margin-top:.35rem" title="Template sent to Claude when this action runs. Variables: {repo} = owner/name, {pr} = PR number, {branch} = head branch, {signal} = triggering signal name.">Prompt</label>
      <textarea id="ae-prompt" rows="5" placeholder="Template with {repo}, {pr}, {branch}, {signal}">${escHtml(action?.prompt || '')}</textarea>
    </div>
    <div class="action-editor-row">
      <label title="Claude model to use. Precedence: listener rule override > action default > system default.">Model</label>
      <select id="ae-model">${modelOpts}</select>
    </div>
    <div class="action-editor-row">
      <label title="Maximum conversation turns before the session stops. Can be overridden per-listener rule.">Max turns</label>
      <input type="number" id="ae-turns" min="1" max="200" value="${action?.max_turns || 30}">
    </div>
    <div class="action-editor-row">
      <label title="Reasoning effort level. Can be overridden per-listener rule. Empty uses the model default.">Effort</label>
      <select id="ae-effort">${effortOpts}</select>
    </div>
    <div class="action-editor-row">
      <label title="Job queue priority (1 = highest, runs first). Lower numbers are dispatched before higher ones when multiple jobs are queued.">Priority</label>
      <input type="number" id="ae-priority" min="1" max="10" value="${action?.priority || 5}">
      <span style="font-size:.68rem;color:var(--fg3)">1 = highest</span>
    </div>
    <div class="action-editor-row">
      <label title="When checked, the system prompt authorizes Claude to run gh pr merge. Leave unchecked for read-only or push-only actions.">Allow merge</label>
      <input type="checkbox" id="ae-merge" ${action?.allow_merge ? 'checked' : ''} style="flex:0;width:auto">
      <span style="font-size:.72rem;color:var(--fg3)">System prompt allows this action to merge PRs</span>
    </div>
    <details style="margin-top:.75rem;border:1px solid var(--bg3);border-radius:6px;padding:.5rem .75rem">
      <summary style="cursor:pointer;font-size:.8rem;font-weight:600;color:var(--fg2);user-select:none">Context prefetch <span style="font-size:.7rem;font-weight:400;color:var(--fg3)">(written to .forgebot-context.md before Claude starts)</span></summary>
      <div style="margin-top:.6rem;display:flex;flex-direction:column;gap:.35rem">
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-diff" ${ctx.inject_diff ? 'checked' : ''} style="flex:0;width:auto">
          Inject full diff
          <span style="color:var(--fg3)">max</span>
          <input type="number" id="ae-ctx-diff-max" value="${ctx.diff_max_bytes || 524288}" min="10240" max="10485760" step="10240" style="width:90px;padding:.2rem .4rem;font-size:.75rem"> bytes
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-commits" ${ctx.inject_pr_commits ? 'checked' : ''} style="flex:0;width:auto">
          Inject PR commits list
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-reviews" ${ctx.inject_reviews ? 'checked' : ''} style="flex:0;width:auto">
          Inject review bodies (always)
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-reviews-cond" ${ctx.inject_reviews_if_changes_requested ? 'checked' : ''} style="flex:0;width:auto">
          Inject review bodies (only if CHANGES_REQUESTED)
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-inline" ${ctx.inject_inline_comments ? 'checked' : ''} style="flex:0;width:auto">
          Inject inline comments (always)
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-inline-cond" ${ctx.inject_inline_comments_if_unresolved ? 'checked' : ''} style="flex:0;width:auto">
          Inject inline comments (only if unresolved threads)
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-issue-comments" ${ctx.inject_issue_comments ? 'checked' : ''} style="flex:0;width:auto">
          Inject issue/PR comments
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-ci-runs" ${ctx.inject_ci_runs ? 'checked' : ''} style="flex:0;width:auto">
          Inject recent CI runs list
        </label>
        <label style="display:flex;align-items:center;gap:.5rem;font-size:.78rem">
          <input type="checkbox" id="ae-ctx-ci-logs" ${ctx.inject_ci_logs ? 'checked' : ''} style="flex:0;width:auto">
          Inject CI failure logs
          <span style="color:var(--fg3)">max</span>
          <input type="number" id="ae-ctx-ci-logs-max" value="${ctx.ci_logs_max_bytes || 102400}" min="10240" max="2097152" step="10240" style="width:90px;padding:.2rem .4rem;font-size:.75rem"> bytes
        </label>
      </div>
    </details>
    <p style="font-size:.68rem;color:var(--fg3);margin-top:.5rem">Prompt variables: <code>{repo}</code> <code>{pr}</code> <code>{branch}</code> <code>{signal}</code></p>
  `;
  modal.dataset.editId = actionId || '';
  modal.classList.add('open');
}

async function saveAction() {
  const modal = document.getElementById('action-editor-modal');
  const editId = modal.dataset.editId;
  const id = document.getElementById('ae-id').value.trim().toLowerCase().replace(/\s+/g, '-');
  if (!id) { showToast('ID is required', 'red'); return; }

  const action = {
    id,
    label: document.getElementById('ae-label').value.trim() || id,
    color: document.getElementById('ae-color').value,
    prompt: document.getElementById('ae-prompt').value,
    model: document.getElementById('ae-model').value,
    max_turns: parseInt(document.getElementById('ae-turns').value) || 30,
    effort: document.getElementById('ae-effort').value,
    priority: parseInt(document.getElementById('ae-priority').value) || 5,
    allow_merge: document.getElementById('ae-merge').checked,
    context: {
      ...(document.getElementById('ae-ctx-diff').checked && {
        inject_diff: true,
        diff_max_bytes: parseInt(document.getElementById('ae-ctx-diff-max').value) || 524288,
      }),
      ...(document.getElementById('ae-ctx-commits').checked && { inject_pr_commits: true }),
      ...(document.getElementById('ae-ctx-reviews').checked && { inject_reviews: true }),
      ...(document.getElementById('ae-ctx-reviews-cond').checked && { inject_reviews_if_changes_requested: true }),
      ...(document.getElementById('ae-ctx-inline').checked && { inject_inline_comments: true }),
      ...(document.getElementById('ae-ctx-inline-cond').checked && { inject_inline_comments_if_unresolved: true }),
      ...(document.getElementById('ae-ctx-issue-comments').checked && { inject_issue_comments: true }),
      ...(document.getElementById('ae-ctx-ci-runs').checked && { inject_ci_runs: true }),
      ...(document.getElementById('ae-ctx-ci-logs').checked && {
        inject_ci_logs: true,
        ci_logs_max_bytes: parseInt(document.getElementById('ae-ctx-ci-logs-max').value) || 102400,
      }),
    },
  };

  if (editId) {
    const idx = actionsData.findIndex(a => a.id === editId);
    if (idx >= 0) actionsData[idx] = action;
  } else {
    if (actionsData.some(a => a.id === id)) { showToast('Action ID already exists', 'red'); return; }
    actionsData.push(action);
  }

  await api('/actions', { method: 'POST', body: actionsData });
  updateActionBadgeStyles();
  renderActions();
  modal.classList.remove('open');
  showToast('Action saved', 'green');
}

async function deleteAction(id) {
  if (!confirm(`Delete action "${id}"?`)) return;
  actionsData = actionsData.filter(a => a.id !== id);
  await api('/actions', { method: 'POST', body: actionsData });
  updateActionBadgeStyles();
  renderActions();
  showToast('Action deleted', 'green');
}

// --- Dispatch Rules / Listeners ---
let dispatchRulesData = [];
let projectPauseData = {};
let _editingRuleId = null;
let _ruleEditorJsonMode = false;

const ALL_SIGNALS = ['OPENED','PUSHED','CI_GREEN','CI_FAILED','REVIEW_REQUESTED','CHANGES_REQUESTED','NEW_COMMENTS','APPROVED','LABELED','MERGED','CLOSED'];
const SIGNAL_TOOLTIPS = {
  OPENED: 'PR was opened or reopened',
  PUSHED: 'New commits pushed to the PR branch',
  CI_GREEN: 'All CI checks passed',
  CI_FAILED: 'A CI check failed',
  REVIEW_REQUESTED: 'Review was requested from the bot user',
  CHANGES_REQUESTED: 'A reviewer requested changes',
  NEW_COMMENTS: 'New comments posted (excluding bot comments)',
  APPROVED: 'PR was approved by a reviewer',
  LABELED: 'A label was added or removed',
  MERGED: 'PR was merged',
  CLOSED: 'PR was closed without merge',
};
const ALL_ACTIONS = ['review','babysit','merge','backport','fix','triage','manual'];
const CONDITION_FIELDS = [
  {value:'author',label:'author',type:'string'},
  {value:'draft',label:'draft',type:'boolean'},
  {value:'ci',label:'ci',type:'string'},
  {value:'labels.name',label:'labels.name',type:'array_path'},
  {value:'reviews.state',label:'reviews.state',type:'array_path'},
  {value:'additions',label:'additions',type:'number'},
  {value:'deletions',label:'deletions',type:'number'},
  {value:'changed_files',label:'changed_files',type:'number'},
  {value:'unresolved_threads',label:'unresolved_threads',type:'array'},
  {value:'head_ref',label:'head_ref',type:'string'},
  {value:'base_ref',label:'base_ref',type:'string'},
  {value:'mergeable',label:'mergeable',type:'string'},
  {value:'body',label:'body',type:'string'},
];

function getFieldType(field) {
  const f = CONDITION_FIELDS.find(c => c.value === field);
  return f ? f.type : 'string';
}

function getOpsForType(type) {
  switch(type) {
    case 'string': return ['eq','neq','in','not_in','matches'];
    case 'boolean': return ['eq'];
    case 'number': return ['eq','gt','lt'];
    case 'array_path': return ['contains','not_contains'];
    case 'array': return ['count_eq','count_gt','count_lt'];
    default: return ['eq','neq','in','not_in'];
  }
}

async function loadListeners() {
  [dispatchRulesData, gwData] = await Promise.all([
    api('/dispatch-rules').catch(() => []),
    api('/gateway').catch(() => ({})),
  ]);
  if (!Array.isArray(dispatchRulesData)) dispatchRulesData = [];
  renderListeners();
}

function renderListeners() {
  // Project pause toggles — derived from listener pause state
  const pauseBar = document.getElementById('dispatch-pause-bar');
  pauseBar.innerHTML = projectsData.map(p => {
    const repos = p.repos || [];
    const allPaused = repos.length > 0 && repos.every(r => _isRepoPaused(r));
    const cls = allPaused ? 'paused' : 'active';
    const projectBtn = `<button class="dispatch-pause-btn ${cls}" onclick="toggleProjectPause('${escHtml(p.name)}')">${escHtml(p.name)} ${allPaused ? '⏸' : '▶'}</button>`;
    if (repos.length <= 1) return projectBtn;
    const repoBtns = repos.map(r => {
      const rPaused = _isRepoPaused(r);
      const rCls = rPaused ? 'paused' : 'active';
      const shortName = r.split('/').pop();
      return `<button class="dispatch-pause-btn repo ${rCls}" onclick="toggleRepoPause('${escHtml(r)}')" title="${escHtml(r)}">${escHtml(shortName)} ${rPaused ? '⏸' : '▶'}</button>`;
    }).join('');
    return `<div class="dispatch-pause-group"><div class="group-header">${projectBtn}</div><div class="repo-btns">${repoBtns}</div></div>`;
  }).join('');

  // Rules list
  const list = document.getElementById('dispatch-rules-list');
  if (!dispatchRulesData.length) {
    list.innerHTML = '<div style="color:var(--fg3);font-size:.82rem;padding:1rem 0">No dispatch rules configured. Click "+ Add Rule" to create one.</div>';
    return;
  }
  list.innerHTML = dispatchRulesData.map(r => renderRuleCard(r)).join('');
}

function renderRuleCard(rule) {
  const signalTags = ALL_SIGNALS.map(s => {
    const active = (rule.signals || []).includes(s);
    return `<span class="dispatch-signal-tag${active ? ' active' : ''}">${s}</span>`;
  }).filter((_, i) => (rule.signals || []).includes(ALL_SIGNALS[i])).join('');

  const condHtml = (rule.conditions || []).map(c => {
    const val = Array.isArray(c.value) ? c.value.join(', ') : String(c.value);
    return `<div class="dispatch-condition-row"><code>${escHtml(c.field)}</code> <span style="color:var(--accent)">${escHtml(c.op)}</span> <code>${escHtml(val)}</code></div>`;
  }).join('');

  const meta = [];
  if (rule.cooldown_hours) meta.push(`Cooldown: ${rule.cooldown_hours}h`);
  if (rule.dedup_field) meta.push(`Dedup: ${rule.dedup_field}`);
  if (rule.model) meta.push(`Model: ${rule.model.replace('claude-','')}`);
  if (rule.max_turns) meta.push(`Turns: ${rule.max_turns}`);
  if (rule.effort) meta.push(`Effort: ${rule.effort}`);

  return `<div class="dispatch-rule-card${rule.enabled === false ? ' disabled' : ''}">
    <div class="dispatch-rule-header">
      <input type="checkbox" ${rule.enabled !== false ? 'checked' : ''} onchange="toggleRuleEnabled('${rule.id}')" title="Enable/disable" style="accent-color:var(--accent)">
      <span class="rule-name">${escHtml(rule.name || 'Untitled')}</span>
      <span class="rule-meta">Project: <strong>${escHtml(rule.project || '*')}</strong></span>
      <span class="type-badge ${rule.action||'review'}">${escHtml(rule.action || 'review')}</span>
    </div>
    <div class="dispatch-signals">${signalTags}</div>
    ${condHtml ? `<div class="dispatch-conditions">${condHtml}</div>` : ''}
    <div class="dispatch-rule-footer">
      <span>${meta.join(' · ')}</span>
      <span class="rule-actions">
        <button onclick="openRuleEditor('${rule.id}')">Edit</button>
        <button onclick="duplicateRule('${rule.id}')">Dup</button>
        <button class="del" onclick="deleteRule('${rule.id}')">Del</button>
      </span>
    </div>
  </div>`;
}

async function toggleProjectPause(project) {
  const p = projectsData.find(x => x.name === project);
  if (!p || !p.repos) return;
  // Determine new state: pause if any repo is active
  const anyActive = p.repos.some(r => !_isRepoPaused(r));
  const pause = anyActive;
  await Promise.all(p.repos.map(r =>
    api(pause ? '/watch/pause' : '/watch/resume', { method: 'POST', body: { repo: r, pr: 0, route: 'forgebot' } })
  ));
  await loadGateway();
  showToast(`${project}: ${pause ? 'paused' : 'active'}`, pause ? 'orange' : 'green');
}

async function toggleRepoPause(repo) {
  const pause = !_isRepoPaused(repo);
  await api(pause ? '/watch/pause' : '/watch/resume', { method: 'POST', body: { repo, pr: 0, route: 'forgebot' } });
  await loadGateway();
  const shortName = repo.split('/').pop();
  showToast(`${shortName}: ${pause ? 'paused' : 'active'}`, pause ? 'orange' : 'green');
}

function _isRepoPaused(repo) {
  const w = (gwData?.watches || []).find(x => x.repo === repo && x.pr === 0 && x.route === 'forgebot');
  return w ? !!w.paused : false;
}

async function toggleRuleEnabled(id) {
  const rule = dispatchRulesData.find(r => r.id === id);
  if (rule) {
    rule.enabled = !(rule.enabled !== false);
    await api('/dispatch-rules', { method: 'POST', body: dispatchRulesData });
    renderListeners();
  }
}

function openRuleEditor(ruleId) {
  _ruleEditorJsonMode = false;
  let rule;
  if (ruleId) {
    rule = dispatchRulesData.find(r => r.id === ruleId);
    if (!rule) return;
    rule = JSON.parse(JSON.stringify(rule));
    _editingRuleId = ruleId;
    document.getElementById('rule-editor-title').textContent = 'Edit Rule';
  } else {
    rule = {
      id: crypto.randomUUID(),
      name: '',
      project: '*',
      signals: ['OPENED'],
      action: 'review',
      conditions: [],
      cooldown_hours: 4,
      dedup_field: 'head_sha',
      model: '',
      max_turns: 0,
      effort: '',
      enabled: true,
    };
    _editingRuleId = null;
    document.getElementById('rule-editor-title').textContent = 'New Rule';
  }
  _renderRuleEditorBody(rule);
  document.getElementById('rule-editor-overlay').classList.add('open');
}

function closeRuleEditor() {
  document.getElementById('rule-editor-overlay').classList.remove('open');
}

function _renderRuleEditorBody(rule) {
  const body = document.getElementById('rule-editor-body');
  body.dataset.rule = JSON.stringify(rule);

  if (_ruleEditorJsonMode) {
    body.innerHTML = `
      <div style="display:flex;justify-content:flex-end"><button class="btn-save" onclick="_toggleRuleJsonMode()" style="font-size:.7rem;padding:2px 8px">Visual</button></div>
      <textarea class="rule-json-editor" id="rule-json-editor">${escHtml(JSON.stringify(rule, null, 2))}</textarea>
    `;
    return;
  }

  const projectOpts = `<option value="*"${rule.project==='*'?' selected':''}>* (all)</option>` +
    projectsData.map(p => `<option value="${escHtml(p.name)}"${rule.project===p.name?' selected':''}>${escHtml(p.name)}</option>`).join('');

  const actionOpts = (actionsData.length ? actionsData : ALL_ACTIONS.map(a => ({id: a, label: a}))).map(a => {
    const id = a.id || a; const label = a.label || a;
    return `<option value="${id}"${rule.action===id?' selected':''}>${label} (${id})</option>`;
  }).join('');

  const signalChecks = ALL_SIGNALS.map(s =>
    `<label title="${SIGNAL_TOOLTIPS[s]||s}"><input type="checkbox" value="${s}" ${(rule.signals||[]).includes(s)?'checked':''}>${s}</label>`
  ).join('');

  const condRows = (rule.conditions || []).map((c, i) => _renderConditionRow(c, i)).join('');

  const effortOpts = ['','low','medium','high','xhigh','max'].map(e =>
    `<option value="${e}"${(rule.effort||'')===e?' selected':''}>${e || '(default)'}</option>`
  ).join('');

  const dedupOpts = ['','head_sha'].map(d =>
    `<option value="${d}"${(rule.dedup_field||'')===d?' selected':''}>${d || '(none)'}</option>`
  ).join('');

  body.innerHTML = `
    <div style="display:flex;justify-content:flex-end"><button class="btn-save" onclick="_toggleRuleJsonMode()" style="font-size:.7rem;padding:2px 8px">JSON</button></div>
    <div class="rule-editor-row">
      <label title="Human-readable name for this rule, shown in the listeners list.">Name</label>
      <input id="re-name" value="${escHtml(rule.name||'')}" placeholder="e.g. Review new PRs">
    </div>
    <div class="rule-editor-row">
      <label title="Which project this rule applies to. Use * to match all projects.">Project</label>
      <select id="re-project">${projectOpts}</select>
      <label style="min-width:auto;margin-left:.5rem" title="The action to execute when this rule triggers. Model/turns/effort from the action are used unless overridden below.">Action</label>
      <select id="re-action">${actionOpts}</select>
    </div>
    <div>
      <label style="font-size:.78rem;color:var(--fg2);font-weight:600;display:block;margin-bottom:.3rem" title="GitHub webhook signals that trigger this rule. The rule fires when any checked signal is received.">Signals</label>
      <div class="rule-editor-signals" id="re-signals">${signalChecks}</div>
    </div>
    <div>
      <div style="display:flex;gap:1rem;font-size:.78rem;color:var(--fg2);font-weight:600;margin-bottom:.3rem">
        <span title="PR data field to check. Dot paths like labels.name access nested arrays." style="min-width:120px">Field</span>
        <span title="Comparison operator. Available operators depend on the field type." style="min-width:80px">Operator</span>
        <span title="Expected value. For in/not_in, use comma-separated values.">Value</span>
      </div>
      <div class="rule-cond-list" id="re-conditions">${condRows}</div>
      <button onclick="_addConditionRow()" style="font-size:.72rem;padding:2px 8px;margin-top:.3rem;border:1px solid var(--bg3);background:var(--bg);color:var(--fg2);border-radius:3px;cursor:pointer">+ Add condition</button>
    </div>
    <div class="rule-editor-row">
      <label title="Minimum hours between dispatching the same action for the same PR. Prevents duplicate work. 0 = no cooldown.">Cooldown</label>
      <input id="re-cooldown" type="number" value="${rule.cooldown_hours||0}" style="width:60px" min="0"> <span style="font-size:.75rem;color:var(--fg3)">hours</span>
      <label style="min-width:auto;margin-left:.5rem" title="Skip dispatch if this PR field hasn't changed since the last job. Typically head_sha to avoid re-reviewing unchanged code. Empty = no dedup.">Dedup</label>
      <select id="re-dedup">${dedupOpts}</select>
    </div>
    <div class="rule-editor-row">
      <label title="Override the action's default model for this rule. Precedence: listener rule override > action default > system default.">Model</label>
      <input id="re-model" value="${escHtml(rule.model||'')}" placeholder="(use action default)" style="width:180px">
      <label style="min-width:auto;margin-left:.5rem" title="Override the action's default max turns. 0 = use action default.">Turns</label>
      <input id="re-turns" type="number" value="${rule.max_turns||0}" style="width:60px" min="0">
      <label style="min-width:auto;margin-left:.5rem" title="Override the action's default effort. Empty = use action default.">Effort</label>
      <select id="re-effort">${effortOpts}</select>
    </div>
    <div class="rule-editor-row">
      <label>Enabled</label>
      <input id="re-enabled" type="checkbox" ${rule.enabled!==false?'checked':''} style="accent-color:var(--accent)">
    </div>
  `;
}

function _renderConditionRow(cond, idx) {
  const fieldOpts = CONDITION_FIELDS.map(f =>
    `<option value="${f.value}"${cond.field===f.value?' selected':''}>${f.label}</option>`
  ).join('');

  const ftype = getFieldType(cond.field);
  const ops = getOpsForType(ftype);
  const opOpts = ops.map(o => `<option value="${o}"${cond.op===o?' selected':''}>${o}</option>`).join('');

  const val = Array.isArray(cond.value) ? cond.value.join(', ') : String(cond.value ?? '');

  return `<div class="rule-cond-item" data-idx="${idx}">
    <select onchange="_condFieldChanged(${idx},this.value)">${fieldOpts}</select>
    <select class="cond-op">${opOpts}</select>
    <input class="cond-val" value="${escHtml(val)}" placeholder="value (comma-separated for lists)">
    <button class="cond-remove" onclick="_removeConditionRow(${idx})">×</button>
  </div>`;
}

function _condFieldChanged(idx, field) {
  const row = document.querySelector(`.rule-cond-item[data-idx="${idx}"]`);
  if (!row) return;
  const ftype = getFieldType(field);
  const ops = getOpsForType(ftype);
  const opSel = row.querySelector('.cond-op');
  opSel.innerHTML = ops.map(o => `<option value="${o}">${o}</option>`).join('');
}

function _addConditionRow() {
  const list = document.getElementById('re-conditions');
  const idx = list.children.length;
  const cond = {field: 'author', op: 'eq', value: ''};
  list.insertAdjacentHTML('beforeend', _renderConditionRow(cond, idx));
}

function _removeConditionRow(idx) {
  const row = document.querySelector(`.rule-cond-item[data-idx="${idx}"]`);
  if (row) row.remove();
}

function _toggleRuleJsonMode() {
  const body = document.getElementById('rule-editor-body');
  const overlay = document.getElementById('rule-editor-overlay');
  if (_ruleEditorJsonMode) {
    try {
      const rule = JSON.parse(document.getElementById('rule-json-editor').value);
      _ruleEditorJsonMode = false;
      overlay.classList.remove('json-mode');
      _renderRuleEditorBody(rule);
    } catch(e) {
      showToast('Invalid JSON: ' + e.message, 'red');
    }
  } else {
    const rule = _collectRuleFromForm();
    _ruleEditorJsonMode = true;
    overlay.classList.add('json-mode');
    _renderRuleEditorBody(rule);
  }
}

function _collectRuleFromForm() {
  const body = document.getElementById('rule-editor-body');
  const base = JSON.parse(body.dataset.rule);

  const signals = [];
  document.querySelectorAll('#re-signals input:checked').forEach(cb => signals.push(cb.value));

  const conditions = [];
  document.querySelectorAll('.rule-cond-item').forEach(row => {
    const field = row.querySelector('select:first-child').value;
    const op = row.querySelector('.cond-op').value;
    let rawVal = row.querySelector('.cond-val').value.trim();
    const ftype = getFieldType(field);

    let value;
    if (['in','not_in'].includes(op) || ftype === 'array_path') {
      value = rawVal.split(',').map(v => v.trim()).filter(Boolean);
    } else if (ftype === 'boolean') {
      value = rawVal === 'true' || rawVal === '1';
    } else if (ftype === 'number' || ['count_eq','count_gt','count_lt','gt','lt'].includes(op)) {
      value = parseInt(rawVal, 10) || 0;
    } else {
      value = rawVal;
    }
    conditions.push({field, op, value});
  });

  return {
    id: base.id,
    name: document.getElementById('re-name')?.value || '',
    project: document.getElementById('re-project')?.value || '*',
    signals,
    action: document.getElementById('re-action')?.value || 'review',
    conditions,
    cooldown_hours: parseInt(document.getElementById('re-cooldown')?.value, 10) || 0,
    dedup_field: document.getElementById('re-dedup')?.value || '',
    model: document.getElementById('re-model')?.value || '',
    max_turns: parseInt(document.getElementById('re-turns')?.value, 10) || 0,
    effort: document.getElementById('re-effort')?.value || '',
    enabled: document.getElementById('re-enabled')?.checked !== false,
  };
}

async function saveRule() {
  let rule;
  if (_ruleEditorJsonMode) {
    try {
      rule = JSON.parse(document.getElementById('rule-json-editor').value);
    } catch(e) {
      showToast('Invalid JSON: ' + e.message, 'red');
      return;
    }
  } else {
    rule = _collectRuleFromForm();
  }
  if (!rule.id) rule.id = crypto.randomUUID();

  if (_editingRuleId) {
    const idx = dispatchRulesData.findIndex(r => r.id === _editingRuleId);
    if (idx >= 0) dispatchRulesData[idx] = rule;
    else dispatchRulesData.push(rule);
  } else {
    dispatchRulesData.push(rule);
  }

  await api('/dispatch-rules', { method: 'POST', body: dispatchRulesData });
  closeRuleEditor();
  renderListeners();
  showToast('Rule saved', 'green');
}

async function deleteRule(id) {
  if (!confirm('Delete this dispatch rule?')) return;
  dispatchRulesData = dispatchRulesData.filter(r => r.id !== id);
  await api('/dispatch-rules', { method: 'POST', body: dispatchRulesData });
  renderListeners();
  showToast('Rule deleted', 'green');
}

function duplicateRule(id) {
  const rule = dispatchRulesData.find(r => r.id === id);
  if (!rule) return;
  const dup = JSON.parse(JSON.stringify(rule));
  dup.id = crypto.randomUUID();
  dup.name = (dup.name || 'Rule') + ' (copy)';
  dispatchRulesData.push(dup);
  api('/dispatch-rules', { method: 'POST', body: dispatchRulesData }).then(() => {
    renderListeners();
    showToast('Rule duplicated', 'green');
  });
}

function renderRules() {
  const body = document.getElementById('rules-body');
  if (!body) return;
  const inputStyle = 'background:var(--bg);color:var(--fg);border:1px solid var(--bg3);border-radius:3px;padding:3px 6px';
  body.innerHTML = rulesData.map((r, i) => `<tr>
    <td><input value="${escHtml(r.project||'*')}" onchange="rulesData[${i}].project=this.value" style="${inputStyle};width:120px"></td>
    <td><select onchange="rulesData[${i}].type=this.value" style="${inputStyle}">
      ${['*','review','triage','fix','babysit','backport','merge','manual','cron'].map(t => `<option${r.type===t?' selected':''}>${t}</option>`).join('')}
    </select></td>
    <td><select onchange="rulesData[${i}].model=this.value" style="${inputStyle}">
      ${['',  ...modelsData.filter(m=>m.enabled).map(m=>m.id)].map(m => `<option value="${m}"${r.model===m?' selected':''}>${m||'(default)'}</option>`).join('')}
    </select></td>
    <td><select onchange="rulesData[${i}].effort=this.value" style="${inputStyle}">
      ${['','low','medium','high','xhigh','max'].map(e => `<option value="${e}"${(r.effort||'')===e?' selected':''}>${e||'(default)'}</option>`).join('')}
    </select></td>
    <td><input type="number" value="${r.max_turns||50}" onchange="rulesData[${i}].max_turns=+this.value" style="${inputStyle};width:70px"></td>
    <td style="white-space:nowrap">
      <button onclick="moveRule(${i},-1)" ${i===0?'disabled':''} style="background:var(--bg3);color:var(--fg);border:none;border-radius:3px;padding:3px 6px;cursor:pointer" title="Move up">&uarr;</button>
      <button onclick="moveRule(${i},1)" ${i===rulesData.length-1?'disabled':''} style="background:var(--bg3);color:var(--fg);border:none;border-radius:3px;padding:3px 6px;cursor:pointer" title="Move down">&darr;</button>
      <button onclick="rulesData.splice(${i},1);renderRules()" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem" title="Delete rule">&#10005;</button>
    </td>
  </tr>`).join('');
}
function moveRule(i, dir) {
  const j = i + dir;
  if (j < 0 || j >= rulesData.length) return;
  [rulesData[i], rulesData[j]] = [rulesData[j], rulesData[i]];
  renderRules();
}
function addRule() {
  rulesData.push({project:'*', type:'*', model:'claude-opus-4-6', effort:'high', max_turns:30});
  renderRules();
}
async function saveRules() {
  await api('/rules', { method: 'POST', body: rulesData });
  showToast('Rules saved', 'green');
}

let projectsConfigData = [];

function renderProjectsConfig() {
  const el = document.getElementById('projects-config');
  if (!el) return;
  projectsConfigData = projectsData.map(p => ({name: p.name, repos: [...(p.repos||[])]}));
  _renderProjectsConfigInner();
}

function _renderProjectsConfigInner() {
  const el = document.getElementById('projects-config');
  const inputStyle = 'background:var(--bg);color:var(--fg);border:1px solid var(--bg3);border-radius:3px;padding:3px 6px;font-size:.78rem';
  el.innerHTML = projectsConfigData.map((p, i) => `
    <div style="margin-bottom:.75rem;padding:.6rem;background:var(--bg);border:1px solid var(--bg3);border-radius:var(--radius)">
      <div style="display:flex;gap:.5rem;align-items:center;margin-bottom:.4rem">
        <input value="${escHtml(p.name)}" onchange="projectsConfigData[${i}].name=this.value" style="${inputStyle};font-weight:700;width:120px">
        <span style="font-size:.72rem;color:var(--fg3)">${p.repos.length} repos</span>
        <button onclick="projectsConfigData.splice(${i},1);_renderProjectsConfigInner()" style="margin-left:auto;background:var(--red);color:#fff;border:none;border-radius:3px;padding:2px 6px;cursor:pointer;font-size:.78rem" title="Remove project">&#10005;</button>
      </div>
      <div style="display:flex;flex-wrap:wrap;gap:.3rem;margin-bottom:.4rem">
        ${p.repos.map((r, j) => `<span style="display:inline-flex;align-items:center;gap:.25rem;background:var(--bg2);border:1px solid var(--bg3);border-radius:3px;padding:2px 6px;font-size:.75rem">
          <code>${escHtml(r)}</code>
          <button onclick="projectsConfigData[${i}].repos.splice(${j},1);_renderProjectsConfigInner()" style="background:none;border:none;color:var(--red);cursor:pointer;font-size:.8rem;padding:0">×</button>
        </span>`).join('')}
      </div>
      <div style="display:flex;gap:.3rem">
        <input id="new-repo-${i}" placeholder="owner/repo" style="${inputStyle};width:200px"
          onkeydown="if(event.key==='Enter'){addRepoToProject(${i})}">
        <button onclick="addRepoToProject(${i})" style="background:var(--bg3);color:var(--fg);border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.75rem">+ Add repo</button>
      </div>
    </div>
  `).join('') +
  `<button onclick="projectsConfigData.push({name:'new-project',repos:[]});_renderProjectsConfigInner()" style="background:var(--bg3);color:var(--fg);border:none;border-radius:var(--radius);padding:.4rem .8rem;cursor:pointer;font-size:.78rem;font-weight:600">+ Add project</button>`;
}

function addRepoToProject(i) {
  const input = document.getElementById('new-repo-' + i);
  const val = input.value.trim();
  if (val && val.includes('/')) {
    projectsConfigData[i].repos.push(val);
    input.value = '';
    _renderProjectsConfigInner();
  }
}

async function saveProjectsConfig() {
  await api('/projects', { method: 'POST', body: projectsConfigData });
  showToast('Projects saved — reload to refresh PR data', 'green');
  loadProjects();
}

// --- Notifications ---
let _notifReconnectDelay = 1000;  // backoff state for SSE reconnect

function initNotifications() {
  if ('Notification' in window && Notification.permission === 'default') {
    Notification.requestPermission();
  }
  _connectNotifSource();
}

function _connectNotifSource() {
  if (notifSource) { notifSource.close(); notifSource = null; }
  notifSource = new EventSource('/api/notifications');
  notifSource.onmessage = (e) => {
    _notifReconnectDelay = 1000;  // reset backoff on successful message
    try {
      const msg = JSON.parse(e.data);
      if (msg.event === 'notification') handleNotification(msg.data);
      if (msg.event === 'reload') location.reload();  // intentional: UI files changed on server
    } catch {}
  };
  notifSource.onerror = () => {
    // Connection lost (network blip, server restart) — reconnect with exponential backoff.
    // Do NOT reload the page here: a flaky connection would cause constant refreshes.
    // If the server restarted AND the UI files changed, the server will send a 'reload' event
    // once we reconnect, which will trigger location.reload() naturally.
    notifSource.close();
    notifSource = null;
    const delay = _notifReconnectDelay;
    _notifReconnectDelay = Math.min(_notifReconnectDelay * 2, 30000);  // cap at 30s
    setTimeout(_connectNotifSource, delay);
  };
}

function handleNotification(data) {
  const activePane = document.querySelector('.main-tab.active')?.dataset?.pane;

  if (data.type === 'session_finished') {
    const status = data.status === 'done' ? 'completed' : data.status === 'budget' ? 'ran out of turns' : data.status;
    const cost = data.cost_usd ? ` ($${data.cost_usd.toFixed(2)})` : '';
    const msg = `Session ${data.session_id} ${status}${cost}`;
    showToast(msg, data.status === 'done' ? 'green' : data.status === 'budget' ? 'purple' : 'red');
    if (document.hidden && Notification.permission === 'granted') {
      new Notification('ForgeBot', { body: msg, icon: '⚒️' });
    }
    loadSessions();
    loadJobs();
    updateHeaderStats();
  }

  if (data.type === 'job_enqueued' || data.type === 'job_started' || data.type === 'job_cancelled') {
    loadJobs();
    updateHeaderStats();
  }

  if (data.type === 'prs_updated') {
    if (activePane === 'projects') loadProjects();
  }

  if (data.type === 'cron_finished') {
    if (activePane === 'crons') loadCrons();
  }

  if (data.type === 'triage_updated') {
    if (activePane === 'triage') loadTriageState();
  }

  if (data.type === 'history_updated') {
    if (activePane === 'gateway') loadGwHistory();
  }
}

function showToast(message, color = 'accent') {
  const container = document.getElementById('toast-container');
  const toast = document.createElement('div');
  const colorMap = {green:'var(--green)', red:'var(--red)', purple:'var(--purple)', orange:'var(--orange)', yellow:'var(--yellow)'};
  const bg = colorMap[color] || 'var(--accent)';
  toast.style.cssText = `background:${bg};color:#0f172a;padding:.6rem 1rem;border-radius:var(--radius);font-size:.82rem;font-weight:600;animation:fadeIn .2s;max-width:350px`;
  toast.textContent = message;
  container.appendChild(toast);
  setTimeout(() => { toast.style.opacity = '0'; toast.style.transition = 'opacity .3s'; setTimeout(() => toast.remove(), 300); }, 5000);
}

// --- Models ---
let modelsData = [];

function renderModels(models) {
  modelsData = models;
  const el = document.getElementById('models-list');
  if (!el) return;
  const inputStyle = 'background:var(--bg);color:var(--fg);border:1px solid var(--bg3);border-radius:3px;padding:3px 6px;font-size:.78rem';
  el.innerHTML = `<table class="jobs-table" style="margin-bottom:.5rem">
    <thead><tr><th>Model ID</th><th>Label</th><th>Enabled</th><th></th></tr></thead>
    <tbody>${models.map((m, i) => `<tr style="${m.enabled?'':'opacity:.5'}">
      <td><input value="${escHtml(m.id)}" onchange="modelsData[${i}].id=this.value" style="${inputStyle};width:220px;font-family:monospace"></td>
      <td><input value="${escHtml(m.label||'')}" onchange="modelsData[${i}].label=this.value" style="${inputStyle};width:120px"></td>
      <td><input type="checkbox" ${m.enabled?'checked':''} onchange="modelsData[${i}].enabled=this.checked;renderModels(modelsData)"></td>
      <td style="display:flex;gap:.25rem">
        <button onclick="testModel('${escHtml(m.id)}',this)" style="background:var(--accent);color:#0f172a;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.72rem">Test</button>
        <button onclick="modelsData.splice(${i},1);renderModels(modelsData)" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem" title="Delete model">&#10005;</button>
      </td>
    </tr>`).join('')}</tbody>
  </table>
  <div style="display:flex;gap:.5rem">
    <button onclick="modelsData.push({id:'',label:'',enabled:true});renderModels(modelsData)" style="padding:3px 10px;background:var(--bg3);color:var(--fg);border:none;border-radius:4px;cursor:pointer;font-size:.75rem;font-weight:600">+ Add</button>
    <button onclick="saveModels()" style="padding:3px 10px;background:var(--accent);color:#0f172a;border:none;border-radius:4px;cursor:pointer;font-size:.75rem;font-weight:600">Save</button>
  </div>`;
}

async function saveModels() {
  await api('/models', { method: 'POST', body: modelsData });
  showToast('Models saved', 'green');
}

async function testModel(modelId, btn) {
  const orig = btn.textContent;
  btn.textContent = '...';
  btn.disabled = true;
  const r = await api('/models/test', { method: 'POST', body: { model: modelId } });
  btn.disabled = false;
  if (r.ok) {
    btn.textContent = 'OK';
    btn.style.background = 'var(--green)';
    showToast(modelId + ' — OK' + (r.cost_usd ? ` ($${r.cost_usd.toFixed(4)})` : ''), 'green');
  } else {
    btn.textContent = 'FAIL';
    btn.style.background = 'var(--red)';
    showToast(modelId + ' — ' + (r.error || 'failed'), 'red');
  }
  setTimeout(() => { btn.textContent = orig; btn.style.background = 'var(--accent)'; }, 3000);
}

async function saveGeneralSettings() {
  await api('/settings', { method: 'POST', body: {
    max_workers: +document.getElementById('sw-max-workers').value,
    coalesce_window: +document.getElementById('sw-coalesce').value,
    poll_interval: +document.getElementById('sw-poll').value,
  }});
  showToast('Settings saved', 'green');
}

async function saveEnv() {
  await api('/env', { method: 'POST', body: {
    content: document.getElementById('env-editor').value,
  }});
  showToast('.env saved — takes effect on next session', 'green');
}

// --- Crons ---
let cronsData = [];
async function loadCrons() {
  let crons, settings;
  try {
    [crons, settings] = await Promise.all([api('/crons'), api('/settings')]);
  } catch(e) { showToast('Failed to load crons', 'red'); return; }
  cronsData = crons;
  const enabled = crons.filter(c => c.enabled).length;
  const hdr = document.getElementById('cron-header');
  hdr.innerHTML = `
    <div class="queue-stat"><div class="val" style="color:var(--accent)">${crons.length}</div><div class="lbl">Total</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--green)">${enabled}</div><div class="lbl">Active</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--orange)">${crons.length - enabled}</div><div class="lbl">Paused</div></div>
    <button onclick="toggleGlobalPause()" style="margin-left:auto;padding:4px 12px;border:none;border-radius:4px;cursor:pointer;font-weight:600;font-size:.78rem;background:${settings.paused?'var(--green)':'var(--orange)'};color:#0f172a">${settings.paused?'&#9654; Resume':'&#9208; Pause All'}</button>
  `;
  const body = document.getElementById('cron-body');
  body.innerHTML = crons.map((c, i) => {
    const statusColor = c.last_status === 'done' ? 'var(--green)' : c.last_status === 'error' ? 'var(--red)' : c.last_status === 'running' ? 'var(--yellow)' : 'var(--fg3)';
    const enabledStyle = c.enabled ? '' : 'opacity:.5';
    const toggleLabel = c.enabled ? 'Pause' : 'Resume';
    const toggleColor = c.enabled ? 'var(--orange)' : 'var(--green)';
    const cmdDisplay = c.type === 'script'
      ? `<code style="font-size:.72rem">${escHtml(c.command||'')}</code>`
      : `<span style="font-size:.72rem">${escHtml((c.prompt||'').slice(0,60))}${(c.prompt||'').length>60?'...':''}</span>`;
    return `<tr style="${enabledStyle}">
      <td><strong><a href="javascript:void(0)" onclick="editCron(${i});return false" style="color:var(--fg);text-decoration:none" title="Edit">${escHtml(c.name)}</a></strong></td>
      <td><code style="font-size:.72rem">${escHtml(c.schedule)}</code></td>
      <td><span class="type-badge ${c.type==='script'?'backport':'babysit'}">${c.type}</span></td>
      <td>${cmdDisplay}</td>
      <td><span style="color:${statusColor};font-weight:600">${c.last_status||'—'}</span>
        ${c.running && c.pid ? `<span style="font-size:.65rem;color:var(--fg3)"> pid:${c.pid}</span>` : ''}
        ${c.last_error?`<span style="font-size:.65rem;color:var(--red)" title="${escHtml(c.last_error)}"> ⚠</span>`:''}
      </td>
      <td>${c.last_run ? formatAge(c.last_run) : '—'}</td>
      <td>${c.last_duration != null ? c.last_duration+'s' : '—'}</td>
      <td style="display:flex;gap:.25rem;flex-wrap:nowrap">
        ${c.running
          ? `<button onclick="killCron('${escHtml(c.name)}')" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.82rem" title="Kill running process">&#9209;</button>`
          : `<button onclick="triggerCron('${escHtml(c.name)}')" style="background:var(--accent);color:#0f172a;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.72rem" title="Run now">▶</button>`
        }
        <button onclick="showCronLogs('${escHtml(c.name)}')" style="background:var(--bg3);color:var(--fg);border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.72rem" title="View logs">Logs</button>
        <button onclick="toggleCron('${escHtml(c.name)}',${!c.enabled})" style="background:${toggleColor};color:#0f172a;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.72rem">${toggleLabel}</button>
        <button onclick="deleteCron('${escHtml(c.name)}')" style="background:var(--red);color:#fff;border:none;border-radius:3px;padding:3px 8px;cursor:pointer;font-size:.72rem">Del</button>
      </td>
    </tr>`;
  }).join('') || '<tr><td colspan="8" class="empty-state">No cron jobs configured</td></tr>';
}

let editingCron = null;

function openCronModal(cron) {
  editingCron = cron || null;
  const nameEl = document.getElementById('cr-name');
  if (cron) {
    nameEl.value = cron.name;
    nameEl.readOnly = false;
    nameEl.style.opacity = '';
    document.getElementById('cr-schedule').value = cron.schedule || '';
    document.getElementById('cr-type').value = cron.type || 'script';
    document.getElementById('cr-command').value = cron.command || '';
    document.getElementById('cr-prompt').value = cron.prompt || '';
    document.getElementById('cr-worktree').value = cron.worktree || '';
    document.getElementById('cr-cmd-row').style.display = cron.type === 'script' ? '' : 'none';
    document.getElementById('cr-prompt-row').style.display = cron.type === 'session' ? '' : 'none';
  } else {
    nameEl.readOnly = false;
    nameEl.style.opacity = '';
  }
  document.getElementById('cron-modal').classList.add('open');
}

function closeCronModal() {
  editingCron = null;
  document.getElementById('cron-modal').classList.remove('open');
  const nameEl = document.getElementById('cr-name');
  nameEl.readOnly = false;
  nameEl.style.opacity = '';
  ['cr-name','cr-schedule','cr-command','cr-prompt','cr-worktree'].forEach(id => {
    const el = document.getElementById(id); if(el) el.value = '';
  });
  document.getElementById('cr-type').value = 'script';
  document.getElementById('cr-cmd-row').style.display = '';
  document.getElementById('cr-prompt-row').style.display = 'none';
}

function editCron(idx) {
  const c = cronsData[idx];
  if (c) openCronModal(c);
}

async function saveCron() {
  const body = {
    name: document.getElementById('cr-name').value.trim(),
    schedule: document.getElementById('cr-schedule').value.trim(),
    type: document.getElementById('cr-type').value,
    command: document.getElementById('cr-command').value.trim(),
    prompt: document.getElementById('cr-prompt').value.trim(),
    worktree: document.getElementById('cr-worktree').value.trim(),
    enabled: true,
  };
  if (!body.name || !body.schedule) { showToast('Name and schedule required', 'red'); return; }
  if (editingCron && editingCron.name !== body.name) {
    body.rename_from = editingCron.name;
  }
  const r = await api('/crons', { method: 'POST', body });
  if (r.ok) { closeCronModal(); showToast(r.message, 'green'); loadCrons(); }
  else showToast(r.message || 'Failed', 'red');
}

async function triggerCron(name) {
  const r = await api('/crons/trigger', { method: 'POST', body: { name } });
  showToast(r.ok ? 'Triggered ' + name : (r.message||'Failed'), r.ok ? 'green' : 'red');
  setTimeout(loadCrons, 1000);
}

async function killCron(name) {
  if (!confirm('Kill running cron "' + name + '"?')) return;
  const r = await api('/crons/kill', { method: 'POST', body: { name } });
  showToast(r.ok ? r.message : (r.message||'Failed'), r.ok ? 'accent' : 'red');
  setTimeout(loadCrons, 1000);
}

async function toggleCron(name, enabled) {
  const r = await api('/crons/toggle', { method: 'POST', body: { name, enabled } });
  if (r.ok) { showToast(r.message, 'green'); loadCrons(); }
}

async function deleteCron(name) {
  if (!confirm('Delete cron job "' + name + '"?')) return;
  const r = await api('/crons/delete', { method: 'POST', body: { name } });
  if (r.ok) { showToast(r.message, 'accent'); loadCrons(); }
}

async function showCronLogs(name) {
  const logs = await api('/crons/' + encodeURIComponent(name) + '/logs');
  if (!logs.length) { showToast('No logs for ' + name, 'accent'); return; }
  let html = `<div class="popup-overlay" style="position:fixed;inset:0;background:rgba(0,0,0,.6);z-index:200;display:flex;align-items:center;justify-content:center" onclick="if(event.target===this)this.remove()">
    <div style="background:var(--bg2);border:1px solid var(--bg3);border-radius:var(--radius);width:700px;max-width:90vw;max-height:80vh;display:flex;flex-direction:column">
      <div style="padding:.75rem 1rem;border-bottom:1px solid var(--bg3);display:flex;justify-content:space-between;align-items:center">
        <strong>${escHtml(name)} — Logs</strong>
        <button onclick="this.closest('[style*=fixed]').remove()" style="background:var(--bg3);color:var(--fg);border:none;border-radius:3px;padding:3px 10px;cursor:pointer">Close</button>
      </div>
      <div style="flex:1;min-height:0;overflow-y:auto;padding:.5rem;border-bottom:1px solid var(--bg3)">
        <div id="cron-log-list">${logs.map(l => {
          const age = formatAge(l.ts);
          const sizeK = (l.size / 1024).toFixed(1);
          return `<div style="padding:.4rem .6rem;border-bottom:1px solid var(--bg3);display:flex;justify-content:space-between;align-items:center;cursor:pointer;font-size:.78rem" onclick="viewCronLog('${escHtml(l.path)}',this)">
            <span><code>${escHtml(l.name)}</code></span>
            <span style="color:var(--fg3)">${sizeK}K — ${age}</span>
          </div>`;
        }).join('')}</div>
      </div>
      <pre id="cron-log-content" style="display:none;flex:1;min-height:0;background:var(--bg);border:1px solid var(--bg3);border-radius:4px;padding:.6rem;font-size:.72rem;white-space:pre-wrap;overflow-y:auto;margin:.5rem"></pre>
    </div>
  </div>`;
  document.body.insertAdjacentHTML('beforeend', html);
}

async function viewCronLog(path, el) {
  const data = await api('/cron-log?path=' + encodeURIComponent(path));
  if (data.content !== undefined) {
    const pre = el.closest('[style*=fixed]').querySelector('#cron-log-content');
    pre.textContent = data.content;
    pre.style.display = 'block';
  } else {
    showToast('Log not found', 'red');
  }
}

// --- Triage ---
async function loadTriageState() {
  const [state, globalSettings] = await Promise.all([
    api('/state/jira'),
    api('/settings'),
  ]);
  const triaged = state.triaged_issues || {};
  const keys = Object.keys(triaged);
  const empty = document.getElementById('triage-empty');
  const table = document.getElementById('triage-table');

  if (!keys.length) {
    empty.style.display = '';
    table.style.display = 'none';
    document.getElementById('triage-verdicts').innerHTML = '';
    document.getElementById('triage-header').innerHTML = '';
    document.getElementById('triage-scan-age').textContent = '';
    document.getElementById('triage-reconcile-age').textContent = '';
    return;
  }
  empty.style.display = 'none';
  table.style.display = '';

  // Verdict counts
  const counts = {};
  let dispatched = 0, withPR = 0, staleCount = 0;
  keys.forEach(k => {
    const e = triaged[k];
    const v = e.verdict || 'UNKNOWN';
    counts[v] = (counts[v] || 0) + 1;
    if (e.dispatched) dispatched++;
    if (e.pr_url || e.resolved_pr) withPR++;
    if (e.stale) staleCount++;
  });
  const vcols = {ACTIONABLE:'var(--orange)',SKIP:'var(--fg3)',NOT_A_BUG:'var(--blue)',
    DUPLICATE:'var(--purple)',TOO_LARGE:'var(--red)',NEEDS_INFO:'var(--yellow)',
    ALREADY_FIXED:'var(--green)',RESOLVED:'var(--green)',UNKNOWN:'var(--fg3)'};

  // Header stats
  const settings = state.settings || {};
  const maxSlots = settings.max_in_progress || 7;
  const actionable = counts['ACTIONABLE'] || 0;
  const pending = keys.filter(k => triaged[k].verdict === 'ACTIONABLE' && !triaged[k].dispatched).length;
  const resolved = counts['RESOLVED'] || 0;
  document.getElementById('triage-header').innerHTML = `
    <div class="queue-stat"><div class="val" style="color:var(--accent)">${keys.length}</div><div class="lbl">Triaged</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--orange)">${pending}</div><div class="lbl">Pending</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--yellow)">${dispatched}</div><div class="lbl">Dispatched</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--blue)">${withPR}</div><div class="lbl">With PR</div></div>
    <div class="queue-stat"><div class="val" style="color:var(--green)">${resolved}</div><div class="lbl">Resolved</div></div>
    ${staleCount ? `<div class="queue-stat"><div class="val" style="color:var(--red)">${staleCount}</div><div class="lbl">Stale</div></div>` : ''}
    <div class="queue-stat"><div class="val">${pending}/${maxSlots}</div><div class="lbl">Slots</div></div>
    <button onclick="toggleGlobalPause()" style="margin-left:auto;padding:4px 12px;border:none;border-radius:4px;cursor:pointer;font-weight:600;font-size:.78rem;background:${globalSettings.paused?'var(--green)':'var(--orange)'};color:#0f172a">${globalSettings.paused?'&#9654; Resume':'&#9208; Pause All'}</button>
  `;

  // Verdict pills
  document.getElementById('triage-verdicts').innerHTML =
    Object.entries(counts).sort((a,b) => b[1]-a[1]).map(([v,n]) =>
      `<span style="padding:3px 10px;border-radius:12px;font-size:.72rem;font-weight:600;border:1px solid ${vcols[v]||'var(--fg3)'};color:${vcols[v]||'var(--fg3)'}">${v} ${n}</span>`
    ).join('');

  // Age labels inside buttons
  const reconcileAge = state.last_reconcile ? formatAge(new Date(state.last_reconcile).getTime()/1000) : 'never';
  document.getElementById('triage-reconcile-age').textContent = reconcileAge;
  const triageTimestamps = keys.map(k => triaged[k].triaged_at).filter(Boolean);
  const lastTriageAge = triageTimestamps.length
    ? formatAge(Math.max(...triageTimestamps.map(t => new Date(t).getTime()/1000)))
    : 'never';
  document.getElementById('triage-scan-age').textContent = lastTriageAge;

  // Sort: ACTIONABLE first, then by triaged_at desc
  const vorder = {ACTIONABLE:0,NEEDS_INFO:1,TOO_LARGE:2,DUPLICATE:3,NOT_A_BUG:4,ALREADY_FIXED:5,RESOLVED:6,SKIP:7};
  const sorted = keys.sort((a,b) => {
    const va = vorder[triaged[a].verdict] ?? 8, vb = vorder[triaged[b].verdict] ?? 8;
    if (va !== vb) return va - vb;
    return (triaged[b].triaged_at || '').localeCompare(triaged[a].triaged_at || '');
  });

  const jiraBase = 'https://issues.apache.org/jira/browse/';
  document.getElementById('triage-body').innerHTML = sorted.map(key => {
    const e = triaged[key];
    const vc = vcols[e.verdict] || 'var(--fg3)';
    const age = e.triaged_at ? formatAge(new Date(e.triaged_at).getTime()/1000) : '—';
    const dispAge = e.dispatched_at ? formatAge(new Date(e.dispatched_at).getTime()/1000) : (e.dispatched ? 'yes' : '—');
    const dispStyle = e.dispatched ? 'color:var(--yellow)' : 'color:var(--fg3)';
    const prLink = (() => {
      const url = e.resolved_pr || e.pr_url;
      if (!url) return '—';
      const pm = url.match(/github\.com\/([^/]+\/[^/]+)\/pull\/(\d+)/);
      const color = e.resolved_pr ? 'var(--green)' : 'var(--blue)';
      if (pm) return `<a href="#${pm[1]}/prs/${pm[2]}" style="color:${color}">#${pm[2]}</a>`;
      return `<a href="${escHtml(url)}" target="_blank" style="color:${color}">PR</a>`;
    })();
    const staleFlag = e.stale ? ` <span style="color:var(--red);font-size:.65rem" title="${escHtml(e.stale_reason||'')}">⚠ stale</span>` : '';
    const jobCell = (() => {
      if (!e.job_status) return '—';
      const colors = {queued:'var(--fg3)',running:'var(--yellow)',done:'var(--green)',error:'var(--red)',budget:'var(--orange)'};
      const c = colors[e.job_status] || 'var(--fg3)';
      let label = e.job_status;
      const needsInput = e.stop_reason === 'needs_input';
      if (needsInput) label = '⏳ input';
      const cost = e.job_cost ? ` $${e.job_cost.toFixed(2)}` : '';
      const color = needsInput ? 'var(--purple)' : c;
      if (e.session_id) return `<a href="#chat/${e.session_id}" onclick="selectSession('${e.session_id}');switchMainTab(document.querySelector('[data-pane=chat]'));return false" style="color:${color};font-weight:600;font-size:.72rem">${label}</a><span style="color:var(--fg3);font-size:.65rem">${cost}</span>`;
      return `<span style="color:${color};font-weight:600;font-size:.72rem">${label}</span><span style="color:var(--fg3);font-size:.65rem">${cost}</span>`;
    })();
    const actions = e.verdict === 'ACTIONABLE'
      ? `<button onclick="redispatchTriageIssue('${escHtml(key)}')" style="padding:2px 8px;border:1px solid var(--orange);background:transparent;color:var(--orange);border-radius:3px;cursor:pointer;font-size:.7rem;font-weight:600">${e.dispatched ? '&#8635; Redispatch' : '&#9654; Dispatch'}</button>`
      : '';
    return `<tr>
      <td><a href="${jiraBase}${escHtml(key)}" target="_blank" style="color:var(--blue)">${escHtml(key)}</a></td>
      <td style="max-width:300px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${escHtml(e.reason||e.summary||'')}">${escHtml(e.summary || e.reason || '—')}${staleFlag}</td>
      <td><span style="color:${vc};font-weight:600">${escHtml(e.verdict||'?')}</span></td>
      <td>${escHtml(e.priority||'—')}</td>
      <td style="font-size:.72rem">${escHtml(e.components||'—')}</td>
      <td style="color:var(--fg3)">${age}</td>
      <td style="${dispStyle}">${dispAge}</td>
      <td>${jobCell}</td>
      <td>${prLink}</td>
      <td>${actions}</td>
    </tr>`;
  }).join('');
}

async function redispatchTriageIssue(key) {
  if (!confirm(`Redispatch fix job for ${key}?`)) return;
  const r = await api('/triage/redispatch', {method:'POST', body:{key}});
  showToast(r.message || r.error || 'Done', r.ok ? 'green' : 'red');
  loadTriageState();
}

async function runTriageScan() {
  const r = await api('/triage/scan', {method:'POST'});
  showToast(r.message || r.error || 'Done', r.ok ? 'green' : 'red');
  setTimeout(() => loadTriageState(), 5000);
}

async function runTriageReconcile() {
  const r = await api('/triage/reconcile', {method:'POST'});
  showToast(r.message || r.error || 'Done', r.ok ? 'green' : 'red');
  setTimeout(() => loadTriageState(), 2000);
}

// --- File Explorer ---
let feRoot = 'scripts';
let feTree = [];
let feActiveFile = null;
let feExpandedDirs = new Set(['claude/skills', 'claude/skills/oss-helper']);

function setFileRoot(root, el) {
  feRoot = root;
  document.querySelectorAll('.fe-root-tab').forEach(t => t.classList.remove('active'));
  if (el) el.classList.add('active');
  loadFileExplorer();
}

async function loadFileExplorer() {
  try {
    feTree = await api('/files?dir=' + feRoot);
  } catch { feTree = []; }
  renderFileTree();
}

function renderFileTree() {
  const el = document.getElementById('fe-tree');
  if (!el) return;
  el.innerHTML = _renderTreeNodes(feTree, 0);
}

function _renderTreeNodes(nodes, depth) {
  return nodes.map(n => {
    const indent = 'padding-left:' + (8 + depth * 16) + 'px';
    const isActive = feActiveFile && feActiveFile.path === n.path;
    if (n.type === 'dir') {
      const expanded = feExpandedDirs.has(n.path);
      const toggle = expanded ? '&#9662;' : '&#9656;';
      const children = expanded && n.children ? _renderTreeNodes(n.children, depth + 1) : '';
      return `<div class="tree-item${isActive?' active':''}" style="${indent}" onclick="feToggleDir('${escHtml(n.path)}')">
        <span class="tree-toggle">${toggle}</span>
        <span class="tree-icon">&#128193;</span>
        <span class="tree-name">${escHtml(n.name)}</span>
      </div>${children}`;
    }
    const icon = n.name.endsWith('.md') ? '&#128196;' : n.name.endsWith('.sh') || n.name.endsWith('.py') ? '&#128220;' : '&#128196;';
    const sizeK = n.size != null ? `<span style="font-size:.65rem;color:var(--fg3);margin-left:auto">${(n.size/1024).toFixed(1)}K</span>` : '';
    return `<div class="tree-item${isActive?' active':''}" style="${indent}" onclick="feSelectFile('${escHtml(n.path)}')">
      <span class="tree-toggle"></span>
      <span class="tree-icon">${icon}</span>
      <span class="tree-name">${escHtml(n.name)}</span>
      ${sizeK}
    </div>`;
  }).join('');
}

function feToggleDir(path) {
  if (feExpandedDirs.has(path)) feExpandedDirs.delete(path);
  else feExpandedDirs.add(path);
  renderFileTree();
}

async function feSelectFile(path) {
  const data = await api('/files/content?path=' + encodeURIComponent(path));
  if (data.content === undefined) { showToast('Cannot read file', 'red'); return; }
  feActiveFile = { path, content: data.content, original: data.content };
  renderFileTree();
  renderFileEditor();
}

function renderFileEditor() {
  const el = document.getElementById('fe-editor');
  if (!el || !feActiveFile) {
    if (el) el.innerHTML = '<div style="display:flex;align-items:center;justify-content:center;height:100%;color:var(--fg3);font-size:.85rem">Select a file to edit</div>';
    return;
  }
  const f = feActiveFile;
  const isMd = f.path.endsWith('.md');
  const isSkill = isMd && f.path.startsWith('claude/skills/');

  let frontmatterHtml = '';
  let bodyContent = f.content;

  if (isSkill && f.content.startsWith('---')) {
    const parsed = parseFrontmatter(f.content);
    if (parsed) {
      bodyContent = parsed.body;
      const fm = parsed.fields;
      frontmatterHtml = `<div class="fe-frontmatter">
        <div style="font-size:.7rem;font-weight:600;color:var(--fg3);margin-bottom:.2rem">Frontmatter</div>
        <div class="fe-fm-row">
          <label>name</label>
          <input id="fe-fm-name" value="${escHtml(fm.name||'')}" placeholder="skill-name">
        </div>
        <div class="fe-fm-row">
          <label>description</label>
          <textarea id="fe-fm-description" rows="2" placeholder="Short description...">${escHtml(fm.description||'')}</textarea>
        </div>
        <div class="fe-fm-row">
          <label>user-invocable</label>
          <input type="checkbox" id="fe-fm-invocable" ${fm['user-invocable']==='true'||fm['user-invocable']===true?'checked':''} style="width:auto">
        </div>
        ${Object.entries(fm).filter(([k])=>!['name','description','user-invocable'].includes(k)).map(([k,v])=>
          `<div class="fe-fm-row"><label>${escHtml(k)}</label><input id="fe-fm-extra-${escHtml(k)}" value="${escHtml(String(v))}"></div>`
        ).join('')}
      </div>`;
    }
  }

  el.innerHTML = `
    <div class="file-editor-header">
      <span class="file-path">${escHtml(f.path)}</span>
    </div>
    <div class="file-editor-body">
      ${frontmatterHtml}
      <textarea id="fe-content">${escHtml(bodyContent)}</textarea>
    </div>
    <div class="fe-actions">
      <button onclick="feSave()" style="background:var(--accent);color:#0f172a">Save</button>
      <button onclick="feRename()" style="background:var(--bg3);color:var(--fg)">Rename</button>
      <button onclick="feDelete()" style="background:var(--red);color:#fff" title="Delete file">&#10005; Delete</button>
    </div>`;
}

function parseFrontmatter(content) {
  if (!content.startsWith('---')) return null;
  const end = content.indexOf('---', 3);
  if (end < 0) return null;
  const fmBlock = content.substring(3, end).trim();
  const body = content.substring(end + 3).trimStart();
  const fields = {};
  let currentKey = null;
  for (const line of fmBlock.split('\n')) {
    const m = line.match(/^([a-zA-Z0-9_-]+):\s*(.*)$/);
    if (m) {
      currentKey = m[1];
      let val = m[2].trim();
      if (val === '>') val = '';
      fields[currentKey] = val;
    } else if (currentKey && line.match(/^\s+/)) {
      fields[currentKey] = ((fields[currentKey]||'') + ' ' + line.trim()).trim();
    }
  }
  return { fields, body };
}

function buildFrontmatter() {
  const nameEl = document.getElementById('fe-fm-name');
  if (!nameEl) return null;
  const fields = {
    name: nameEl.value,
    description: document.getElementById('fe-fm-description')?.value || '',
    'user-invocable': document.getElementById('fe-fm-invocable')?.checked || false,
  };
  document.querySelectorAll('[id^="fe-fm-extra-"]').forEach(el => {
    const key = el.id.replace('fe-fm-extra-', '');
    fields[key] = el.value;
  });
  let fm = '---\n';
  for (const [k, v] of Object.entries(fields)) {
    if (v === '' || v === false) continue;
    if (typeof v === 'boolean') fm += `${k}: ${v}\n`;
    else if (String(v).length > 60) fm += `${k}: >\n  ${v}\n`;
    else fm += `${k}: ${v}\n`;
  }
  fm += '---\n\n';
  return fm;
}

async function feSave() {
  if (!feActiveFile) return;
  let content = document.getElementById('fe-content')?.value || '';
  const fm = buildFrontmatter();
  if (fm) content = fm + content;
  const r = await api('/files/content', { method: 'POST', body: { path: feActiveFile.path, content } });
  if (r.ok) {
    feActiveFile.content = content;
    feActiveFile.original = content;
    showToast('Saved: ' + feActiveFile.path, 'green');
  } else {
    showToast(r.message || 'Save failed', 'red');
  }
}

async function feRename() {
  if (!feActiveFile) return;
  const newName = prompt('New name:', feActiveFile.path);
  if (!newName || newName === feActiveFile.path) return;
  const r = await api('/files/rename', { method: 'POST', body: { old_path: feActiveFile.path, new_path: newName } });
  if (r.ok) {
    showToast('Renamed', 'green');
    feActiveFile = null;
    renderFileEditor();
    loadFileExplorer();
  } else {
    showToast(r.message || 'Rename failed', 'red');
  }
}

async function feDelete() {
  if (!feActiveFile) return;
  if (!confirm('Delete ' + feActiveFile.path + '?')) return;
  const r = await api('/files/delete', { method: 'POST', body: { path: feActiveFile.path } });
  if (r.ok) {
    showToast('Deleted', 'accent');
    feActiveFile = null;
    renderFileEditor();
    loadFileExplorer();
  } else {
    showToast(r.message || 'Delete failed', 'red');
  }
}

async function feNewFile() {
  const name = prompt('File path (relative to ' + feRoot + '/):', feRoot + '/new-file.md');
  if (!name) return;
  const r = await api('/files/create', { method: 'POST', body: { path: name, type: 'file' } });
  if (r.ok) { showToast('Created', 'green'); loadFileExplorer(); feSelectFile(name); }
  else showToast(r.message || 'Failed', 'red');
}

async function feNewFolder() {
  const name = prompt('Folder path (relative to ' + feRoot + '/):', feRoot + '/new-folder');
  if (!name) return;
  const r = await api('/files/create', { method: 'POST', body: { path: name, type: 'dir' } });
  if (r.ok) { showToast('Created', 'green'); feExpandedDirs.add(name); loadFileExplorer(); }
  else showToast(r.message || 'Failed', 'red');
}

// --- Sidebar resizer ---
{
  const resizer = document.getElementById('chat-resizer');
  const sidebar = document.querySelector('.chat-sidebar');
  let startX, startW;
  resizer.addEventListener('mousedown', (e) => {
    startX = e.clientX;
    startW = sidebar.offsetWidth;
    resizer.classList.add('dragging');
    const onMove = (e) => {
      const w = Math.max(150, Math.min(600, startW + e.clientX - startX));
      sidebar.style.width = w + 'px';
    };
    const onUp = () => {
      resizer.classList.remove('dragging');
      document.removeEventListener('mousemove', onMove);
      document.removeEventListener('mouseup', onUp);
    };
    document.addEventListener('mousemove', onMove);
    document.addEventListener('mouseup', onUp);
    e.preventDefault();
  });
}

// --- Unblock modal ---

function openUnblockModal(jobId, blockerMsg) {
  const overlay = document.getElementById('unblock-modal');
  if (!overlay) return;
  document.getElementById('unblock-job-id').value = jobId;
  document.getElementById('unblock-blocker-msg').textContent = blockerMsg || '(no message)';
  document.getElementById('unblock-response').value = '';
  overlay.classList.add('open');
  setTimeout(() => document.getElementById('unblock-response').focus(), 50);
}

function closeUnblockModal() {
  document.getElementById('unblock-modal')?.classList.remove('open');
}

async function submitUnblock() {
  const jobId = parseInt(document.getElementById('unblock-job-id').value, 10);
  const response = document.getElementById('unblock-response').value.trim();
  if (!response) { showToast('Response is required', 'orange'); return; }
  const btn = document.querySelector('#unblock-modal .btn-submit');
  if (btn) { btn.disabled = true; btn.textContent = 'Unblocking…'; }
  try {
    const r = await api('/jobs/unblock', { method: 'POST', body: JSON.stringify({ job_id: jobId, response }) });
    if (r.ok) {
      showToast(`Job #${jobId} unblocked — session ${r.session_id}`, 'green');
      closeUnblockModal();
      loadJobs();
    } else {
      showToast(r.error || 'Failed to unblock', 'red');
    }
  } catch(e) {
    showToast('Error: ' + e.message, 'red');
  } finally {
    if (btn) { btn.disabled = false; btn.textContent = 'Send response'; }
  }
}

// --- Command Palette (Ctrl+K) ---

let _cmdPaletteActive = false;
let _cmdPaletteIdx = 0;
let _cmdPaletteItems = [];  // flat list of { el, action }

function openCmdPalette() {
  const overlay = document.getElementById('cmd-palette-overlay');
  if (!overlay) return;
  overlay.classList.add('open');
  _cmdPaletteActive = true;
  const inp = document.getElementById('cmd-palette-input');
  inp.value = '';
  _cmdPaletteSearch('');
  setTimeout(() => inp.focus(), 30);
}

function closeCmdPalette() {
  const overlay = document.getElementById('cmd-palette-overlay');
  overlay?.classList.remove('open');
  _cmdPaletteActive = false;
}

/** Fuzzy highlight: wrap matching chars in <mark> */
function _cmdHighlight(text, q) {
  if (!q) return escHtml(text);
  const lc = text.toLowerCase();
  const lq = q.toLowerCase();
  let out = '', qi = 0, inMark = false;
  for (let i = 0; i < text.length; i++) {
    const inMatch = qi < lq.length && lc[i] === lq[qi];
    if (inMatch && !inMark) { out += '<mark>'; inMark = true; }
    if (!inMatch && inMark) { out += '</mark>'; inMark = false; }
    out += escHtml(text[i]);
    if (inMatch) qi++;
  }
  if (inMark) out += '</mark>';
  return out;
}

/** Fuzzy score: consecutive matches score highest, then coverage. */
function _cmdScore(text, q) {
  if (!q) return 1;
  const lc = text.toLowerCase(), lq = q.toLowerCase();
  let score = 0, qi = 0, lastMatch = -2, consecutive = 0;
  for (let i = 0; i < lc.length; i++) {
    if (qi < lq.length && lc[i] === lq[qi]) {
      consecutive = i === lastMatch + 1 ? consecutive + 2 : 1;
      score += consecutive;
      lastMatch = i;
      qi++;
    }
  }
  return qi === lq.length ? score : 0;  // 0 = no match
}

function _cmdPaletteSearch(q) {
  q = (q || '').trim();
  const lq = q.toLowerCase();
  const results = document.getElementById('cmd-palette-results');
  if (!results) return;

  const sections = [];

  // ── PRs ──────────────────────────────────────────────
  const prsData = [];
  try {
    const allPRs = getActivePRs();
    for (const pr of allPRs) {
      const haystack = `${pr.title} #${pr.number} ${pr.author} ${pr.repo}`;
      const score = _cmdScore(haystack, lq);
      if (!q || score > 0) {
        prsData.push({ pr, score });
      }
    }
  } catch(e) {}
  prsData.sort((a, b) => b.score - a.score);
  if (prsData.length) {
    const items = prsData.slice(0, 8).map(({ pr }) => {
      const icon = pr.ci === 'failure' ? '🔴' : pr.ci === 'success' ? '🟢' : '📋';
      const repo = (pr.repo || '').split('/').pop();
      return {
        html: `<div class="cmd-item" data-idx>
          <span class="cmd-item-icon">${icon}</span>
          <div class="cmd-item-main">
            <div class="cmd-item-title">${_cmdHighlight(pr.title, q)}</div>
            <div class="cmd-item-meta">${escHtml(repo)} · #${pr.number} · ${escHtml(pr.author)}</div>
          </div>
          <span class="cmd-item-badge">${pr.state || 'open'}</span>
        </div>`,
        action: () => { closeCmdPalette(); navigateTo('pr', pr.repo, pr.number); }
      };
    });
    sections.push({ label: 'Pull Requests', items });
  }

  // ── Jobs ─────────────────────────────────────────────
  const jobsData = [];
  try {
    for (const j of (_jobsAll || [])) {
      const haystack = `${j.type} ${j.repo} ${j.pr || ''} ${j.signal || ''} ${j.status}`;
      const score = _cmdScore(haystack, lq);
      if (!q || score > 0) jobsData.push({ j, score });
    }
  } catch(e) {}
  jobsData.sort((a, b) => b.score - a.score);
  if (jobsData.length) {
    const items = jobsData.slice(0, 5).map(({ j }) => {
      const icon = j.status === 'running' ? '⚙' : j.status === 'done' ? '✓' : j.status === 'failed' ? '✗' : '·';
      const meta = [j.repo, j.pr ? `#${j.pr}` : null, j.signal].filter(Boolean).join(' · ');
      return {
        html: `<div class="cmd-item" data-idx>
          <span class="cmd-item-icon">${icon}</span>
          <div class="cmd-item-main">
            <div class="cmd-item-title">${_cmdHighlight(j.type, q)}</div>
            <div class="cmd-item-meta">${escHtml(meta)}</div>
          </div>
          <span class="cmd-item-badge">${escHtml(j.status)}</span>
        </div>`,
        action: () => { closeCmdPalette(); _deskNavGlobal('jobs'); }
      };
    });
    sections.push({ label: 'Jobs', items });
  }

  // ── Sessions ──────────────────────────────────────────
  const sessionsData = [];
  try {
    for (const s of (sessions || [])) {
      const title = s.title || s.id;
      const haystack = `${title} ${s.repo || ''} ${s.status || ''}`;
      const score = _cmdScore(haystack, lq);
      if (!q || score > 0) sessionsData.push({ s, score });
    }
  } catch(e) {}
  sessionsData.sort((a, b) => b.score - a.score);
  if (sessionsData.length) {
    const items = sessionsData.slice(0, 5).map(({ s }) => {
      const icon = s.status === 'running' ? '💬' : s.status === 'done' ? '✓' : '·';
      const title = s.title || s.id;
      return {
        html: `<div class="cmd-item" data-idx>
          <span class="cmd-item-icon">${icon}</span>
          <div class="cmd-item-main">
            <div class="cmd-item-title">${_cmdHighlight(title, q)}</div>
            <div class="cmd-item-meta">${escHtml(s.repo || '')}</div>
          </div>
          <span class="cmd-item-badge">${escHtml(s.status || '')}</span>
        </div>`,
        action: () => { closeCmdPalette(); selectSession(s.id); }
      };
    });
    sections.push({ label: 'Sessions', items });
  }

  // ── Quick nav ─────────────────────────────────────────
  const navItems = [
    { label: 'Jobs queue', icon: '⚙', action: () => _deskNavGlobal('jobs') },
    { label: 'Gateway listeners', icon: '🔗', action: () => _deskNavGlobal('gateway') },
    { label: 'Cron jobs', icon: '⏱', action: () => _deskNavGlobal('crons') },
    { label: 'Costs', icon: '💰', action: () => _deskNavGlobal('costs') },
    { label: 'Worktrees', icon: '🌿', action: () => _deskNavGlobal('worktrees') },
    { label: 'Settings', icon: '⚙', action: () => _deskNavGlobal('settings') },
  ].filter(n => !q || _cmdScore(n.label, lq) > 0);

  if (navItems.length && !prsData.length && !jobsData.length && !sessionsData.length) {
    const items = navItems.map(n => ({
      html: `<div class="cmd-item" data-idx>
        <span class="cmd-item-icon">${n.icon}</span>
        <div class="cmd-item-main"><div class="cmd-item-title">${_cmdHighlight(n.label, q)}</div></div>
      </div>`,
      action: () => { closeCmdPalette(); n.action(); }
    }));
    sections.push({ label: 'Navigate to', items });
  }

  // Render
  if (!sections.length) {
    results.innerHTML = '';  // triggers :empty::after
    _cmdPaletteItems = [];
    _cmdPaletteIdx = 0;
    return;
  }

  _cmdPaletteItems = [];
  let html = '';
  for (const { label, items } of sections) {
    html += `<div class="cmd-group-label">${escHtml(label)}</div>`;
    for (const item of items) {
      const idx = _cmdPaletteItems.length;
      _cmdPaletteItems.push(item.action);
      html += item.html.replace('data-idx', `data-idx="${idx}" onclick="_cmdPaletteActivate(${idx})"`);
    }
  }
  results.innerHTML = html;
  _cmdPaletteIdx = 0;
  _cmdPaletteHighlight();
}

function _cmdPaletteHighlight() {
  const items = document.querySelectorAll('#cmd-palette-results .cmd-item');
  items.forEach((el, i) => el.classList.toggle('active', i === _cmdPaletteIdx));
  if (items[_cmdPaletteIdx]) items[_cmdPaletteIdx].scrollIntoView({ block: 'nearest' });
}

function _cmdPaletteKey(e) {
  if (e.key === 'ArrowDown') {
    e.preventDefault();
    _cmdPaletteIdx = Math.min(_cmdPaletteIdx + 1, _cmdPaletteItems.length - 1);
    _cmdPaletteHighlight();
  } else if (e.key === 'ArrowUp') {
    e.preventDefault();
    _cmdPaletteIdx = Math.max(_cmdPaletteIdx - 1, 0);
    _cmdPaletteHighlight();
  } else if (e.key === 'Enter') {
    e.preventDefault();
    _cmdPaletteActivate(_cmdPaletteIdx);
  } else if (e.key === 'Escape') {
    closeCmdPalette();
  }
}

function _cmdPaletteActivate(idx) {
  const fn = _cmdPaletteItems[idx];
  if (fn) fn();
}

// --- Global keyboard shortcuts ---
document.addEventListener('keydown', (e) => {
  // Ctrl+K / Cmd+K — command palette
  if ((e.ctrlKey || e.metaKey) && e.key === 'k') {
    e.preventDefault();
    if (_cmdPaletteActive) closeCmdPalette();
    else openCmdPalette();
    return;
  }
  if (e.key === 'Escape') {
    if (_cmdPaletteActive) { closeCmdPalette(); return; }
    document.querySelectorAll('.modal-overlay.open').forEach(m => m.classList.remove('open'));
    document.querySelectorAll('.popup-overlay').forEach(m => m.remove());
  }
});

window.addEventListener('beforeunload', () => {
  if (eventSource) { eventSource.close(); eventSource = null; }
  if (notifSource) { notifSource.close(); notifSource = null; }
});

// Auto-switch table↔cards and tab→dropdown when window is resized
let _resizeTimer;
window.addEventListener('resize', () => {
  clearTimeout(_resizeTimer);
  _resizeTimer = setTimeout(() => {
    renderProjectTabs();
    renderProjectPRs();
    renderIssueRepoTabs();
    _syncMobileState();
  }, 150);
});

// --- Init ---
// Restore chat group button state
document.getElementById('chat-group-btn')?.classList.toggle('active', _chatGrouped);
loadSessions();
api('/models').then(m => { modelsData = m; });
api('/actions').then(a => { actionsData = a || []; updateActionBadgeStyles(); });
// Disable browser's automatic scroll restoration — we manage it manually
if ('scrollRestoration' in history) history.scrollRestoration = 'manual';

loadWatches().then(() => loadProjects()).then(() => {
  restoreFromHash();
  // Initial desktop nav render (after projects loaded)
  if (!isMobile()) _renderDeskNav();
  // Initial mobile sync after data loaded
  if (isMobile()) _syncMobileState();
});
initNotifications();
setInterval(() => loadSessions(false), 10000);
// Periodic jobs refresh (SSE covers most events, this is a fallback for missed transitions)
setInterval(() => { if (document.getElementById('queue-header')) loadJobs(); }, 15000);
async function updateHeaderStats() {
  const [settings, queue] = await Promise.all([api('/settings'), api('/queue')]);
  const el = document.getElementById('worker-status');
  const qBadge = queue.queued > 0 ? ` | <span style="color:var(--yellow)">${queue.queued} queued</span>` : '';
  const pauseBadge = settings.paused
    ? ` | <span onclick="toggleGlobalPause()" style="color:var(--red);cursor:pointer;font-weight:600" title="Click to resume">⏸ PAUSED</span>`
    : ` | <span onclick="toggleGlobalPause()" style="color:var(--green);cursor:pointer" title="Click to pause">▶ Active</span>`;
  el.innerHTML = `${settings.running_workers}/${settings.max_workers} workers${qBadge}${pauseBadge}`;
}
updateHeaderStats();
setInterval(updateHeaderStats, 5000);

// =========================================================
// Issues Pane
// =========================================================

let _issuesData = {};           // repo -> [{...}]  (first page, kept for compat)
let _issuesRepo = '';           // currently selected repo
let _issuesRepos = [];          // all repos from projects
let _issuesPaneInited = false;
let _issuesJobBadges = {};      // issue_url -> {job_id, status}
let _issueViewMode = 'table';   // 'cards' | 'table'
let _issuesShown = 50;          // DEPRECATED: kept for renderIssues compat

/** Returns the best known issue count for a repo: total_count from GitHub if available, else loaded count. */
function _getIssueTotal(repo) {
  const st = _getItemsState(repo, 'issue');
  if (st.total_count != null) return st.total_count;
  return (_issuesData && _issuesData[repo] != null) ? _issuesData[repo].length : null;
}

// Server-side pagination state: repo -> type -> {items, next_cursor, has_more, total_count, loading}
let _itemsPages = {};

function _getItemsState(repo, type) {
  if (!_itemsPages[repo]) _itemsPages[repo] = {};
  if (!_itemsPages[repo][type]) _itemsPages[repo][type] = { items: [], next_cursor: null, has_more: false, total_count: null, loading: false };
  return _itemsPages[repo][type];
}

/** Load one page of items (issues or PRs) from /api/items. append=true for infinite scroll. */
async function loadItemsPage(repo, type, { append = false, state = 'OPEN', label = '' } = {}) {
  const st = _getItemsState(repo, type);
  if (st.loading) return;
  if (append && !st.has_more) return;
  st.loading = true;

  const cursor = append ? (st.next_cursor || null) : null;
  if (!append) {
    // Reset for a fresh load
    st.items = [];
    st.next_cursor = null;
    st.has_more = false;
  }

  const qs = new URLSearchParams({ repo, type, state, limit: '50' });
  if (cursor) qs.set('cursor', cursor);
  if (label) qs.set('label', label);
  try {
    const data = await api('/items?' + qs.toString());
    st.items = append ? [...st.items, ...(data.items || [])] : (data.items || []);
    st.next_cursor = data.next_cursor || null;
    st.has_more = !!data.has_more;
    // total_count is only present on the first page (from GitHub GraphQL)
    if (!append && data.total_count != null) st.total_count = data.total_count;
    // Sync legacy _issuesData for compat (renderIssueRepoTabs counts, etc.)
    if (type === 'issue') _issuesData[repo] = st.items;
  } catch(e) {
    console.warn('loadItemsPage error', e);
  } finally {
    st.loading = false;
  }
}

let _issuesPaneReady = null;   // Promise resolved when initIssuesPane finishes

async function initIssuesPane() {
  if (!_issuesPaneInited) {
    _issuesPaneInited = true;
    let _resolve;
    _issuesPaneReady = new Promise(r => { _resolve = r; });
    // Build repo list from projects
    const projects = await api('/projects');
    _issuesRepos = [];
    const seen = new Set();
    for (const proj of (projects || [])) {
      for (const repo of (proj.repos || [])) {
        if (!seen.has(repo)) { seen.add(repo); _issuesRepos.push({ repo, project: proj.name }); }
      }
    }
    // Use externally-set repo (e.g. from hub nav) if valid, otherwise default to first
    if (!_issuesRepo || !_issuesRepos.find(r => r.repo === _issuesRepo)) {
      _issuesRepo = _issuesRepos[0]?.repo || '';
    }
    renderIssueRepoTabs();
    if (_issuesRepo) await loadIssues();
    updateHash();
    _resolve();
  } else {
    renderIssueRepoTabs();
    // If _issuesRepo was updated externally (e.g. from hub nav), reload data for it
    if (_issuesRepo && !_issuesData[_issuesRepo]) {
      await loadIssues();
    } else {
      renderIssues();
    }
  }
}

function renderIssueRepoTabs() {
  const el = document.getElementById('issues-repo-tabs');
  if (!el) return;

  // Mobile: render a compact <select> dropdown instead of a tab row
  if (window.innerWidth <= 640) {
    const opts = _issuesRepos.map(r => {
      const st = _getItemsState(r.repo, 'issue');
      const total = st.total_count != null ? st.total_count : ((_issuesData[r.repo] || []).length || null);
      const countStr = total != null ? ` (${total})` : '';
      const sel = r.repo === _issuesRepo ? ' selected' : '';
      return `<option value="${escHtml(r.repo)}"${sel}>${escHtml(r.repo.split('/')[1])}${countStr}</option>`;
    });
    el.innerHTML = `<select class="proj-mobile-select" onchange="selectIssuesRepo(this.value)">${opts.join('')}</select>`;
    return;
  }

  el.innerHTML = _issuesRepos.map(r => {
    const st = _getItemsState(r.repo, 'issue');
    const total = st.total_count != null ? st.total_count : ((_issuesData[r.repo] || []).length || 0);
    const loaded = st.items.length;
    const countBadge = total > 0
      ? ` <span class="count" title="${loaded < total ? `${loaded} loaded of ${total}` : total}">${total}</span>`
      : '';
    return `<button class="proj-tab${r.repo === _issuesRepo ? ' active' : ''}"
      onclick="selectIssuesRepo('${escHtml(r.repo)}')"
      title="${escHtml(r.repo)}">${escHtml(r.repo.split('/')[1])}${countBadge}</button>`;
  }).join('');
}

async function selectIssuesRepo(repo) {
  _issuesRepo = repo;
  renderIssueRepoTabs();
  await loadIssues();
  updateHash();
}

async function loadIssues(force = false) {
  if (!_issuesRepo) return;
  const state = document.getElementById('issues-state-filter')?.value || 'OPEN';
  const el = document.getElementById('issues-content');
  if (el) el.innerHTML = '<div class="chat-empty">Loading issues…</div>';

  // If force, invalidate cached state so we refetch from scratch
  if (force && _itemsPages[_issuesRepo]) {
    delete _itemsPages[_issuesRepo]['issue'];
  }

  await loadItemsPage(_issuesRepo, 'issue', { append: false, state });
  // Also refresh any active job badges for this repo
  await _refreshIssueJobBadges();
  renderIssueRepoTabs();  // update counts in tabs
  renderIssues();
}

async function _refreshIssueJobBadges() {
  // Fetch recent jobs of type fix-issue / discuss-issue and cross-ref by issue number
  try {
    const data = await api('/jobs?limit=200');
    _issuesJobBadges = {};
    for (const j of (data?.items || [])) {
      if (j.type !== 'fix-issue' && j.type !== 'discuss-issue') continue;
      let meta = j.meta || {};
      if (typeof meta === 'string') { try { meta = JSON.parse(meta); } catch(e) { continue; } }
      if (meta.issue_url) {
        // Keep the most recent entry per issue_url
        if (!_issuesJobBadges[meta.issue_url] || j.id > _issuesJobBadges[meta.issue_url].job_id) {
          _issuesJobBadges[meta.issue_url] = { job_id: j.id, status: j.status, type: j.type, session_id: j.session_id };
        }
      }
    }
  } catch(e) { /* silent */ }
}

const _ISSUE_TABLE_ID = 'issue-table';
_colFilterCallbacks[_ISSUE_TABLE_ID] = () => renderIssues();

function renderIssues() {
  const el = document.getElementById('issues-content');
  if (!el) return;
  const st = _getItemsState(_issuesRepo, 'issue');
  let issues = st.items;
  if (!issues.length) {
    if (st.loading) return;  // still loading, don't flash "no issues"
    el.innerHTML = '<div class="chat-empty">No issues found.</div>';
    return;
  }

  // Legacy free-text search (keep the search bar working)
  const searchQ = (document.getElementById('issues-search')?.value || '').toLowerCase().trim();
  if (searchQ) {
    issues = issues.filter(i => i.title.toLowerCase().includes(searchQ) ||
      (i.labels || []).some(l => l.toLowerCase().includes(searchQ)));
  }

  // Populate filterable values for the column-filter dropdowns
  const TID = _ISSUE_TABLE_ID;
  _colFilterValues[TID + '.State']    = [...new Set(issues.map(i => i.state || 'OPEN'))].sort();
  _colFilterValues[TID + '.Labels']   = [...new Set(issues.flatMap(i => i.labels || []))].sort();
  _colFilterValues[TID + '.Author']   = [...new Set(issues.map(i => i.author).filter(Boolean))].sort();

  // Apply column filters + sort
  issues = _applyColFilters(TID, issues, (row, col) => {
    if (col === '#')        return row.number;
    if (col === 'State')    return row.state || 'OPEN';
    if (col === 'Title')    return row.title;
    if (col === 'Labels')   return row.labels || [];
    if (col === 'Author')   return row.author || '';
    if (col === 'Comments') return row.comments || 0;
    if (col === 'Updated')  return row.updated_at || '';
    return '';
  });

  // Render filter-tag bar (reuse existing element if present)
  const filterBarEl = document.getElementById('issues-col-filter-bar');
  if (filterBarEl) filterBarEl.innerHTML = _renderFilterBar(TID);

  if (!issues.length) {
    el.innerHTML = '<div class="chat-empty">No issues match the current filter.</div>';
    return;
  }

  if (_issueViewMode === 'table' && window.innerWidth >= 700) {
    el.innerHTML = renderIssueTable(issues);
  } else {
    el.innerHTML = issues.map(issue => renderIssueCard(issue)).join('');
  }

  // Infinite scroll sentinel — triggers a real server-side fetch for the next page
  if (st.has_more) {
    const state = document.getElementById('issues-state-filter')?.value || 'OPEN';
    _makeInfiniteScrollSentinel(el, el, async () => {
      await loadItemsPage(_issuesRepo, 'issue', { append: true, state });
      await _refreshIssueJobBadges();
      renderIssueRepoTabs();
      renderIssues();
    });
  }
  if (isMobile()) _syncMobileFilterBar();
}

function setIssueView(mode) {
  _issueViewMode = mode;
  const cBtn = document.getElementById('issues-view-cards');
  const tBtn = document.getElementById('issues-view-table');
  if (cBtn) {
    cBtn.style.background = mode === 'cards' ? 'var(--bg3)' : 'var(--bg)';
    cBtn.style.color      = mode === 'cards' ? 'var(--fg)'  : 'var(--fg3)';
  }
  if (tBtn) {
    tBtn.style.background = mode === 'table' ? 'var(--bg3)' : 'var(--bg)';
    tBtn.style.color      = mode === 'table' ? 'var(--fg)'  : 'var(--fg3)';
  }
  renderIssues();
}

function renderIssueTable(issues) {
  const rows = issues.map(issue => {
    const stateClass = issue.state === 'OPEN' ? 'issue-state-open' : 'issue-state-closed';
    const stateLabel = issue.state === 'OPEN' ? 'Open' : 'Closed';
    const age = formatAge(new Date(issue.updated_at).getTime() / 1000);
    const issueUrl = issue.url;

    const labelsHtml = issue.labels.slice(0, 4).map(l => {
      const hex = issue.label_colors?.[l] || '888888';
      return `<span class="issue-label" style="background:#${hex}22;color:#${hex};border-color:#${hex}44">${escHtml(l)}</span>`;
    }).join('');

    const jobInfo = _issuesJobBadges[issueUrl];
    let jobBadgeHtml = '';
    if (jobInfo) {
      const color = jobInfo.status === 'running' ? 'var(--yellow)' :
                    jobInfo.status === 'done'    ? 'var(--green)' :
                    jobInfo.status === 'failed'  ? 'var(--red)' : 'var(--fg3)';
      const icon = jobInfo.type === 'discuss-issue' ? '💬' : '🔧';
      const click = jobInfo.session_id
        ? `selectSession('${jobInfo.session_id}');switchMainTab(document.querySelector('[data-pane=chat]'));`
        : `switchMainTab(document.querySelector('[data-pane=jobs]'));`;
      jobBadgeHtml = `<a href="javascript:void(0)" onclick="${click}return false"
        class="issue-job-badge" style="background:${color}22;color:${color}"
        title="#${jobInfo.job_id} ${jobInfo.status}">${icon} #${jobInfo.job_id}</a>`;
    }

    const disableImpl = !!(jobInfo && jobInfo.status === 'running');
    const implBtn = `<button class="issue-btn issue-btn-implement" ${disableImpl ? 'disabled' : ''}
      onclick="issueAction('${_issuesRepo}',${issue.number},'implement',this.dataset.title,this)"
      data-title="${escHtml(issue.title)}"
      title="Implement" style="padding:1px 7px;font-size:.68rem">🔧</button>`;
    const discBtn = `<button class="issue-btn issue-btn-discuss" ${disableImpl ? 'disabled' : ''}
      onclick="issueAction('${_issuesRepo}',${issue.number},'discuss',this.dataset.title,this)"
      data-title="${escHtml(issue.title)}"
      title="Discuss" style="padding:1px 7px;font-size:.68rem">💬</button>`;

    const _issueHash = `#${_issuesRepo}/issues/${issue.number}`;
    return `<tr>
      <td style="font-family:var(--mono);font-size:.72rem;color:var(--fg3);white-space:nowrap">
        <a href="${_issueHash}" data-issue-tt data-repo="${escHtml(_issuesRepo)}" data-number="${issue.number}" onclick="openIssueDetail('${escHtml(_issuesRepo)}',${issue.number});return false" style="color:var(--fg3);text-decoration:none">#${issue.number}</a>
      </td>
      <td><span class="issue-state-badge ${stateClass}">${stateLabel}</span></td>
      <td style="max-width:360px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">
        <a href="${_issueHash}" data-issue-tt data-repo="${escHtml(_issuesRepo)}" data-number="${issue.number}" onclick="openIssueDetail('${escHtml(_issuesRepo)}',${issue.number});return false" class="issue-title" style="font-size:.82rem" title="View details">${escHtml(issue.title)}</a>
      </td>
      <td><div class="issue-labels">${labelsHtml}</div></td>
      <td style="font-size:.72rem;color:var(--fg3);white-space:nowrap">${escHtml(issue.author || '')}</td>
      <td style="font-size:.72rem;color:var(--fg3);white-space:nowrap">${issue.comments ? `💬 ${issue.comments}` : ''}</td>
      <td style="font-size:.72rem;color:var(--fg3);white-space:nowrap">${escHtml(age)}</td>
      <td style="white-space:nowrap">${jobBadgeHtml}</td>
      <td style="white-space:nowrap;display:flex;gap:3px;padding:.2rem .4rem">${implBtn}${discBtn}</td>
    </tr>`;
  }).join('');

  return `<table class="jobs-table issue-table">
    <thead><tr>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'#','#')}</th>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'State','State')}</th>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'Title','Title')}</th>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'Labels','Labels')}</th>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'Author','Author')}</th>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'Comments','Comments')}</th>
      <th>${_renderColHeader(_ISSUE_TABLE_ID,'Updated','Updated')}</th>
      <th>Job</th><th>Actions</th>
    </tr></thead>
    <tbody>${rows}</tbody>
  </table>`;
}

function renderIssueCard(issue) {
  const stateClass = issue.state === 'OPEN' ? 'issue-state-open' : 'issue-state-closed';
  const stateLabel = issue.state === 'OPEN' ? 'Open' : 'Closed';
  const age = formatAge(new Date(issue.updated_at).getTime() / 1000);
  const issueUrl = issue.url;

  // Labels with colors
  const labelsHtml = issue.labels.map(l => {
    const hex = issue.label_colors?.[l] || '888888';
    return `<span class="issue-label" style="background:#${hex}22;color:#${hex};border-color:#${hex}44" title="${escHtml(l)}">${escHtml(l)}</span>`;
  }).join('');

  // Job badge
  const jobInfo = _issuesJobBadges[issueUrl];
  let jobBadgeHtml = '';
  if (jobInfo) {
    const color = jobInfo.status === 'running' ? 'var(--yellow)' :
                  jobInfo.status === 'done'    ? 'var(--green)' :
                  jobInfo.status === 'failed'  ? 'var(--red)' : 'var(--fg3)';
    const label = `${jobInfo.type === 'discuss-issue' ? '💬' : '🔧'} #${jobInfo.job_id} ${jobInfo.status}`;
    const click = jobInfo.session_id
      ? `selectSession('${jobInfo.session_id}');switchMainTab(document.querySelector('[data-pane=chat]'));`
      : `switchMainTab(document.querySelector('[data-pane=jobs]'));`;
    jobBadgeHtml = `<a href="javascript:void(0)" onclick="${click}return false"
      class="issue-job-badge" style="background:${color}22;color:${color}"
      title="View agent session">${escHtml(label)}</a>`;
  }

  // Body preview (strip markdown)
  const bodyPreview = (issue.body || '').replace(/^#+\s+/gm, '').replace(/\*\*/g, '').trim();

  const disableImpl = jobInfo && jobInfo.status === 'running';

  return `<div class="issue-card" id="issue-card-${issue.number}">
  <div class="issue-header">
    <a class="issue-num" href="#${_issuesRepo}/issues/${issue.number}" data-issue-tt data-repo="${escHtml(_issuesRepo)}" data-number="${issue.number}" onclick="openIssueDetail('${escHtml(_issuesRepo)}',${issue.number});return false">#${issue.number}</a>
    <span class="issue-state-badge ${stateClass}" title="${stateLabel}">${stateLabel}</span>
    <span class="card-author">${escHtml(issue.author || '?')}</span>
    <span class="card-age">${escHtml(age)}</span>
    ${labelsHtml ? `<span class="issue-labels">${labelsHtml}</span>` : ''}
  </div>
  <a class="issue-title" href="#${_issuesRepo}/issues/${issue.number}" data-issue-tt data-repo="${escHtml(_issuesRepo)}" data-number="${issue.number}" onclick="openIssueDetail('${escHtml(_issuesRepo)}',${issue.number});return false" title="View details">${escHtml(issue.title)}</a>
  ${bodyPreview ? `<div class="issue-body" title="${escHtml(bodyPreview.slice(0,200))}">${escHtml(bodyPreview.slice(0,300))}</div>` : ''}
  <div class="issue-meta">
    ${issue.comments ? `<span title="Comments">💬 ${issue.comments}</span>` : ''}
  </div>
  <div class="issue-actions">
    <button class="issue-btn issue-btn-implement" ${disableImpl ? 'disabled' : ''}
      onclick="issueAction('${_issuesRepo}', ${issue.number}, 'implement', this.dataset.title, this)"
      data-title="${escHtml(issue.title)}"
      title="Queue a fix-issue job to implement this issue on a new branch">🔧 Implement</button>
    <button class="issue-btn issue-btn-discuss" ${disableImpl ? 'disabled' : ''}
      onclick="issueAction('${_issuesRepo}', ${issue.number}, 'discuss', this.dataset.title, this)"
      data-title="${escHtml(issue.title)}"
      title="Queue an agent to analyse this issue and post a GitHub comment">💬 Discuss</button>
    ${jobBadgeHtml}
  </div>
</div>`;
}

// ---------------------------------------------------------------------------
// Issue detail panel
// ---------------------------------------------------------------------------

let _issueDetailRepo = '';    // DEPRECATED: use _nav.repo — kept for renderIssueDetailContent
let _issueDetailNumber = 0;   // DEPRECATED: use _nav.id  — kept for renderIssueDetailContent


async function openIssueDetail(repo, number) {
  navigateTo('issue', repo, number);
}

function closeIssueDetail() {
  navigateTo('issues', _nav.repo || _issuesRepo);
}

function renderIssueDetailContent(issue) {
  // Resolve repo from _nav (new) or fall back to deprecated _issueDetailRepo
  const _repo = _nav.repo || _issueDetailRepo;
  const stateClass = issue.state === 'OPEN' ? 'issue-state-open' : 'issue-state-closed';
  const stateLabel = issue.state === 'OPEN' ? 'Open' : 'Closed';
  const age = formatAge(new Date(issue.updated_at).getTime() / 1000);
  const issueUrl = issue.url;

  const labelsHtml = issue.labels.map(l => {
    const hex = issue.label_colors?.[l] || '888888';
    return `<span class="issue-label" style="background:#${hex}22;color:#${hex};border-color:#${hex}44">${escHtml(l)}</span>`;
  }).join('');

  const jobInfo = _issuesJobBadges[issueUrl];
  const disableImpl = !!(jobInfo && jobInfo.status === 'running');

  const bodyHtml = issue.body
    ? `<div>
        <div class="issue-detail-section-title">Description</div>
        <div class="issue-detail-markdown gfm-content">${renderGFM(issue.body, _repo)}</div>
       </div>`
    : '';

  const commentsHtml = issue.comments?.length
    ? `<div>
        <div class="issue-detail-section-title">Comments (${issue.comments_count})</div>
        ${issue.comments.map(c => {
          const cAge = formatAge(new Date(c.created_at).getTime() / 1000);
          return `<div class="issue-comment">
            <div class="issue-comment-meta">
              <span class="issue-comment-author">${escHtml(c.author)}</span>
              <span>${escHtml(cAge)}</span>
              <a href="${escHtml(c.url)}" target="_blank" rel="noopener" style="color:var(--accent);text-decoration:none;font-size:.7rem">↗</a>
            </div>
            <div class="issue-comment-body gfm-content">${renderGFM(c.body, _repo)}</div>
          </div>`;
        }).join('')}
       </div>`
    : '';

  const repoShort = _repo.split('/').pop();
  const repoOrg   = _repo.split('/')[0];

  return `
    <div class="issue-detail-header">
      <div class="issue-detail-reponum">${escHtml(repoOrg)} / ${escHtml(repoShort)} <span class="issue-detail-num">#${issue.number}</span></div>
      <div class="issue-detail-title">${escHtml(issue.title)}</div>
      <div class="issue-detail-meta">
        <span class="issue-state-badge ${stateClass}">${stateLabel}</span>
        <span>👤 ${escHtml(issue.author)}</span>
        <span>🕒 ${escHtml(age)}</span>
        ${issue.comments_count ? `<span>💬 ${issue.comments_count}</span>` : ''}
        <a href="${escHtml(issueUrl)}" target="_blank" rel="noopener" style="color:var(--accent);text-decoration:none" title="Open on GitHub">↗ GitHub</a>
      </div>
      ${labelsHtml ? `<div class="issue-labels">${labelsHtml}</div>` : ''}
    </div>
    ${bodyHtml}
    ${commentsHtml}
    <div class="issue-detail-actions">
      <button class="issue-btn issue-btn-implement" ${disableImpl ? 'disabled' : ''}
        onclick="issueAction('${escHtml(issue.url.split('/').slice(-4,-2).join('/'))}', ${issue.number}, 'implement', this.dataset.title, this)"
        data-title="${escHtml(issue.title)}"
        title="Queue a fix-issue job">🔧 Implement</button>
      <button class="issue-btn issue-btn-discuss" ${disableImpl ? 'disabled' : ''}
        onclick="issueAction('${escHtml(issue.url.split('/').slice(-4,-2).join('/'))}', ${issue.number}, 'discuss', this.dataset.title, this)"
        data-title="${escHtml(issue.title)}"
        title="Queue an agent to analyse and comment">💬 Discuss</button>
    </div>
  `;
}

// ── Mobile issue list in the slide rail ──────────────────────────────────────
// Renders the issue list for _issuesRepo into mobile-proj-content (L2).
// Initialises the issues pane data if not yet done.
async function _mobileRenderIssueList() {
  const el = _projContentEl();
  if (!el) return;
  el.innerHTML = '<div class="chat-empty">Loading issues…</div>';

  // Ensure pane data is initialised
  if (!_issuesPaneInited) {
    await initIssuesPane();   // sets _issuesRepo, _issuesData, etc.
  } else if (_issuesRepo && !_issuesData[_issuesRepo]) {
    await loadIssues();
  }

  // Render card list into mobile-proj-content
  _mobileRenderIssuesToEl(el);
}

function _mobileRenderIssuesToEl(el) {
  if (!el) return;
  const st = _getItemsState(_issuesRepo, 'issue');
  const issues = st.items;
  if (!issues.length) {
    el.innerHTML = '<div class="chat-empty">No issues found.</div>';
    return;
  }
  // Simple card list — no table on mobile
  el.innerHTML = issues.map(issue => renderIssueCard(issue)).join('');
  // Infinite scroll: fetch next page from server
  if (st.has_more) {
    const state = document.getElementById('issues-state-filter')?.value || 'OPEN';
    _makeInfiniteScrollSentinel(el, el, async () => {
      await loadItemsPage(_issuesRepo, 'issue', { append: true, state });
      _mobileRenderIssuesToEl(el);
    });
  }
}


document.addEventListener('keydown', e => {
  if (e.key === 'Escape' && _nav.section === 'issue') closeIssueDetail();
});

async function issueAction(repo, number, action, title, btn) {
  if (!btn) btn = event?.currentTarget;
  if (btn) { btn.disabled = true; btn.textContent = '⏳ Queueing…'; }
  try {
    const resp = await fetch('/api/issues/enqueue', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ repo, number, action, title }),
    });
    const data = await resp.json();
    if (data.ok) {
      showToast(`✅ Job #${data.job_id} queued (${action}) — switching to Jobs pane`);
      // Refresh badge cache and re-render
      await _refreshIssueJobBadges();
      renderIssues();
      // Switch to Jobs after a beat
      setTimeout(() => switchMainTab(document.querySelector('[data-pane=jobs]')), 800);
    } else {
      showToast(`❌ Error: ${data.error || 'unknown error'}`, 'error');
      btn.disabled = false;
      btn.textContent = action === 'implement' ? '🔧 Implement' : '💬 Discuss';
    }
  } catch(e) {
    showToast(`❌ Request failed: ${e}`, 'error');
    btn.disabled = false;
    btn.textContent = action === 'implement' ? '🔧 Implement' : '💬 Discuss';
  }
}
