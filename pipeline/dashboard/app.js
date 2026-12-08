'use strict';
/* Web Scraping Pipeline live dashboard: one SSE stream (state snapshot every second + every log event), no build step. */
(() => {
  const $ = (selector, root = document) => root.querySelector(selector);
  const SVGNS = 'http://www.w3.org/2000/svg';
  const TOKEN = $('meta[name="pipeline-token"]').content;
  const REDUCED = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const LEVELS = { debug: 10, info: 20, warning: 30, error: 40, critical: 50 };
  const COLORS = { running: '#22d3ee', done: '#34d399', ok: '#34d399', succeeded: '#34d399', partial: '#a3e635',
    waiting: '#fbbf24', retrying: '#fbbf24', cooldown: '#fbbf24', quiet: '#fbbf24', retry_wait: '#fbbf24',
    needs_human: '#c084fc', blocked: '#c084fc', down: '#fb7185', failed: '#fb7185', stalled: '#fb7185',
    idle: '#64748b', queued: '#64748b', paused: '#94a3b8', cancelled: '#64748b', resting: '#22d3ee' };
  const HEALTH_LABEL = { running: 'running', done: 'done', waiting: 'waiting', retrying: 'retrying', cooldown: 'cooling down',
    quiet: 'quiet', needs_human: 'needs you', down: 'down', failed: 'failed', stalled: 'stalled', idle: 'idle',
    queued: 'queued', paused: 'paused', resting: 'between passes' };
  // A continuous run's rest between two passes of a topic (not a failure being retried).
  const isPassWait = (task) => task.state === 'retry_wait' && task.passes > 0 && !task.failures;
  const SEV = { info: '#60a5fa', warning: '#fbbf24', error: '#fb7185', critical: '#f43f5e' };

  const S = {
    snap: null, lastMsg: 0, connected: false, lostSince: null, offset: 0, logs: [], seq: 0,
    log: { platform: 'all', level: 'info', text: '', follow: true },
    incidentFilter: 'open', expanded: new Set(), seenIncidents: new Map(), first: true,
    flowKey: '', flow: null, cardsKey: '', prevItems: {}, mergeAt: null, kpi: 0, kpiTarget: 0,
    matrixSig: '', incidentSig: '', drawerTask: null, emitters: [], bannerSig: '',
  };

  // ------------------------------------------------------------------ helpers
  const esc = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const fmt = (n) => Number(n || 0).toLocaleString();
  const compact = (n) => (n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e4 ? (n / 1e3).toFixed(1) + 'k' : fmt(n));
  const serverNow = () => Date.now() / 1000 + S.offset;
  const clip = (text, n) => { text = String(text || ''); return text.length > n ? text.slice(0, n - 1) + '…' : text; };
  function dur(seconds) {
    if (seconds == null || !isFinite(seconds)) return '—';
    seconds = Math.max(0, Math.round(seconds));
    const h = Math.floor(seconds / 3600), m = Math.floor((seconds % 3600) / 60), s = seconds % 60;
    return h ? `${h}h ${String(m).padStart(2, '0')}m` : m ? `${m}m ${String(s).padStart(2, '0')}s` : `${s}s`;
  }
  const ago = (ts) => (ts ? `${dur(serverNow() - ts)} ago` : '—');
  const isoTs = (iso) => (iso ? Date.parse(iso) / 1000 : null);
  const clock = (iso) => (iso ? new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '');
  const platformOf = (name) => (S.snap?.platforms || []).find((p) => p.platform === name);
  const pname = (name) => platformOf(name)?.display_name || name || 'system';
  const pcolor = (name) => platformOf(name)?.color || '#8b9bb4';
  const codeify = (text) => esc(text).replace(/`([^`]+)`/g, '<code>$1</code>');
  const svg = (tag, attrs = {}, parent) => {
    const el = document.createElementNS(SVGNS, tag);
    for (const [key, value] of Object.entries(attrs)) el.setAttribute(key, value);
    if (parent) parent.appendChild(el);
    return el;
  };

  function toast(message, kind = '') {
    const el = document.createElement('div');
    el.className = `toast ${kind}`;
    el.innerHTML = message;
    $('#toasts').appendChild(el);
    setTimeout(() => el.remove(), kind === 'human' || kind === 'err' ? 9000 : 5000);
    while ($('#toasts').children.length > 5) $('#toasts').firstChild.remove();
  }

  async function act(action, body = {}, { quiet = false } = {}) {
    try {
      const response = await fetch(`/api/control/${action}`, {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'X-Pipeline-Token': TOKEN }, body: JSON.stringify(body),
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
      if (data.message && !quiet) toast(esc(data.message), 'ok');
      return data;
    } catch (error) {
      toast(`Action failed: ${esc(error.message)}${S.connected ? '' : ' (control plane unreachable)'}`, 'err');
      return null;
    }
  }

  // ------------------------------------------------------------------ connection
  function connect() {
    const source = new EventSource(`/api/stream?token=${encodeURIComponent(TOKEN)}`);
    source.addEventListener('snapshot', (event) => { touch(); onSnapshot(JSON.parse(event.data)); });
    source.addEventListener('history', (event) => {
      touch();
      const history = JSON.parse(event.data);
      const known = new Set(S.logs.map((e) => e.seq));
      S.logs = S.logs.concat(history.filter((e) => !known.has(e.seq))).sort((a, b) => a.seq - b.seq).slice(-4000);
      renderConsole(true);
    });
    source.addEventListener('events', (event) => { touch(); onEvents(JSON.parse(event.data)); });
    source.addEventListener('bye', () => markLost('The control plane is shutting down.'));
  }

  function touch() {
    S.lastMsg = Date.now();
    if (!S.connected) {
      const wasLost = S.lostSince;
      S.connected = true;
      S.lostSince = null;
      $('#live-dot').classList.remove('lost');
      $('#live-dot b').textContent = 'LIVE';
      if (wasLost) toast('Reconnected to the control plane.', 'ok');
      renderBanner();
    }
  }

  function markLost(reason) {
    if (!S.connected && S.lostSince) return;
    S.connected = false;
    S.lostSince = S.lostSince || Date.now();
    S.lostReason = reason;
    $('#live-dot').classList.add('lost');
    $('#live-dot b').textContent = 'OFFLINE';
    S.emitters = [];
    renderBanner();
    renderHealth();
    document.title = '⚠ Offline · Web Scraping Pipeline';
  }

  setInterval(() => {
    if (S.connected && Date.now() - S.lastMsg > 6000) markLost();
    tickTimes();
  }, 1000);

  // While offline, check whether the control plane is back; if it is but the stream still refuses us
  // (a restart with a new token, or a new run on the same port), reload to pick up the current page.
  let backSince = 0;
  setInterval(async () => {
    if (S.connected || !S.lostSince) { backSince = 0; return; }
    try {
      const response = await fetch('/api/health', { cache: 'no-store' });
      if (!response.ok) { backSince = 0; return; }
      backSince = backSince || Date.now();
      if (Date.now() - backSince > 4000) window.location.reload();
    } catch { backSince = 0; }
  }, 2000);

  // ------------------------------------------------------------------ snapshot
  function onSnapshot(snap) {
    const previous = S.snap;
    S.snap = snap;
    S.offset = snap.server_time - Date.now() / 1000;
    renderHeader();
    renderFlow(previous);
    renderKpis();
    renderHealth();
    renderAgents();
    renderMatrix();
    renderIncidents();
    renderBanner();
    renderLogPlatforms();
    notify();
    if (S.drawerTask) renderDrawer(false);
    S.first = false;
  }

  function renderHeader() {
    const run = S.snap.run;
    const pill = $('#run-status');
    const stopping = run.stopping || (run.stop_requested && run.status === 'running');
    const saved = run.stop_requested && run.status === 'completed';
    pill.textContent = stopping ? 'stopping…' : saved ? 'stopped · saved' : run.status.replace(/_/g, ' ');
    pill.className = `pill st-${stopping ? 'stopping' : run.status === 'running' ? 'running' : run.status}`;
    $('#run-id').textContent = run.run_id;
    $('#run-mode').hidden = !run.continuous;
    const stop = $('#stop-run');
    const active = run.status === 'running' || run.status === 'waiting_for_human';
    stop.disabled = !active || stopping;
    stop.textContent = stopping ? '■ Stopping…' : '■ Stop & save';
    const runningTopic = (run.queue || []).find((q) => q.section === 'running');
    const hold = $('#hold-topic');
    hold.disabled = !runningTopic || stopping || run.stop_requested;
    hold.title = runningTopic ? `Put “${runningTopic.topic}” on hold (its data is saved) and collect the next topic into its own CSV`
      : 'Nothing is running to put on hold';
    const link = $('#dl-comments');
    const cur = current();
    const savedTopic = S.snap.last_saved?.topics?.[0];
    const pick = cur.rows ? cur : savedTopic && savedTopic.rows ? savedTopic : null;
    link.href = pick ? topicUrl(pick.topic) : '#';
    link.textContent = pick ? `⬇ ${clip(pick.topic, 22)} CSV` : '⬇ Topic CSV';
    link.title = pick ? `Download "${pick.topic}" (${fmt(pick.rows)} comments): ${pick.file}` : 'No topic CSV yet';
    link.classList.toggle('disabled', !pick);
    const needs = S.snap.platforms.filter((p) => p.health === 'needs_human');
    const running = S.snap.platforms.filter((p) => p.health === 'running').length;
    document.title = needs.length ? `✋ ${needs.map((p) => p.display_name).join(', ')} needs you · Web Scraping Pipeline`
      : stopping ? '■ Stopping · Web Scraping Pipeline' : saved ? `✓ Saved ${compact(S.snap.last_saved?.topics?.[0]?.rows || 0)} · Web Scraping Pipeline`
      : run.status === 'completed' ? '✓ Done · Web Scraping Pipeline' : `● ${running} running · Web Scraping Pipeline`;
  }

  // ------------------------------------------------------------------ flow diagram
  function curve(x1, y1, x2, y2) {
    const dx = (x2 - x1) * 0.55;
    return `M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`;
  }

  function buildFlow(platforms) {
    const root = $('#flow');
    root.innerHTML = '';
    const defs = svg('defs', {}, root);
    const filter = svg('filter', { id: 'glow', x: '-50%', y: '-50%', width: '200%', height: '200%' }, defs);
    svg('feGaussianBlur', { stdDeviation: '5', result: 'b' }, filter);
    const merge = svg('feMerge', {}, filter);
    svg('feMergeNode', { in: 'b' }, merge);
    svg('feMergeNode', { in: 'SourceGraphic' }, merge);
    const n = platforms.length;
    const ys = n === 1 ? [180] : platforms.map((_, i) => 62 + i * (236 / (n - 1)));
    const SRC = { x: 112, y: 180 }, AX = 540, MRG = { x: 868, y: 180 }, OUT = { x: 1078, y: 180 };
    const tracks = svg('g', {}, root), edges = svg('g', {}, root), particles = svg('g', {}, root), nodes = svg('g', {}, root);
    const flow = { root, particles, inEdges: {}, outEdges: {}, agents: {}, ys };
    platforms.forEach((platform, i) => {
      const inD = curve(SRC.x + 80, SRC.y, AX - 66, ys[i]);
      const outD = curve(AX + 66, ys[i], MRG.x - 48, MRG.y);
      svg('path', { d: inD, class: 'edge-track' }, tracks);
      svg('path', { d: outD, class: 'edge-track' }, tracks);
      flow.inEdges[platform.platform] = svg('path', { d: inD, class: 'edge', stroke: platform.color }, edges);
      flow.outEdges[platform.platform] = svg('path', { d: outD, class: 'edge', stroke: platform.color }, edges);
      const g = svg('g', { class: 'agent', transform: `translate(${AX},${ys[i]})`, style: 'cursor:pointer' }, nodes);
      g.dataset.act = 'show-platform';
      g.dataset.platform = platform.platform;
      const halo = svg('circle', { r: 50, class: 'halo', stroke: platform.color }, g);
      svg('circle', { r: 57, class: 'ring-track' }, g);
      const ring = svg('circle', { r: 57, class: 'ring', stroke: platform.color, transform: 'rotate(-90)' }, g);
      const C = 2 * Math.PI * 57;
      ring.style.strokeDasharray = C;
      ring.style.strokeDashoffset = C;
      svg('circle', { r: 47, class: 'agent-core', stroke: platform.color }, g);
      const name = svg('text', { y: -15, class: 'node-label' }, g);
      name.textContent = platform.display_name.toUpperCase();
      const big = svg('text', { y: 11, class: 'node-big' }, g);
      big.textContent = '0';
      const sub = svg('text', { y: 29, class: 'node-sub' }, g);
      const state = svg('text', { x: 0, y: 82, class: 'node-state' }, g);
      const reason = svg('text', { x: 0, y: 97, class: 'node-sub' }, g);
      if (n > 2) { state.setAttribute('x', 116); state.setAttribute('y', -4); state.style.textAnchor = 'start';
        reason.setAttribute('x', 116); reason.setAttribute('y', 13); reason.style.textAnchor = 'start'; }
      flow.agents[platform.platform] = { g, halo, ring, C, big, sub, state, reason };
    });
    const mergeOutD = `M${MRG.x + 48},${MRG.y} L${OUT.x - 70},${OUT.y}`;
    svg('path', { d: mergeOutD, class: 'edge-track' }, tracks);
    flow.mergeOut = svg('path', { d: mergeOutD, class: 'edge', stroke: '#34d399' }, edges);
    // source node
    const src = svg('g', { transform: `translate(${SRC.x},${SRC.y})` }, nodes);
    svg('rect', { x: -80, y: -64, width: 160, height: 128, rx: 16, class: 'node-box' }, src);
    svg('text', { y: -38, class: 'node-label' }, src).textContent = 'TOPICS';
    flow.srcCount = svg('text', { y: -8, class: 'node-big' }, src);
    flow.srcList = [14, 31, 48].map((y) => svg('text', { y, class: 'node-sub' }, src));
    // merge node
    const mg = svg('g', { transform: `translate(${MRG.x},${MRG.y})`, class: 'merge' }, nodes);
    const hex = [...Array(6)].map((_, k) => { const a = Math.PI / 3 * k + Math.PI / 6; return `${48 * Math.cos(a)},${48 * Math.sin(a)}`; }).join(' ');
    svg('polygon', { points: hex, class: 'merge-shape' }, mg);
    svg('text', { y: -4, class: 'node-label' }, mg).textContent = 'MERGE';
    flow.mergeSub = svg('text', { y: 15, class: 'node-sub' }, mg);
    flow.mergeG = mg;
    flow.mergeState = svg('text', { y: 72, class: 'node-state' }, mg);
    // output node
    const out = svg('g', { transform: `translate(${OUT.x},${OUT.y})` }, nodes);
    svg('path', { d: 'M-66,-54 H44 L66,-32 V54 H-66 Z', class: 'out-shape' }, out);
    svg('path', { d: 'M44,-54 V-32 H66', fill: 'none', stroke: 'rgba(52,211,153,.5)' }, out);
    svg('text', { y: -24, class: 'node-label' }, out).textContent = 'UNIFIED CSV';
    flow.outRows = svg('text', { y: 6, class: 'node-big', fill: '#34d399' }, out);
    flow.outSub = svg('text', { y: 26, class: 'node-sub' }, out);
    flow.outAt = svg('text', { y: 42, class: 'node-sub' }, out);
    flow.outG = out;
    out.style.cursor = 'pointer';
    out.dataset.act = 'download';
    S.flow = flow;
  }

  // The counters show only the current topic (the running one, or the next after a Stop & save), from zero.
  const CUR_EMPTY = { topic: null, task_ids: [], items: 0, platform_items: {}, rows: 0, posts: 0, platform_rows: {}, file: null };
  function current() { return S.snap?.current || CUR_EMPTY; }
  const topicUrl = (topic) => `/api/download/topic?topic=${encodeURIComponent(topic)}&token=${encodeURIComponent(TOKEN)}`;

  function platformFraction(name) {
    const ids = new Set(current().task_ids);
    const tasks = S.snap.tasks.filter((t) => t.platform === name && ids.has(t.task_id));
    if (!tasks.length) return 0;
    const sum = tasks.reduce((acc, t) => acc + (['succeeded', 'partial', 'failed', 'cancelled'].includes(t.state) ? 1
      : t.state === 'running' || t.state === 'retry_wait' || t.state === 'blocked' ? (t.fraction || 0) : 0), 0);
    return sum / tasks.length;
  }

  function renderFlow(previous) {
    const platforms = S.snap.platforms;
    const key = platforms.map((p) => p.platform).join('|');
    if (key !== S.flowKey) { buildFlow(platforms); S.flowKey = key; }
    const flow = S.flow;
    const queue = (S.snap.run.queue || []).filter((q) => q.section !== 'finished');
    const topics = queue.length ? queue.map((q) => q.topic) : S.snap.run.topics.filter((t) => !(S.snap.run.topic_parents || {})[t]);
    flow.srcCount.textContent = topics.length;
    flow.srcList.forEach((el, i) => { el.textContent = i < 2 ? clip(topics[i] || '', 20) : topics.length > 3 ? `+${topics.length - 2} more` : clip(topics[2] || '', 20); });
    const emitters = [];
    for (const p of platforms) {
      const node = flow.agents[p.platform];
      if (!node) continue;
      const health = p.health;
      node.g.setAttribute('class', `agent st-${health}`);
      const fraction = platformFraction(p.platform);
      node.ring.style.strokeDashoffset = node.C * (1 - fraction);
      node.ring.setAttribute('stroke', ['down', 'failed', 'stalled'].includes(health) ? COLORS.down
        : ['waiting', 'retrying', 'cooldown', 'quiet'].includes(health) ? COLORS.waiting : health === 'needs_human' ? COLORS.needs_human : p.color);
      const items = current().platform_items[p.platform] || 0;
      node.big.textContent = compact(items);
      node.sub.textContent = health === 'running' && p.rate_per_min ? `${fmt(Math.round(p.rate_per_min))}/min` : `${Math.round(fraction * 100)}%`;
      node.state.textContent = HEALTH_LABEL[health] || health;
      node.state.setAttribute('fill', COLORS[health] || '#94a3b8');
      node.reason.textContent = clip(p.reason, 30);
      for (const edge of [flow.inEdges[p.platform], flow.outEdges[p.platform]]) edge.setAttribute('class', `edge st-${health}`);
      const before = S.prevItems[p.platform];
      if (before != null && items > before && !REDUCED) {
        const burst = Math.min(10, Math.ceil((items - before) / 20));
        for (let k = 0; k < burst; k++) setTimeout(() => spawn(flow.outEdges[p.platform], p.color, 0.45), k * 90);
        node.g.classList.add('beat');
        setTimeout(() => node.g.classList.remove('beat'), 500);
      }
      S.prevItems[p.platform] = items;
      if (health === 'running' && S.connected) {
        emitters.push({ key: `in-${p.platform}`, path: flow.inEdges[p.platform], color: p.color, rate: 1.1, speed: 0.42 });
        if (p.rate_per_min > 0) emitters.push({ key: `out-${p.platform}`, path: flow.outEdges[p.platform], color: p.color,
          rate: Math.max(0.3, Math.min(6, p.rate_per_min / 60)), speed: 0.5 });
      }
    }
    const merge = S.snap.merge || {};
    flow.mergeG.setAttribute('class', `merge st-${merge.status === 'running' ? 'busy' : merge.status === 'error' ? 'down' : 'ok'}`);
    flow.mergeSub.textContent = merge.status === 'running' ? 'merging…' : merge.status === 'error' ? 'error'
      : merge.last_at ? `${merge.live ? 'live · ' : ''}${merge.runs || 0} merge${merge.runs === 1 ? '' : 's'}` : 'waiting';
    flow.mergeState.textContent = merge.status === 'error' ? 'merge failed' : '';
    flow.mergeState.setAttribute('fill', COLORS.down);
    const cur = current();
    flow.outRows.textContent = cur.rows ? compact(cur.rows) : '—';
    flow.outSub.textContent = cur.topic ? clip(`${cur.topic}.csv`, 24) : 'no topic';
    flow.outAt.textContent = cur.rows && merge.last_at ? clock(merge.last_at) : '';
    flow.mergeOut.setAttribute('class', `edge ${merge.status === 'running' ? 'st-running' : cur.rows ? 'st-done' : 'st-idle'}`);
    if (merge.last_at && merge.last_at !== S.mergeAt) {
      if (S.mergeAt && !REDUCED) for (let k = 0; k < 14; k++) setTimeout(() => spawn(flow.mergeOut, '#34d399', 0.7, 3), k * 70);
      S.mergeAt = merge.last_at;
    }
    S.emitters = emitters;
  }

  const particles = [];
  const accumulators = {};
  function spawn(path, color, speed = 0.4, size = 2.6) {
    if (!path || particles.length > 240 || document.hidden) return;
    const el = svg('circle', { r: size, fill: color, class: 'particle' }, S.flow.particles);
    el.style.filter = `drop-shadow(0 0 4px ${color})`;
    particles.push({ path, length: path.getTotalLength(), t: 0, speed: speed * (0.8 + Math.random() * 0.4), el });
  }
  function animate(time) {
    const dt = Math.min(0.05, (time - (animate.last || time)) / 1000);
    animate.last = time;
    if (!REDUCED && S.flow) {
      for (const emitter of S.emitters) {
        accumulators[emitter.key] = (accumulators[emitter.key] || Math.random()) + dt * emitter.rate;
        while (accumulators[emitter.key] >= 1) { accumulators[emitter.key] -= 1; spawn(emitter.path, emitter.color, emitter.speed); }
      }
      for (let i = particles.length - 1; i >= 0; i--) {
        const p = particles[i];
        p.t += dt * p.speed;
        if (p.t >= 1 || !p.path.isConnected) { p.el.remove(); particles.splice(i, 1); continue; }
        const point = p.path.getPointAtLength(p.t * p.length);
        p.el.setAttribute('cx', point.x.toFixed(1));
        p.el.setAttribute('cy', point.y.toFixed(1));
        p.el.setAttribute('opacity', Math.min(1, 5 * Math.min(p.t, 1 - p.t)).toFixed(2));
      }
    }
    // KPI counter eases towards its target
    if (S.kpi !== S.kpiTarget) {
      S.kpi += (S.kpiTarget - S.kpi) * Math.min(1, dt * 6);
      if (Math.abs(S.kpiTarget - S.kpi) < 1) S.kpi = S.kpiTarget;
      $('#kpi-items').textContent = fmt(Math.round(S.kpi));
    }
    requestAnimationFrame(animate);
  }
  requestAnimationFrame(animate);

  // ------------------------------------------------------------------ KPIs and health
  function renderKpis() {
    const { run, platforms, incidents, merge } = S.snap;
    const cur = current();
    S.kpiTarget = cur.items;
    if (S.first || S.kpiTopic !== cur.topic) { S.kpi = cur.items; $('#kpi-items').textContent = fmt(cur.items); }   // a new topic starts from its own count
    S.kpiTopic = cur.topic;
    const rate = platforms.reduce((acc, p) => acc + (p.health === 'running' ? p.rate_per_min || 0 : 0), 0);
    $('#kpi-rate').textContent = fmt(Math.round(rate));
    $('#kpi-tasks').textContent = `${run.tasks_done}/${run.task_total}`;
    $('#kpi-tasks-bar').style.width = `${run.task_total ? (100 * run.tasks_done) / run.task_total : 0}%`;
    const open = incidents.filter((i) => i.status === 'open' && !i.live).length;
    const el = $('#kpi-incidents');
    el.textContent = open;
    el.classList.toggle('alert', open > 0);
    $('#kpi-merged').textContent = cur.rows ? compact(cur.rows) : '—';
    $('#kpi-merged').title = cur.topic ? `"${cur.topic}": ${cur.file}` : '';
    const at = $('#kpi-merged-at');
    at.dataset.ago = cur.rows && merge.last_at ? isoTs(merge.last_at) : '';
    at.dataset.agoPrefix = 'merged ';
    $('#kpi-merged-live').hidden = !(merge.live && run.status === 'running');
    const split = Object.entries(cur.platform_rows || {}).filter(([, rows]) => rows);
    $('#kpi-merged-split').innerHTML = (cur.topic ? `<span class="kpi-topic">${esc(clip(cur.topic, 28))}</span>` : '') + split.map(([name, rows]) =>
      `<b style="color:${esc(pcolor(name))}">${esc(pname(name))}</b> ${fmt(rows)}`).join(' · ');
    $('#kpi-merged-split').title = run.live_merge_seconds ? `New rows are merged every ${run.live_merge_seconds} s while collectors run` : '';
  }

  function renderHealth() {
    if (!S.snap) return;
    const SHOWN = ['control', 'log', 'internet'];
    const components = S.snap.components.filter((c) => SHOWN.includes(c.id)).map((c) => ({ ...c }));
    if (!S.connected) {
      components.forEach((c) => { c.status = c.id === 'control' ? 'down' : 'off'; c.detail = c.id === 'control' ? 'unreachable' : `last known: ${c.detail}`; });
    }
    $('#health').innerHTML = components.map((c) => `
      <span class="chip st-${esc(c.status)}" title="${esc(c.name)}: ${esc(c.detail)}">
        <span class="dot"></span><span class="chip-name">${esc(c.name)}</span><span class="chip-detail">${esc(c.detail)}</span>
      </span>`).join('');
  }

  // ------------------------------------------------------------------ agent cards
  function buildCards(platforms) {
    $('#agents').innerHTML = platforms.map((p) => `
      <article class="panel card" style="--pc:${esc(p.color)}" data-platform="${esc(p.platform)}">
        <div class="card-top">
          <span class="card-title">${esc(p.display_name)}</span>
          <span class="tag">${esc(p.mode)}</span>
          <span class="card-state badge" data-f="state">—</span>
        </div>
        <div class="card-reason" data-f="reason"></div>
        <div class="card-topic" data-f="topic">—</div>
        <div class="stages" data-f="stages"></div>
        <div class="bar" data-f="barwrap"><i data-f="bar"></i></div>
        <div class="bar-meta"><span data-f="stageinfo"></span><span data-f="eta"></span></div>
        <div class="card-numbers">
          <div><div class="big" data-f="items">0</div><div class="big-label">comments</div></div>
          <div><div class="big" style="font-size:20px" data-f="rate">0</div><div class="big-label">per min</div></div>
          <svg class="spark" viewBox="0 0 120 38" preserveAspectRatio="none"><path class="area" data-f="spark-area"/><path class="line" data-f="spark-line"/></svg>
        </div>
        <div class="card-meta">
          <span class="heart" data-f="heart" title="Last output from the collector">♥ —</span>
          <span data-f="attempt"></span><span data-f="pid"></span><span data-f="worker"></span>
        </div>
        <div class="card-queue" data-f="queue"></div>
        <div class="card-session" data-f="session" hidden></div>
        <div class="card-actions">
          <button data-act="restart" data-platform="${esc(p.platform)}" title="Kill the running collector and start it again (no attempt used)">⟳ Restart</button>
          <button data-act="resume" data-platform="${esc(p.platform)}" data-f="resume" class="warn" title="Continue this platform">▶ Resume</button>
          <button data-act="show-platform" data-platform="${esc(p.platform)}">Details</button>
        </div>
      </article>`).join('');
  }

  function sparkPaths(values) {
    const max = Math.max(1, ...values);
    const step = 120 / Math.max(1, values.length - 1);
    const points = values.map((v, i) => [i * step, 36 - (v / max) * 32]);
    const line = points.map(([x, y], i) => `${i ? 'L' : 'M'}${x.toFixed(1)},${y.toFixed(1)}`).join(' ');
    return { line, area: `${line} L120,38 L0,38 Z` };
  }

  function renderAgents() {
    const platforms = S.snap.platforms;
    const key = platforms.map((p) => p.platform + p.color).join('|');
    if (key !== S.cardsKey) { buildCards(platforms); S.cardsKey = key; }
    for (const p of platforms) {
      const card = $(`.card[data-platform="${p.platform}"]`);
      if (!card) continue;
      const f = (name) => card.querySelector(`[data-f="${name}"]`);
      const task = p.active;
      const state = f('state');
      state.textContent = HEALTH_LABEL[p.health] || p.health;
      state.className = `card-state badge st-${p.health}`;
      f('reason').textContent = p.reason || '';
      f('reason').title = p.reason || '';
      f('topic').textContent = task ? `“${task.topic}”` : current().topic ? `“${current().topic}”` : 'No active topic';
      const stageNames = p.stages || [];
      const index = task ? task.stage_index ?? stageNames.indexOf(task.stage) : -1;
      const allDone = !task && p.health === 'done';
      f('stages').innerHTML = stageNames.map((name, i) => `<span class="stage ${allDone || (task && i < index) ? 'done' : task && i === index ? 'now' : ''}">${esc(name)}</span>`).join('');
      const fraction = task ? task.fraction || 0 : allDone ? 1 : 0;
      f('bar').style.width = `${Math.round(fraction * 100)}%`;
      f('barwrap').classList.toggle('indeterminate', Boolean(task && task.status === 'starting'));
      f('stageinfo').textContent = task ? `${task.stage || 'starting'}${task.stage_total ? ` ${fmt(task.stage_done)}/${fmt(task.stage_total)}` : ''} · ${Math.round(fraction * 100)}%` : '';
      f('eta').textContent = task && task.eta_seconds ? `ETA ${dur(task.eta_seconds)}` : task && task.message ? clip(task.message, 34) : '';
      f('items').textContent = fmt(current().platform_items[p.platform] || 0);   // the current topic only
      f('rate').textContent = fmt(Math.round(p.health === 'running' ? p.rate_per_min || 0 : 0));
      const spark = sparkPaths(p.spark || []);
      f('spark-line').setAttribute('d', spark.line);
      f('spark-area').setAttribute('d', spark.area);
      const heart = f('heart');
      heart.dataset.ts = task?.last_activity_at || '';
      f('attempt').textContent = task ? (S.snap.run.continuous ? `pass ${(task.passes || 0) + 1}` + (task.failures ? ` · try ${task.failures + 1}/${task.max_attempts}` : '')
        : `try ${task.attempt}/${task.max_attempts}`) : '';
      f('pid').textContent = task?.pid ? `pid ${task.pid}` : '';
      const workers = p.workers.map((w) => `${w.host}${w.status === 'offline' ? ' (offline)' : ''}`);
      f('worker').textContent = workers.length ? `⚙ ${workers.join(', ')}` : '⚙ no worker';
      const ids = new Set(current().task_ids);
      const mine = S.snap.tasks.filter((x) => x.platform === p.platform && ids.has(x.task_id));
      const t = mine.reduce((acc, x) => { acc[x.state] = (acc[x.state] || 0) + 1; return acc; }, {});
      const done = (t.succeeded || 0) + (t.partial || 0);
      const resting = mine.filter(isPassWait).length;
      f('queue').innerHTML = [['done', done], ['running', t.running], ['queued', t.queued], ['between passes', resting],
        ['retrying', (t.retry_wait || 0) - resting], ['needs you', t.blocked], ['failed', t.failed], ['stopped', t.cancelled]]
        .filter(([, n]) => n > 0).map(([label, n]) => `<span class="q"><b>${n}</b> ${label}</span>`).join('') || '<span class="q">no tasks</span>';
      const session = p.session;   // the saved sign-in: until when, and whether it renews itself
      f('session').hidden = !session;
      if (session) {
        f('session').textContent = `🔑 ${session.message}${session.automatic ? ' · signs in again by itself' : ''}`;
        f('session').className = `card-session ${session.state === 'ok' ? '' : 'warn'}`;
        f('session').title = session.automatic ? 'When this sign-in ends, the collector signs in again with the username and password in .env.'
          : `When this sign-in ends you will be asked to sign in again. To sign in: ${session.renew || 'see the README'}`;
      }
      const halted = p.paused || p.blocked_reason || p.circuit !== 'closed';
      f('resume').hidden = !halted;
      card.querySelector('[data-act="restart"]').disabled = !(t.running || t.retry_wait);
    }
    tickTimes();
  }

  // ------------------------------------------------------------------ task matrix
  function cellFor(task) {
    if (!task) return '<span class="faint">—</span>';
    const p = platformOf(task.platform);
    const halted = p && (p.paused || p.blocked_reason);
    let cls = task.state, icon = '•', text = task.state, mini = '';
    switch (task.state) {
      case 'succeeded': icon = '✓'; text = fmt(task.items); cls = 'done'; break;
      case 'partial': icon = '◐'; text = `${fmt(task.items)} partial`; break;
      case 'failed': icon = '✗'; text = task.items ? `failed · ${fmt(task.items)}` : 'failed'; break;
      case 'cancelled': icon = '⊘'; text = task.items ? `stopped · ${fmt(task.items)} kept` : 'stopped'; break;
      case 'blocked': icon = '✋'; text = 'needs you'; break;
      case 'retry_wait':
        if (isPassWait(task)) {
          icon = '↻'; cls = 'resting';
          text = `${compact(task.items)} · <span data-until="${task.next_attempt_at || ''}" data-label="pass ${task.passes + 1} in">next pass</span>`;
        } else { icon = '⟳'; text = `<span data-until="${task.next_attempt_at || ''}">retry</span>`; cls = 'retrying'; }
        break;
      case 'queued': icon = halted ? '⏸' : '•'; text = halted ? 'held' : 'queued'; break;
      case 'running':
        if (task.status === 'waiting') { icon = '⏳'; text = 'waiting'; cls = 'waiting'; }
        else if (task.status === 'needs_human') { icon = '✋'; text = 'needs you'; cls = 'needs_human'; }
        else {
          icon = '▶';
          text = S.snap.run.continuous ? `pass ${(task.passes || 0) + 1} · ${compact(task.items)}`
            : `${Math.round((task.fraction || 0) * 100)}% · ${compact(task.items)}`;
        }
        mini = `<span class="mini"><i style="width:${Math.round((task.fraction || 0) * 100)}%"></i></span>`;
        break;
      default: break;
    }
    return `<button class="cell st-${cls}" data-act="show-task" data-task="${esc(task.task_id)}" title="${esc(task.reason || task.state)}">
      <span class="ic">${icon}</span><span class="tx">${text}</span>${mini}</button>`;
  }

  function renderMatrix() {
    const { run, platforms, tasks, merge } = S.snap;
    const sig = JSON.stringify([run.topics, run.topic_parents, run.keywords, run.queue, run.stop_requested, run.continuous, tasks.map((t) => [t.task_id, t.state, t.status, Math.round((t.fraction || 0) * 100), t.items, t.next_attempt_at, t.passes]),
      platforms.map((p) => [p.paused, p.blocked_reason]), merge.topic_rows]);
    if (sig === S.matrixSig) return;
    S.matrixSig = sig;
    const byKey = new Map(tasks.map((t) => [`${t.topic}|${t.platform}`, t]));
    const merged = (topic) => Object.values(merge.topic_rows || {}).reduce((acc, rows) => acc + (rows[topic] || 0), 0);
    const cols = platforms.length + 2;
    const head = `<tr><th>Topic</th>${platforms.map((p) => `<th style="color:${esc(p.color)}">${esc(p.display_name)}</th>`).join('')}<th>Merged</th></tr>`;
    const parents = run.topic_parents || {};
    const keywords = run.keywords || {};
    const queue = run.queue || run.topics.filter((t) => !parents[t]).map((topic) => ({ topic, section: 'next' }));
    const next = queue.filter((q) => q.section === 'next');
    const btn = (act, topic, text, title, cls = '') => `<button class="topic-tool ${cls}" data-act="${act}" data-topic="${esc(topic)}" title="${esc(title)}">${text}</button>`;
    const toolsFor = (q) => {
      const dl = btn('download-topic', q.topic, '⬇ CSV', "Download this topic's comments CSV (its keywords and related topics included)");
      if (q.section === 'running') {
        return btn('finish-topic', q.topic, '■ Finish & save', 'Stop this topic, keep what was collected, and start the next topic in the queue', 'danger-ghost')
          + btn('add-keywords', q.topic, '＋ keyword', 'Add keywords to this topic (same CSV)') + dl;
      }
      if (q.section === 'next') {
        const i = next.indexOf(q);
        return (i > 0 ? btn('topic-top', q.topic, '⤒ Run next', 'Make this the next topic to run') : '')
          + btn('add-keywords', q.topic, '＋ keyword', 'Add keywords to this topic (same CSV)')
          + btn('remove-topic', q.topic, '✕ Remove', 'Take this topic out of the queue (anything collected stays in its CSV)', 'danger-ghost') + dl;
      }
      if (q.section === 'held') {
        const busy = queue.some((x) => x.section === 'running');
        return btn('resume-topic', q.topic, '▶ Resume', busy ? 'Resume once the running topic is finished, or after Stop & save'
          : 'Continue this topic where it stopped, into the same CSV', `start-btn${busy ? ' is-disabled' : ''}`)
          + btn('add-keywords', q.topic, '＋ keyword', 'Add keywords to this topic (same CSV)') + dl;
      }
      return `<span class="tag ${q.removed ? '' : 'kw-tag'}">${q.removed ? 'removed' : 'done'}</span>` + dl;
    };
    const taskRow = (name, kind, q, label) => `<tr class="${kind} sec-${q.section}">
        <td class="topic" title="${esc(label)}">${kind === 'topic-row' ? '' : '<span class="related-mark">↳</span>'}<button class="topic-folder" data-act="open-topic"
        data-topic="${esc(name)}" title="Open the topic's folder (its comments.csv and posts.csv)">📂</button><span class="topic-name">${esc(name)}</span>${kind === 'keyword' ? '<span class="tag kw-tag">keyword</span>' : kind === 'related' ? '<span class="tag">related</span>' : ''}</td>
      ${platforms.map((p) => `<td>${cellFor(byKey.get(`${name}|${p.platform}`))}</td>`).join('')}
      <td class="merged-cell">${merged(name) ? fmt(merged(name)) : '<span class="faint">—</span>'}</td></tr>`;
    const group = (q) => {
      const subs = [...(keywords[q.topic] || []).map((k) => [k, 'keyword', `${k}: keyword of “${q.topic}”, appended to its CSV`]),
        ...run.topics.filter((t) => parents[t] === q.topic).map((t) => [t, 'related', `${t}: related topic of “${q.topic}” (found in its data), appended to its CSV`])];
      return taskRow(q.topic, 'topic-row', q, q.topic).replace('</td>', `<span class="topic-tools">${toolsFor(q)}</span></td>`)
        + subs.map(([name, kind, label]) => taskRow(name, kind, q, label)).join('');
    };
    const savedRow = (q) => `<tr class="saved-row"><td colspan="${cols}"><span class="saved-item">
        <button class="topic-folder" data-act="open-topic" data-topic="${esc(q.topic)}" title="Open the topic's folder">📂</button>
        <span class="topic-name">${esc(q.topic)}</span><span class="tag ${q.removed ? '' : 'kw-tag'}">${q.removed ? 'removed' : 'saved'}</span>
        <span class="faint">${fmt((merge.topic_files?.[q.topic] || {}).comments || 0)} comments</span>
        ${btn('download-topic', q.topic, '⬇ CSV', "Download this topic's CSV")}</span></td></tr>`;
    const section = (name, title, extra = '') => {
      const items = queue.filter((q) => q.section === name);
      if (name === 'finished') return items.length ? `<tr class="section-row"><td colspan="${cols}"><span class="section-title">${title}</span></td></tr>` + items.map(savedRow).join('') : '';
      if (!items.length && name !== 'running') return '';
      return `<tr class="section-row"><td colspan="${cols}"><span class="section-title">${title}</span>${extra}</td></tr>`
        + (items.length ? items.map(group).join('') : `<tr><td colspan="${cols}" class="faint empty-row">${run.stop_requested ? 'Stopped. Click Start to run the next topic.' : 'Nothing running.'}</td></tr>`);
    };
    const startBtn = run.stop_requested && next.length ? '<button class="topic-tool start-btn" data-act="start-queue" title="Run the next topic in the queue">▶ Start</button>' : '';
    const held = queue.filter((q) => q.section === 'held');
    const busyNow = queue.some((q) => q.section === 'running');
    const rows = section('running', 'Now running')
      + section('held', `On hold · ${held.length}`, held.length ? `<span class="faint section-note">${busyNow
        ? 'Resume is available once the running topic is finished, or after Stop &amp; save' : 'ready to resume'}</span>` : '')
      + section('next', `Up next · ${next.length}`, startBtn + (run.stop_requested && next.length ? '<span class="faint section-note">waiting after Stop &amp; save</span>' : ''))
      + section('finished', 'Saved topics · out of the queue');
    $('#matrix').innerHTML = head + rows;
    const counts = tasks.reduce((acc, t) => { acc[t.state] = (acc[t.state] || 0) + 1; return acc; }, {});
    $('#task-summary').textContent = Object.entries(counts).map(([k, v]) => `${v} ${k.replace('_', ' ')}`).join(' · ');
    tickTimes();
  }

  // Run next: the topic moves to the front of the topics up next; the running topic stays first.
  async function moveTopic(topic, delta) {
    const queue = S.snap?.run.queue || [];
    const running = queue.filter((q) => q.section === 'running').map((q) => q.topic);
    const next = queue.filter((q) => q.section === 'next').map((q) => q.topic);
    const from = next.indexOf(topic);
    if (from < 0) return;
    const to = delta === 'top' ? 0 : Math.max(0, Math.min(next.length - 1, from + delta));
    next.splice(from, 1);
    next.splice(to, 0, topic);
    const data = await act('reorder_topics', { order: [...running, ...next] }, { quiet: true });
    if (data) S.matrixSig = '';
  }

  // ------------------------------------------------------------------ incidents
  function sourceTag(d) {
    if (d.llm_status === 'pending') return '<span class="tag src-claude">Claude is analysing…</span>';
    if (d.source === 'claude') return `<span class="tag src-claude" title="Diagnosed by Claude">Claude${d.model ? ' · ' + esc(d.model) : ''}</span>`;
    if (d.source === 'rules') return `<span class="tag src-rules" title="Matched a known-error rule">rule · ${esc(d.rule_id || '')}</span>`;
    if (d.source === 'agent') return '<span class="tag">collector</span>';
    return '<span class="tag src-heuristic" title="No rule matched; showing the failing line">unrecognised</span>';
  }

  function renderIncidents() {
    const all = S.snap.incidents;
    const list = S.incidentFilter === 'open' ? all.filter((i) => i.status === 'open') : all;
    const sig = JSON.stringify([S.incidentFilter, [...S.expanded], list.map((i) => [i.incident_id, i.updated_at, i.status, i.count, i.diagnosis.llm_status, i.action_taken])]);
    if (sig === S.incidentSig) return;
    S.incidentSig = sig;
    if (!list.length) {
      $('#incidents').innerHTML = `<div class="empty">${all.length ? 'No open incidents. Everything that went wrong has recovered.' : 'No incidents yet. Errors show up here with their cause and fix.'}</div>`;
      return;
    }
    $('#incidents').innerHTML = list.map((incident) => {
      const d = incident.diagnosis;
      const open = S.expanded.has(incident.incident_id);
      const evidence = incident.traceback || (incident.tail || []).join('\n') || d.exception || '';
      return `<article class="incident ${esc(incident.status)}" style="--sev:${SEV[d.severity] || '#64748b'}">
        <div class="inc-head">
          <span class="inc-title">${esc(d.title)}</span>
          <span class="tag" style="color:${esc(pcolor(incident.platform))}">${esc(pname(incident.platform))}</span>
          ${sourceTag(d)}
          ${incident.count > 1 ? `<span class="inc-count">×${incident.count}</span>` : ''}
          <span class="tag">${esc(incident.status)}</span>
        </div>
        <div class="inc-meta"><span data-ago="${isoTs(incident.updated_at) || ''}"></span> · ${esc((incident.topics || []).join(', '))}${incident.live ? ' · collector kept running' : ` · attempt ${incident.attempt || 1}`}${d.frame && !/traceback/.test(d.frame) ? ` · ${esc(d.frame)}` : ''}</div>
        <div class="inc-sec">What happened</div>
        <div class="inc-text">${codeify(d.explanation)}</div>
        <div class="inc-sec">How to fix</div>
        <ol class="inc-fix">${(d.fix || []).filter(Boolean).map((step) => `<li>${codeify(step)}</li>`).join('')}</ol>
        ${incident.action_taken ? `<div class="inc-action">⚙ <b>Pipeline did:</b> ${esc(incident.action_taken)}</div>` : ''}
        ${incident.resolution ? `<div class="inc-action res">✓ ${esc(incident.resolution)}</div>` : ''}
        <div class="inc-foot">
          ${evidence ? `<button data-act="toggle-trace" data-id="${esc(incident.incident_id)}">${open ? 'Hide' : 'Show'} error output</button>` : ''}
          ${incident.status === 'open' ? `<button data-act="ack" data-id="${esc(incident.incident_id)}">Acknowledge</button>` : ''}
          ${d.needs_human && incident.status === 'open' ? `<button class="warn" data-act="resume" data-platform="${esc(incident.platform)}">▶ Fixed it, resume ${esc(pname(incident.platform))}</button>` : ''}
          ${incident.task_id ? `<button data-act="show-task" data-task="${esc(incident.task_id)}">Task</button>` : ''}
        </div>
        ${open ? `<pre class="trace">${esc(evidence)}</pre>` : ''}
      </article>`;
    }).join('');
    tickTimes();
  }

  function notify() {
    for (const incident of S.snap.incidents) {
      const before = S.seenIncidents.get(incident.incident_id);
      S.seenIncidents.set(incident.incident_id, incident.status);
      if (S.first) continue;
      const d = incident.diagnosis;
      if (!before && !incident.live) {
        toast(`<b>${esc(pname(incident.platform))}:</b> ${esc(d.title)}<br><span class="dim">${esc(clip(incident.action_taken || d.explanation, 160))}</span>`,
          d.needs_human ? 'human' : 'err');
      } else if (before === 'open' && incident.status === 'resolved') {
        toast(`<b>${esc(pname(incident.platform))} recovered:</b> ${esc(clip(incident.resolution, 140))}`, 'ok');
      }
    }
  }

  // ------------------------------------------------------------------ banner
  function renderBanner() {
    const banner = $('#banner');
    if (!S.connected && S.lostSince) {
      const since = new Date(S.lostSince).toLocaleTimeString();
      const sig = `lost${since}`;
      if (S.bannerSig !== sig) {
        S.bannerSig = sig;
        banner.className = 'banner lost';
        banner.innerHTML = `<span>⚠</span><div class="grow"><b>Control plane unreachable</b> since ${esc(since)} (<span data-lost></span>).
          ${esc(S.lostReason || 'It crashed, was stopped, or this computer slept.')} Collectors on workers keep running and report back when it returns.
          Showing the last known state. Restart it with <code>python -m pipeline up --resume</code>.</div>`;
        banner.hidden = false;
      }
      return;
    }
    const run = S.snap?.run;
    if (run?.stop_requested && (run.status === 'running' || run.status === 'completed')) {
      const merge = S.snap.merge || {};
      const running = S.snap.tasks.filter((t) => t.state === 'running').length;
      const done = run.status === 'completed' && merge.status !== 'running';
      const saved = S.snap.last_saved?.topics || [];
      const nextUp = (run.queue || []).find((q) => q.section === 'next');
      const heldUp = (run.queue || []).find((q) => q.section === 'held');
      const sig = `stop${run.status}${running}${merge.status}${JSON.stringify(saved)}${nextUp?.topic}${heldUp?.topic}`;
      if (S.bannerSig !== sig) {
        S.bannerSig = sig;
        banner.className = `banner ${done ? 'saved' : 'stopping'}`;
        banner.innerHTML = done
          ? `<span>✓</span><div class="grow"><b>Stopped and saved.</b> ${saved.map((t) => `“${esc(t.topic)}”: ${fmt(t.rows)} comments in <code>${esc(t.file)}</code>`).join('; ')}.
              It is out of the queue. ${nextUp ? `Next topic: <b>${esc(nextUp.topic)}</b>, with a new CSV of its own.` : 'Add a topic to start a new CSV.'}</div>
              ${saved.map((t) => t.rows ? `<button class="primary" data-act="download-topic" data-topic="${esc(t.topic)}">⬇ ${esc(clip(t.topic, 22))} CSV</button>` : '').join('')}
              ${heldUp ? `<button class="topic-tool start-btn" data-act="resume-topic" data-topic="${esc(heldUp.topic)}">▶ Resume “${esc(clip(heldUp.topic, 22))}”</button>` : ''}
              ${nextUp ? '<button class="topic-tool start-btn" data-act="start-queue">▶ Start next topic</button>' : ''}`
          : `<span>■</span><div class="grow"><b>Stopping:</b> ${running ? `waiting for ${running} collector(s) to save and exit` : 'running the final merge'}…
              The topic's CSV is merged once they have.</div>`;
        banner.hidden = false;
      }
      return;
    }
    if (run?.status === 'on_hold') {
      const heldUp = (run.queue || []).find((q) => q.section === 'held');
      const sig = `hold${heldUp?.topic}`;
      if (heldUp && S.bannerSig !== sig) {
        S.bannerSig = sig;
        banner.className = 'banner saved';
        banner.innerHTML = `<span>⏸</span><div class="grow"><b>“${esc(heldUp.topic)}” is on hold.</b> The topic collected in its place has finished.
            Resume it to continue where it stopped, into its own CSV.</div>
          <button class="topic-tool start-btn" data-act="resume-topic" data-topic="${esc(heldUp.topic)}">▶ Resume “${esc(clip(heldUp.topic, 22))}”</button>`;
        banner.hidden = false;
      }
      if (heldUp) return;
    }
    const needs = (S.snap?.platforms || []).filter((p) => p.health === 'needs_human');
    if (needs.length) {
      const sig = 'human' + needs.map((p) => p.platform + p.reason).join();
      if (S.bannerSig !== sig) {
        S.bannerSig = sig;
        banner.className = 'banner human';
        banner.innerHTML = needs.map((p) => `<span>✋</span><div class="grow"><b>${esc(p.display_name)} needs you:</b> ${esc(p.reason)}.
          The other platforms keep running. The fix is in the incident list.</div>
          ${p.blocked_reason ? `<button class="warn" data-act="resume" data-platform="${esc(p.platform)}">▶ Resume ${esc(p.display_name)}</button>` : ''}`).join('');
        banner.hidden = false;
      }
      return;
    }
    S.bannerSig = '';
    banner.hidden = true;
  }

  // ------------------------------------------------------------------ console
  function passes(event) {
    const f = S.log;
    if ((LEVELS[event.level] || 20) < (LEVELS[f.level] || 0)) return false;
    if (f.platform === 'system' ? event.platform : f.platform !== 'all' && event.platform !== f.platform) return false;
    if (f.text && !`${event.msg} ${event.topic || ''} ${event.component}`.toLowerCase().includes(f.text)) return false;
    return true;
  }
  function lineHtml(event) {
    const who = event.platform ? pname(event.platform) : event.component;
    return `<div class="ln lv-${esc(event.level)} k-${esc(event.kind)}"><span class="t">${esc((event.ts || '').slice(11, 19))}</span>`
      + `<span class="lv">${esc((event.level || '').toUpperCase())}</span>`
      + `<span class="src" style="color:${event.platform ? esc(pcolor(event.platform)) : '#8b9bb4'}" title="${esc(event.component)}${event.task_id ? ' · ' + esc(event.task_id) : ''}">${esc(who)}</span>`
      + `<span class="m">${esc(event.msg)}</span></div>`;
  }
  function renderConsole(full) {
    const box = $('#console');
    if (full) box.innerHTML = S.logs.filter(passes).slice(-1200).map(lineHtml).join('');
    if (S.log.follow) box.scrollTop = box.scrollHeight;
  }
  function onEvents(batch) {
    const box = $('#console');
    const fresh = batch.filter((e) => e.seq > S.seq);
    if (!fresh.length) return;
    S.seq = fresh[fresh.length - 1].seq;
    S.logs.push(...fresh);
    if (S.logs.length > 4000) S.logs.splice(0, S.logs.length - 4000);
    fresh.filter((e) => e.component === 'related' && e.kind === 'plan' && e.data?.parent)
      .forEach((e) => toast(`<b>Related topic added:</b> “${esc(e.data.topic)}” for “${esc(e.data.parent)}”<br><span class="dim">${esc(e.data.why || '')}</span>`, 'ok'));
    const html = fresh.filter(passes).map(lineHtml).join('');
    if (html) {
      box.insertAdjacentHTML('beforeend', html);
      while (box.children.length > 1200) box.firstChild.remove();
      if (S.log.follow) box.scrollTop = box.scrollHeight;
    }
  }
  function renderLogPlatforms() {
    const seg = $('#log-platforms');
    const key = S.snap.platforms.map((p) => p.platform).join('|');
    if (seg.dataset.key === key) return;
    seg.dataset.key = key;
    const items = [['all', 'All'], ...S.snap.platforms.map((p) => [p.platform, p.display_name]), ['system', 'System']];
    seg.innerHTML = items.map(([value, label]) => `<button data-log-platform="${esc(value)}" class="${S.log.platform === value ? 'on' : ''}">${esc(label)}</button>`).join('');
  }

  // ------------------------------------------------------------------ drawer
  async function renderDrawer(fetchLog = true) {
    const task = S.snap?.tasks.find((t) => t.task_id === S.drawerTask);
    if (!task) return;
    const drawer = $('#drawer');
    drawer.hidden = false;
    $('#drawer-title').innerHTML = `<span style="color:${esc(pcolor(task.platform))}">${esc(pname(task.platform))}</span> · ${esc(task.topic)}`;
    const body = $('#drawer-body');
    const history = (task.history || []).map((h) => `<tr><td>${h.attempt}</td><td>${esc(clock(h.started_at))}</td>
      <td>${esc(h.outcome || 'running')}</td><td>${h.exit_code ?? ''}</td><td>${h.duration_seconds != null ? dur(h.duration_seconds) : ''}</td>
      <td>${esc(clip(h.marker || '', 60))}</td></tr>`).join('');
    const keep = body.querySelector('pre.trace')?.textContent;
    body.innerHTML = `
      <dl class="kv">
        <dt>State</dt><dd class="st-${esc(task.state)}">${esc(task.state)}${task.reason ? ' — ' + esc(task.reason) : ''}</dd>
        <dt>Comments</dt><dd>${fmt(task.items)}</dd>
        <dt>Stage</dt><dd>${esc(task.stage || '—')} ${task.stage_total ? `${fmt(task.stage_done)}/${fmt(task.stage_total)}` : ''}</dd>
        <dt>Attempts</dt><dd>${task.attempt} (failures ${task.failures}/${task.max_attempts})${task.passes ? ` · ${task.passes} pass${task.passes === 1 ? '' : 'es'} done` : ''}</dd>
        <dt>Worker</dt><dd>${esc(task.worker_id || '—')} ${task.pid ? `· pid ${task.pid}` : ''}</dd>
        <dt>Raw output</dt><dd class="mono">${esc(task.output_dir)}</dd>
      </dl>
      <div class="card-actions">
        <button data-act="retry-task" data-task="${esc(task.task_id)}">↻ Retry</button>
        <button data-act="stop-task" data-task="${esc(task.task_id)}">■ Stop</button>
      </div>
      <div><div class="inc-sec">Attempts</div>
        <table class="hist"><tr><th>#</th><th>started</th><th>outcome</th><th>exit</th><th>took</th><th>note</th></tr>${history || '<tr><td colspan="6" class="faint">not started</td></tr>'}</table></div>
      <div><div class="inc-sec">Collector output (last lines)</div><pre class="trace" id="drawer-log">${esc(keep || 'loading…')}</pre></div>`;
    if (fetchLog) loadDrawerLog(task.task_id);
  }
  async function loadDrawerLog(taskId) {
    try {
      const response = await fetch(`/api/tasks/${encodeURIComponent(taskId)}/log`, { headers: { 'X-Pipeline-Token': TOKEN } });
      const text = response.ok ? await response.text() : `(no log: HTTP ${response.status})`;
      const pre = $('#drawer-log');
      if (pre && S.drawerTask === taskId) { pre.textContent = text || '(no output yet)'; pre.scrollTop = pre.scrollHeight; }
    } catch { /* offline: keep the last text */ }
  }
  setInterval(() => { if (S.drawerTask && S.connected) loadDrawerLog(S.drawerTask); }, 3000);

  // ------------------------------------------------------------------ time-based text
  function tickTimes() {
    if (!S.snap) return;
    const run = S.snap.run;
    const end = run.finished_at ? isoTs(run.finished_at) : serverNow();
    $('#run-elapsed').textContent = run.created_ts ? `⏱ ${dur(end - run.created_ts)}` : '';
    document.querySelectorAll('[data-ago]').forEach((el) => {
      el.textContent = el.dataset.ago ? (el.dataset.agoPrefix || '') + ago(Number(el.dataset.ago)) : '';
    });
    document.querySelectorAll('[data-until]').forEach((el) => {
      const until = Number(el.dataset.until);
      const label = el.dataset.label || 'retry in';
      el.textContent = until ? `${label} ${dur(until - serverNow())}` : label.replace(/ in$/, '');
    });
    document.querySelectorAll('.heart').forEach((el) => {
      const ts = Number(el.dataset.ts);
      if (!ts) { el.textContent = '♥ —'; el.className = 'heart'; return; }
      const age = serverNow() - ts;
      el.textContent = `♥ ${dur(age)} ago`;
      el.className = `heart ${age > 120 ? 'dead' : age > 30 ? 'late' : ''}`;
    });
    const lost = document.querySelector('[data-lost]');
    if (lost && S.lostSince) lost.textContent = dur((Date.now() - S.lostSince) / 1000);
  }

  // ------------------------------------------------------------------ interactions
  document.addEventListener('click', async (event) => {
    const logButton = event.target.closest('[data-log-platform]');
    if (logButton) {
      S.log.platform = logButton.dataset.logPlatform;
      document.querySelectorAll('[data-log-platform]').forEach((b) => b.classList.toggle('on', b === logButton));
      renderConsole(true);
      return;
    }
    const filterButton = event.target.closest('[data-filter]');
    if (filterButton) {
      S.incidentFilter = filterButton.dataset.filter;
      document.querySelectorAll('[data-filter]').forEach((b) => b.classList.toggle('on', b === filterButton));
      S.incidentSig = '';
      renderIncidents();
      return;
    }
    const el = event.target.closest('[data-act]');
    if (!el) return;
    const { act: action, platform, task, id } = el.dataset;
    switch (action) {
      case 'add-topics': openTopicsDialog(); break;
      case 'add-keywords': openTopicsDialog(el.dataset.topic); break;
      case 'topic-top': moveTopic(el.dataset.topic, 'top'); break;
      case 'finish-topic':
        if (confirm(`Finish “${el.dataset.topic}”? Its collectors stop and save, and the next topic in the queue starts.`)) act('finish_topic', { topic: el.dataset.topic });
        break;
      case 'remove-topic':
        if (confirm(`Remove “${el.dataset.topic}” from the queue? Anything already collected stays in its CSV.`)) act('remove_topic', { topic: el.dataset.topic });
        break;
      case 'start-queue': act('start_queue'); break;
      case 'hold-topic': act('hold_topic'); break;
      case 'resume-topic':
        if (el.classList.contains('is-disabled')) { toast('Resume is available once the running topic is finished, or after Stop &amp; save.', 'err'); break; }
        act('resume_topic', { topic: el.dataset.topic });
        break;
      case 'download-topic':
        window.location.href = `/api/download/topic?topic=${encodeURIComponent(el.dataset.topic)}&token=${encodeURIComponent(TOKEN)}`;
        break;
      case 'merge': act('merge'); break;
      case 'stop-run': {
        const live = S.snap?.tasks.filter((t) => t.state === 'running').length || 0;
        $('#stop-dialog-count').textContent = `${live} collector(s) running · ${fmt(S.snap?.merge?.rows || 0)} comments merged so far.`;
        $('#stop-dialog').showModal();
        break;
      }
      case 'retry-failed': act('retry_failed'); break;
      case 'open-folder':
      case 'open-topic': {
        const data = await act('open_folder', action === 'open-topic' ? { topic: el.dataset.topic } : {});
        if (data && !data.ok && data.path) toast(`Explorer could not be opened from here. The files are in:<br><code>${esc(data.path)}</code>`);
        break;
      }
      case 'download':
        if (S.snap?.merge?.outputs?.comments) window.location.href = `/api/download/comments?token=${encodeURIComponent(TOKEN)}`;
        break;
      case 'pause': act('pause', { platform }); break;
      case 'resume': act('resume', { platform }); break;
      case 'restart': act('restart', { platform }); break;
      case 'retry-task': act('retry_task', { task_id: task }); break;
      case 'stop-task': act('stop_task', { task_id: task }); break;
      case 'ack': act('ack', { incident_id: id }); break;
      case 'toggle-trace':
        if (S.expanded.has(id)) S.expanded.delete(id); else S.expanded.add(id);
        S.incidentSig = '';
        renderIncidents();
        break;
      case 'show-task': S.drawerTask = task; renderDrawer(true); break;
      case 'show-platform': {
        const p = platformOf(platform);
        const pick = p?.active || S.snap.tasks.find((t) => t.platform === platform && t.state !== 'succeeded') || S.snap.tasks.find((t) => t.platform === platform);
        if (pick) { S.drawerTask = pick.task_id; renderDrawer(true); }
        break;
      }
      case 'close-drawer': S.drawerTask = null; $('#drawer').hidden = true; break;
      default: break;
    }
  });
  document.addEventListener('keydown', (event) => { if (event.key === 'Escape' && S.drawerTask) { S.drawerTask = null; $('#drawer').hidden = true; } });

  function openTopicsDialog(target = '') {
    const select = $('#topics-target');
    const parents = S.snap?.run.topic_parents || {};
    const topics = (S.snap?.run.topics || []).filter((t) => !parents[t]);
    select.innerHTML = '<option value="">New topic(s)</option>' + topics.map((t) =>
      `<option value="${esc(t)}">Keywords for “${esc(clip(t, 40))}”</option>`).join('');
    select.value = topics.includes(target) ? target : '';
    syncTopicsDialog();
    $('#topics-dialog').showModal();
    (select.value ? $('#keywords-input') : $('#topics-input')).focus();
  }
  function syncTopicsDialog() {
    const existing = !!$('#topics-target').value;
    $('#topics-new').hidden = existing;
    $('#keywords-hint').textContent = existing ? '(required)' : '(optional, for a single new topic)';
    $('#topics-submit').textContent = existing ? 'Add keywords' : 'Add & start';
  }
  $('#topics-target').addEventListener('change', syncTopicsDialog);

  $('#topics-form').addEventListener('submit', async (event) => {
    if (event.submitter?.value !== 'ok') return;
    const target = $('#topics-target').value;
    const text = $('#topics-input').value.trim();
    const keywords = $('#keywords-input').value.trim();
    if (target ? !keywords : !text) { event.preventDefault(); return; }
    const body = target ? { topic: target, keywords } : { topics: text };
    if (!target && keywords) {
      if (text.split(/[\n,]/).filter((t) => t.trim()).length !== 1) {
        event.preventDefault();
        toast('Keywords can be added to one topic at a time. Enter a single topic, or add the topics first.', 'err');
        return;
      }
      body.keywords = keywords;
    }
    const from = $('#topics-from').value, to = $('#topics-to').value;
    if (from) body.date_from = from;
    if (to) body.date_to = to;
    const data = await act(target ? 'add_keywords' : 'add_topics', body, { quiet: true });
    if (!data) return;
    $('#topics-input').value = '';
    $('#keywords-input').value = '';
    $('#topics-from').value = '';
    $('#topics-to').value = '';
    const names = Object.keys(data.folders || {});
    const open = names.length === 1
      ? `<br><button class="toast-btn" data-act="open-topic" data-topic="${esc(names[0])}">📂 Open its folder</button>` : '';
    toast(`${esc(data.message)}${open}`, 'ok');
  });
  $('#stop-form').addEventListener('submit', (event) => {
    if (event.submitter?.value === 'ok') act('stop_run');
  });
  $('#log-level').addEventListener('change', (event) => { S.log.level = event.target.value; renderConsole(true); });
  $('#log-search').addEventListener('input', (event) => { S.log.text = event.target.value.trim().toLowerCase(); renderConsole(true); });
  $('#log-follow').addEventListener('change', (event) => { S.log.follow = event.target.checked; renderConsole(false); });
  $('#console').addEventListener('wheel', () => {
    const box = $('#console');
    const atBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 30;
    if (!atBottom && S.log.follow) { S.log.follow = false; $('#log-follow').checked = false; }
  }, { passive: true });

  connect();
})();
