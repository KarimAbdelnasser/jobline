const $ = (s, r = document) => r.querySelector(s);
const state = { jobs: [], stats: null, detail: null, auto: false, timer: null };
const COLS = [
  { k: 'queued', label: 'Queued', empty: 'Nothing waiting' },
  { k: 'running', label: 'Running', empty: 'No worker holds a lease' },
  { k: 'retrying', label: 'Retrying', empty: 'No backoff in flight' },
  { k: 'dead', label: 'Dead letter', empty: 'Nothing needs a replay' },
];
function toast(m) { const t = $('#toast'); t.textContent = m; t.classList.add('on'); clearTimeout(t._h); t._h = setTimeout(() => t.classList.remove('on'), 2000); }
function ago(ts) { const s = (Date.now() - new Date(ts)) / 1000; if (s < 60) return Math.max(0, Math.round(s)) + 's'; if (s < 3600) return Math.round(s / 60) + 'm'; return Math.round(s / 3600) + 'h'; }
async function api(p, o = {}) {
  const r = await fetch(p, { ...o, headers: { 'content-type': 'application/json', ...(o.headers || {}) } });
  const t = await r.text(); let b; try { b = JSON.parse(t); } catch { b = { raw: t }; }
  return { status: r.status, body: b };
}
async function load() {
  const [j, s] = await Promise.all([api('/api/jobs?limit=80'), api('/api/stats')]);
  state.jobs = j.body.jobs || []; state.stats = s.body;
  render();
}
function renderStrip() {
  const c = (state.stats && state.stats.counts) || {};
  const total = ['queued', 'running', 'retrying', 'dead', 'succeeded'].reduce((a, k) => a + (c[k] || 0), 0) || 1;
  const seg = (k) => (c[k] ? `<i class="${k}" style="width:${((c[k] || 0) / total * 100).toFixed(1)}%"></i>` : '');
  $('#strip').innerHTML = `<div class="segbar">${seg('succeeded')}${seg('queued')}${seg('running')}${seg('retrying')}${seg('dead')}</div>
    <div class="counts">
      <span><b>${c.queued || 0}</b> queued</span>
      <span><b>${c.running || 0}</b> running</span>
      <span><b>${c.retrying || 0}</b> retrying</span>
      <span class="dead"><b>${c.dead || 0}</b> dead</span>
      <span><b>${c.succeeded || 0}</b> succeeded</span>
      <span class="dim">avg ${state.stats ? state.stats.avg_attempts : 0} attempts</span>
    </div>
    <span class="host">${location.host}</span>`;
}
function jobCard(j) {
  const when = j.status === 'retrying' ? 'next in ' + Math.max(0, Math.round((new Date(j.next_attempt_at) - Date.now()) / 1000)) + 's' : ago(j.updated_at) + ' ago';
  const pl = JSON.stringify(j.payload || {});
  return `<div class="job ${j.status}" data-id="${j.id}">
    <div class="t">${j.type}${j.idempotency_key ? ' <span class="idem">idem</span>' : ''}</div>
    <div class="pl">${pl.length > 40 ? pl.slice(0, 40) + '…' : pl}</div>
    <div class="m"><span>${j.id.slice(4, 12)}</span><span>${j.attempts}/${j.max_attempts}</span></div>
    <div class="m"><span>${when}</span><span>${j.status === 'dead' ? 'replayable' : ''}</span></div>
  </div>`;
}
function render() {
  renderStrip();
  $('#board').innerHTML = COLS.map((c) => {
    const items = state.jobs.filter((j) => j.status === c.k);
    return `<section class="col" data-k="${c.k}"><div class="col-head"><span>${c.label}</span><span class="n">${items.length}</span></div>
      <div class="col-body">${items.length ? items.map(jobCard).join('') : `<div class="empty">${c.empty}</div>`}</div></section>`;
  }).join('');
  document.querySelectorAll('.job').forEach((n) => (n.onclick = () => openDetail(n.dataset.id)));
}
function openPanel(el) { el.classList.add('on'); $('#scrim').classList.add('on'); }
function closePanels() { $('#drawer').classList.remove('on'); $('#sheet').classList.remove('on'); $('#scrim').classList.remove('on'); }
async function openDetail(id) {
  const r = await api('/api/jobs/' + id);
  if (r.status !== 200) return toast('Job not found');
  state.detail = r.body; renderDetail(state.detail); openPanel($('#drawer'));
}
function renderDetail(d) {
  const j = d.job;
  const statusTag = { queued: 'warn', running: '', retrying: 'warn', dead: 'bad', succeeded: 'ok' }[j.status] || '';
  $('#detail').innerHTML = `<div class="detail">
    <div class="detail-head">
      <div><h2>${j.type} <span class="tag ${statusTag}">${j.status}</span></h2>
      <div class="dim mono" style="font-size:10.5px;margin-top:4px">${j.id}</div></div>
      <div style="display:flex;gap:7px">
        ${j.status === 'dead' || j.status === 'succeeded' ? `<button class="btn sm" id="replayBtn">Replay</button>` : ''}
        ${j.status === 'running' ? `<button class="btn quiet sm" id="crashBtn">Kill worker</button>` : ''}
        <button class="btn quiet sm" id="closeBtn">Close</button>
      </div>
    </div>
    <div class="kv">
      <div>attempts</div><div>${j.attempts} of ${j.max_attempts}</div>
      <div>next attempt</div><div>${j.status === 'retrying' ? new Date(j.next_attempt_at).toLocaleTimeString('en-GB') : '—'}</div>
      <div>idempotency key</div><div>${j.idempotency_key || '—'}</div>
      <div>last error</div><div style="color:var(--red)">${j.last_error || '—'}</div>
      <div>replayed from</div><div>${j.replay_of || '—'}</div>
      <div>created</div><div>${new Date(j.created_at).toLocaleString('en-GB')}</div>
    </div>
    <h2 style="font-size:14px;margin:0 0 8px">Attempts</h2>
    <ul class="timeline">${d.attempts.length ? d.attempts.map((a) => `<li><span class="at">#${a.attempt}</span><span>${a.outcome}${a.error ? ' — ' + a.error : ''} <span class="dim">${a.duration_ms || 0}ms</span></span></li>`).join('') : '<li class="dim">no attempts yet</li>'}</ul>
    <h2 style="font-size:14px;margin:18px 0 8px">Events</h2>
    <ul class="timeline">${d.events.map((e) => `<li><span class="at">${new Date(e.ts).toLocaleTimeString('en-GB')}</span><span><strong>${e.kind}</strong> ${e.detail || ''}</span></li>`).join('')}</ul>
    <h2 style="font-size:14px;margin:18px 0 8px">Payload</h2>
    <div class="code">${JSON.stringify(j.payload, null, 2)}${j.result ? '\n\n// result\n' + JSON.stringify(j.result, null, 2) : ''}</div>
  </div>`;
  const close = $('#closeBtn'); if (close) close.onclick = () => closePanels();
  const rp = $('#replayBtn'); if (rp) rp.onclick = async () => {
    const r = await api('/api/jobs/' + j.id + '/replay', { method: 'POST' });
    if (r.status !== 201) return toast('Replay failed');
    toast('Replayed as ' + r.body.job.id.slice(4, 12));
    await load(); openDetail(r.body.job.id);
  };
  const cr = $('#crashBtn'); if (cr) cr.onclick = async () => {
    const r = await api('/api/jobs/' + j.id + '/crash', { method: 'POST' });
    toast(r.body.message || 'Lease expired'); await load(); openDetail(j.id);
  };
}
async function tick() {
  const r = await api('/api/worker/tick', { method: 'POST', body: JSON.stringify({ limit: 6 }) });
  if (r.status === 200 && r.body.processed) toast('worker processed ' + r.body.processed + ' job(s)');
  await load();
}
async function submit(twice) {
  const type = $('#jType').value;
  const fail = +$('#jFail').value || 0;
  const idem = $('#jIdem').value.trim();
  const payload = type === 'email.send' ? { to: 'ops@northwind.demo', template: 'welcome', fail_times: fail }
    : type === 'report.generate' ? { report: 'monthly-revenue' }
    : type === 'webhook.deliver' ? { url: 'https://hooks.northwind.demo/orders' }
    : { note: 'manual' };
  const body = JSON.stringify({ type, payload, idempotency_key: idem || undefined });
  const first = await api('/api/jobs', { method: 'POST', body });
  let out = `POST /api/jobs → ${first.status}\n${JSON.stringify(first.body.job || first.body, null, 2).slice(0, 560)}`;
  if (twice) {
    const second = await api('/api/jobs', { method: 'POST', body });
    out += `\n\nsecond POST, same idempotency key → ${second.status}\ndeduplicated: ${second.body.deduplicated}\nsame job id: ${second.body.job && second.body.job.id === first.body.job.id}`;
  }
  $('#submitOut').innerHTML = `<div class="code">${out}</div>`;
  await load();
}
$('#submitBtn').onclick = () => submit(false);
$('#submitTwice').onclick = () => submit(true);
$('#tickOnce').onclick = tick;
$('#openSubmit').onclick = () => openPanel($('#sheet'));
$('#closeSheet').onclick = closePanels;
$('#scrim').onclick = closePanels;
document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closePanels(); });
$('#autoBtn').onclick = () => {
  state.auto = !state.auto;
  const b = $('#autoBtn');
  if (state.auto) {
    b.textContent = 'Stop worker'; b.classList.remove('quiet');
    $('#workerState').textContent = 'worker running · tick every 2s';
    $('.led').classList.add('on');
    state.timer = setInterval(async () => { await tick(); }, 2000);
  } else {
    b.textContent = 'Start worker'; b.classList.add('quiet');
    $('#workerState').textContent = 'worker idle';
    $('.led').classList.remove('on');
    clearInterval(state.timer);
  }
};
async function boot() {
  await load();
  if (location.hash === '#submit') openPanel($('#sheet'));
  else if (location.hash.startsWith('#job=')) openDetail(location.hash.slice(5));
}
boot();
setInterval(() => { if (!state.auto) load(); }, 6000);
