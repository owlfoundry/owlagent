// Owner control center. Wire values are rendered as text, never inserted as HTML.
const el = (tag, props = {}) => Object.assign(document.createElement(tag), props);
const encoded = encodeURIComponent;
const route = (path, params) => `${path}?${new URLSearchParams(Object.entries(params).filter(([, value]) => value !== null && value !== undefined))}`;
const pretty = value => JSON.stringify(value, null, 2);
const format = value => typeof value === 'string' ? value : pretty(value);
const input = (placeholder, type = 'text') => el('input', { placeholder, type, ariaLabel: placeholder });
const opt = (value, text) => el('option', { value, textContent: text });

function ws(path) {
  const url = new URL(`/api/v1${path}`, location.href);
  url.protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const socket = new WebSocket(url);
  addEventListener('pagehide', () => socket.close(), { once: true });
  return socket;
}

function send(socket, body) {
  if (socket?.readyState !== WebSocket.OPEN) throw new Error('Connection is not open.');
  socket.send(JSON.stringify(body));
}

export async function openControl({ api, action }) {
  const center = document.querySelector('#controls');
  const button = (textContent, callback) => el('button', { type: 'button', textContent, onclick: action(callback) });
  const tabs = ['Files and terminal', 'Git changes', 'Devices and metrics', 'Browser', 'Live computer'];
  const nav = el('div', { className: 'toolbar' });
  const panel = el('article', { className: 'control-card' });
  const heading = el('h2', { textContent: 'Host controls' });
  const current = el('h3');
  center.replaceChildren(heading, nav, current, panel);
  center.hidden = false;
  let cleanup = () => {};
  async function choose(index) {
    cleanup();
    cleanup = () => {};
    current.textContent = tabs[index];
    panel.replaceChildren();
    [...nav.children].forEach((tab, i) => tab.setAttribute('aria-pressed', String(i === index)));
    const stop = await [files, git, devices, browsers, computer][index](panel, { api, button });
    cleanup = stop ?? cleanup;
  }
  nav.append(...tabs.map((label, index) => button(label, () => choose(index))));
  await choose(0);
}

async function files(panel, { api, button }) {
  let path = null;
  let chosen = null;
  let revision = null;
  let terminal;
  let terminalId;
  let controlEpoch;
  let after = null;
  const levels = [];
  const entries = el('div', { className: 'control-list' });
  const folder = el('span', { textContent: 'Shared roots' });
  const editor = el('textarea', { rows: 12, hidden: true, ariaLabel: 'File content' });
  const preview = el('div');
  const terminalOutput = el('pre', { className: 'terminal-output', tabIndex: 0, ariaLabel: 'Terminal output' });
  const terminalInput = input('Terminal input');
  const out = el('p', { role: 'status' });
  const upload = input('Choose file', 'file');
  const filename = input('Destination path');
  const card = el('div', { className: 'workspace-grid' });
  const tree = el('div');
  const detail = el('div');
  card.append(tree, detail);
  function clearFile() { chosen = null; revision = null; editor.hidden = true; preview.replaceChildren(); }
  async function ls(next, offset = 0) {
    const result = await api(route('/host/files', { path: next, offset, limit: 200 }));
    path = result.path;
    folder.textContent = path ?? 'Shared roots';
    if (!offset) { entries.replaceChildren(); clearFile(); }
    entries.querySelector('[data-next]')?.remove();
    for (const item of result.entries) entries.append(button(`${item.kind === 'directory' ? 'Folder' : item.kind === 'symlink' ? 'Link' : 'File'} · ${item.path.split(/[/\\]/).pop() || item.path}`, async () => {
      if (item.kind === 'directory') { levels.push(path); await ls(item.path); return; }
      clearFile();
      chosen = item.path;
      filename.value = item.path;
      out.textContent = item.path;
      try {
        const file = await api(route('/host/files/content', { path: item.path }));
        revision = file.revision;
        editor.value = file.text;
        editor.hidden = false;
      } catch (error) { out.textContent = `${item.path} — text editor unavailable (${error.message}). Download or preview the file below.`; }
    }));
    if (result.next_offset != null) {
      const more = button('More files', () => ls(path, result.next_offset));
      more.dataset.next = 'true';
      entries.append(more);
    }
    if (!entries.children.length) entries.append(el('p', { textContent: 'No entries in this folder.' }));
  }
  tree.append(button('Up', async () => ls(levels.length ? levels.pop() : null)), folder, entries);
  detail.append(out, editor,
    button('Save text', async () => {
      if (editor.hidden || !chosen) throw new Error('Select a text file to edit.');
      const saved = await api('/host/files/content', 'PUT', { path: chosen, expected_revision: revision, text: editor.value });
      revision = saved.revision;
      out.textContent = 'Saved.';
    }),
    button('Download or preview', async () => {
      if (!chosen) throw new Error('Select a file.');
      const { url } = await api('/host/files/download', 'POST', { path: chosen });
      const metadata = await fetch(url, { method: 'HEAD' });
      if (!metadata.ok) throw new Error('The transfer is no longer available.');
      const mime = metadata.headers.get('content-type') ?? '';
      const link = el('a', { href: url, textContent: 'Download file', download: chosen.split(/[/\\]/).pop() });
      const media = mime.startsWith('image/') ? el('img', { src: url, alt: 'Preview of selected file' })
        : mime.startsWith('video/') ? el('video', { src: url, controls: true })
        : mime.startsWith('audio/') ? el('audio', { src: url, controls: true })
        : mime.startsWith('application/pdf') ? el('iframe', { src: url, title: 'PDF preview' }) : null;
      preview.replaceChildren(link, ...(media ? [media] : []));
    }), preview,
    el('h4', { textContent: 'Upload' }), filename, upload, button('Upload file', async () => {
      if (!upload.files[0] || !filename.value) throw new Error('Choose a file and a destination path.');
      const { url } = await api('/host/files/upload', 'POST', { path: filename.value, expected_revision: filename.value === chosen ? revision : null });
      const response = await fetch(url, { method: 'PUT', headers: { 'X-OwlAgent-Csrf': '1' }, body: upload.files[0] });
      if (!response.ok) throw new Error(`Upload failed (${response.status}).`);
      await ls(path);
      out.textContent = 'Upload saved.';
    }));
  const attach = () => {
    terminal = ws(route(`/host/pty/${encoded(terminalId)}/ws`, { after_offset: after }));
    const decoder = new TextDecoder();
    terminal.onmessage = event => {
      const value = JSON.parse(event.data);
      if (value.type === 'state') {
        controlEpoch = value.controlling ? value.control_epoch : null;
        if (value.exit_code != null) out.textContent = `Terminal exited (${value.exit_code}).`;
      } else if (value.type === 'output') {
        after = value.end;
        const raw = decoder.decode(Uint8Array.from(atob(value.data), c => c.charCodeAt(0)), { stream: true });
        const clean = raw.replace(/\x1b\[[0-?]*[ -/]*[@-~]/g, '').replaceAll('\r', '');
        terminalOutput.textContent = (terminalOutput.textContent + clean).slice(-128 * 1024);
        terminalOutput.scrollTop = terminalOutput.scrollHeight;
      } else if (value.type === 'gap') { terminalOutput.textContent += '\n[Earlier output is no longer retained]\n'; }
      else if (value.type === 'error') out.textContent = value.code;
    };
    terminal.onclose = () => { controlEpoch = null; };
  };
  const write = (text) => {
    if (controlEpoch == null) throw new Error('Take control of the terminal first.');
    send(terminal, { type: 'input', control_epoch: controlEpoch, text });
  };
  terminalInput.onkeydown = event => {
    if (event.key === 'Enter' && !event.isComposing) {
      event.preventDefault();
      try { write(`${terminalInput.value}\r`); terminalInput.value = ''; } catch (error) { out.textContent = error.message; }
    }
  };
  panel.append(card, el('h4', { textContent: 'Terminal' }), terminalOutput, terminalInput,
    button('Open here', async () => {
      if (!path) throw new Error('Open a workspace folder first.');
      if (terminalId) throw new Error('Close this terminal before opening another.');
      ({ id: terminalId } = await api('/host/pty', 'POST', { cwd: path, rows: 24, cols: 80 }));
      after = null;
      terminalOutput.textContent = '';
      attach();
    }), button('Reconnect', () => { if (terminalId && terminal?.readyState !== WebSocket.OPEN) attach(); }),
    button('Take control', () => send(terminal, { type: 'control' })), button('Interrupt', () => write('\u0003')),
    button('Close terminal', async () => {
      if (!terminalId) return;
      await api(`/host/pty/${encoded(terminalId)}`, 'DELETE');
      terminal?.close();
      terminalId = null;
    }));
  await ls(null);
  return () => terminal?.close();
}

async function git(panel, { api, button }) {
  const root = el('select', { ariaLabel: 'Git workspace' });
  const summary = el('p', { role: 'status' });
  const changes = el('div', { className: 'control-list' });
  const patch = el('pre', { className: 'patch-output' });
  const axis = el('select', { ariaLabel: 'Diff axis' });
  for (const value of ['unstaged', 'staged', 'untracked', 'committed']) axis.append(opt(value, value));
  const base = input('Optional committed base');
  const commitMessage = input('Commit message');
  const chosen = new Set();
  let revision;
  const workspaces = await api('/host/files');
  root.append(opt('', 'Select a workspace'), ...workspaces.entries.map(item => opt(item.path, item.path)));
  async function status(offset = 0) {
    if (!root.value) return;
    const result = await api(route('/host/git/status', { root: root.value, offset }));
    revision = result.revision;
    summary.textContent = `${result.branch ?? 'Detached HEAD'} · ${result.head_oid?.slice(0, 9) ?? 'No commits'} · ${result.dirty ? 'Changed' : 'Clean'}`;
    if (!offset) { chosen.clear(); changes.replaceChildren(); }
    else changes.querySelector('[data-next]')?.remove();
    for (const change of result.changes) {
      const line = el('label');
      const checkbox = el('input', { type: 'checkbox' });
      checkbox.onchange = () => checkbox.checked ? chosen.add(change.path) : chosen.delete(change.path);
      line.append(checkbox, ` ${change.flags} ${change.path}`);
      changes.append(line);
    }
    if (result.next_offset != null) {
      const more = button('More changes', () => status(result.next_offset));
      more.dataset.next = 'true';
      changes.append(more);
    }
  }
  root.onchange = () => { revision = null; panel.querySelector('[data-refresh]').click(); };
  const refresh = button('Refresh', () => status());
  refresh.dataset.refresh = 'true';
  const mutate = action => button(action === 'discard' ? 'Discard selected' : action, async () => {
    if (!revision) throw new Error('Refresh Git status first.');
    if (action !== 'commit' && !chosen.size) throw new Error('Select changes first.');
    if (action === 'discard' && !confirm(`Discard working-tree changes in ${chosen.size} selected path(s)?`)) return;
    await api('/host/git/mutate', 'POST', { root: root.value, action, paths: action === 'commit' ? [] : [...chosen], expected_revision: revision, confirm: action === 'discard', message: action === 'commit' ? commitMessage.value : null });
    if (action === 'commit') commitMessage.value = '';
    await status();
  });
  panel.append(root, refresh, summary, changes, axis, base, button('Show diff', async () => {
    if (!revision) throw new Error('Refresh Git status first.');
    patch.textContent = (await api(route('/host/git/diff', { root: root.value, axis: axis.value, path: chosen.size === 1 ? [...chosen][0] : null, base: base.value || null }))).text;
  }), patch, ...['stage', 'unstage', 'discard'].map(mutate), commitMessage, mutate('commit'));
}

async function devices(panel, { api, button }) {
  const inventory = el('div', { className: 'control-list' });
  const report = el('pre', { className: 'patch-output' });
  const selected = el('select', { ariaLabel: 'Remote device' });
  const directory = input('Remote directory path');
  async function refresh() {
    const [status, { devices }, { pending }, { environments }] = await Promise.all([api('/envd'), api('/devices'), api('/envd/pair'), api('/monitoring/environments')]);
    inventory.replaceChildren(el('strong', { textContent: `Local Envd: ${status.running ? 'running' : 'stopped'}` }));
    selected.replaceChildren(opt('', 'Select a device'), ...devices.filter(device => !device.revoked).map(device => opt(device.id, device.name ?? device.id)));
    for (const target of devices) inventory.append(el('p', { textContent: `${target.name ?? target.id} · ${target.revoked ? 'revoked' : target.online ? 'online' : 'offline'}` }));
    for (const item of pending) {
      const code = input('Six-digit verification code');
      code.inputMode = 'numeric';
      code.maxLength = 6;
      const row = el('div', { className: 'toolbar' });
      row.append(`${item.name} · ${item.device_id}`, code, button('Approve pairing', async () => {
        await api(`/envd/pair/${encoded(item.device_id)}/approve`, 'POST', { verification_code: code.value });
        await refresh();
      }));
      inventory.append(row);
    }
    inventory.append(...environments.map(env => button(`${env.id} metrics`, async () => {
      const history = await api(`/monitoring/environments/${encoded(env.id)}`);
      report.textContent = pretty(history.samples.map(sample => ({ time: new Date(sample.minute * 60000).toISOString(), gap: sample.gap, report: sample.report })));
    })));
  }
  panel.append(button('Refresh', refresh), ...[['Start Envd', 'start'], ['Stop Envd', 'stop'], ['Check sandbox', 'sandbox/check'], ['Reinstall pinned Envd', 'reinstall']].map(([title, path]) => button(title, async () => {
    if (path === 'reinstall' && !confirm('Reinstall the pinned Envd runtime?')) return;
    report.textContent = format(await api(`/envd/${path}`, 'POST', {})) ?? 'Done';
    await refresh();
  })), inventory, selected, directory, button('Browse directory', async () => {
    if (!selected.value) throw new Error('Select a remote device.');
    report.textContent = pretty(await api(route(`/devices/${encoded(selected.value)}/ls`, { path: directory.value || null })));
  }), button('Revoke device', async () => {
    if (!selected.value || !confirm(`Revoke ${selected.value}?`)) return;
    await api(`/devices/${encoded(selected.value)}/revoke`, 'POST', {});
    await refresh();
  }), report);
  await refresh();
}

async function browsers(panel, { api, button }) {
  const { browsers } = await api('/browsers');
  const source = el('select', { ariaLabel: 'Browser source' });
  source.append(opt('', 'Select a browser'), ...browsers.map(browser => opt(browser.browser_id, browser.browser_id)));
  const notice = el('p', { role: 'status', textContent: 'Open a browser to view its current tab.' });
  const screen = el('img', { className: 'shared-screen', hidden: true, alt: 'Shared browser tab', tabIndex: 0, draggable: false });
  const tabs = el('select', { ariaLabel: 'Browser tab' });
  const address = input('New tab URL');
  const reason = input('Optional handback note');
  let socket, epoch, objectUrl, width = 0, height = 0;
  const close = () => {
    socket?.close();
    socket = null;
    epoch = null;
    if (objectUrl) URL.revokeObjectURL(objectUrl);
    screen.hidden = true;
  };
  const observe = () => {
    if (!source.value) throw new Error('Select a browser.');
    close();
    notice.textContent = 'Connecting to browser…';
    const attached = ws(`/browsers/${encoded(source.value)}/viewer/ws`);
    socket = attached;
    attached.onopen = () => { notice.textContent = 'Viewing. Take control to send input.'; };
    attached.onclose = () => { if (socket === attached) { epoch = null; notice.textContent = 'Viewer disconnected.'; } };
    attached.onmessage = ({ data }) => {
      if (socket !== attached) return;
      if (data instanceof Blob) {
        if (objectUrl) URL.revokeObjectURL(objectUrl);
        objectUrl = URL.createObjectURL(new Blob([data], { type: 'image/jpeg' }));
        screen.src = objectUrl;
        screen.hidden = false;
        return;
      }
      const value = JSON.parse(data);
      if (value.type === 'control') {
        epoch = value.epoch;
        notice.textContent = epoch != null ? 'You control the browser. Hand it back when finished.' : 'Control returned to the agent.';
        if (epoch != null) screen.focus();
      } else if (value.type === 'state') {
        if (value.tabs) tabs.replaceChildren(...value.tabs.map(tab => opt(tab.id, tab.title || tab.url || tab.id)));
        tabs.value = value.target;
      } else if (value.type === 'dimensions') {
        width = value.width;
        height = value.height;
      } else if (value.type === 'error') notice.textContent = value.code;
    };
  };
  const control = body => {
    if (epoch == null) throw new Error('Take control first.');
    send(socket, { epoch, ...body });
  };
  const modifiers = e => Number(e.altKey) | Number(e.ctrlKey) << 1 | Number(e.metaKey) << 2 | Number(e.shiftKey) << 3;
  let lastMotion = 0;
  function pointer(e, kind) {
    if (epoch == null || !width || !height) return;
    if (kind === 'move' && performance.now() - lastMotion < 30) return;
    lastMotion = performance.now();
    const rect = screen.getBoundingClientRect();
    e.preventDefault();
    const position = (value, edge) => Math.min(1, Math.max(0, value / edge));
    control({ type: 'pointer', event: kind, x: position(e.clientX - rect.left, rect.width), y: position(e.clientY - rect.top, rect.height), button: ['left', 'middle', 'right'][e.button] ?? null, buttons: e.buttons & 7, modifiers: modifiers(e), wheel: e.deltaY ?? null });
  }
  screen.onpointerdown = event => { screen.focus(); if (epoch != null) screen.setPointerCapture(event.pointerId); pointer(event, 'down'); };
  screen.onpointermove = event => pointer(event, 'move');
  screen.onpointerup = event => pointer(event, 'up');
  screen.addEventListener('wheel', event => pointer(event, 'wheel'), { passive: false });
  screen.oncontextmenu = event => event.preventDefault();
  function key(e, down) {
    if (epoch == null || e.isComposing || e.key === 'Tab' || e.key === 'Escape') return;
    e.preventDefault();
    control({ type: 'key', code: e.code, key: e.key, down, modifiers: modifiers(e) });
  }
  screen.onkeydown = event => key(event, true);
  screen.onkeyup = event => key(event, false);
  panel.append(source, button('Open viewer', observe), button('Take control', () => send(socket, { type: 'takeover' })), reason,
    button('Hand back', () => control({ type: 'handback', note: reason.value || null })), notice, screen, tabs,
    button('Refresh tabs', () => send(socket, { type: 'tabs' })), button('Show tab', () => control({ type: 'select', target: tabs.value })),
    address, button('New tab', () => control({ type: 'new_tab', url: address.value })), button('Fit viewport', () => control({ type: 'resize', width: Math.max(320, Math.round(panel.clientWidth)), height: 720 })));
  return close;
}

async function computer(panel, { api, button }) {
  const status = await api('/computer');
  if (!status.enabled) {
    panel.append(el('p', { textContent: 'Live Computer is disabled. Set computer.enabled and choose a realtime model in the instance configuration.' }));
    return;
  }
  const device = el('select', { ariaLabel: 'Desktop device' });
  device.append(opt('', 'Select a device'), ...status.devices.map(id => opt(id, id)));
  const displays = el('select', { ariaLabel: 'Display' });
  const mode = el('select', { ariaLabel: 'Computer mode' });
  mode.append(opt('guide', 'Guide'), opt('control', 'Control'));
  mode.value = status.default_mode ?? 'guide';
  const audio = el('input', { type: 'checkbox' });
  const sound = el('label'); sound.append(audio, ' Audio output');
  const prompt = el('textarea', { rows: 3, placeholder: 'Ask about the shared screen', ariaLabel: 'Computer prompt' });
  const notice = el('p', { role: 'status', textContent: status.active ? 'Another session is active.' : 'Start in Guide to share a screen without granting pointer or keyboard control.' });
  const output = el('pre', { className: 'live-output', ariaLive: 'polite' });
  const canvas = el('canvas', { className: 'shared-screen', hidden: true, ariaLabel: 'Shared screen with guidance overlay' });
  const ctx = canvas.getContext('2d');
  let socket, frame, overlay, expiry, response, playback, playhead = 0, imageSequence = 0;
  const activeSources = new Set();
  const stopAudio = () => {
    for (const source of activeSources) { try { source.stop(); } catch {} }
    activeSources.clear();
    playhead = 0;
  };
  function paint() {
    if (!frame) return;
    canvas.width = frame.width; canvas.height = frame.height;
    ctx.drawImage(frame, 0, 0);
    const coordinates = point => [point.x * frame.width / 1000, point.y * frame.height / 1000];
    const dot = point => { ctx.beginPath(); ctx.arc(...coordinates(point), 8, 0, 2 * Math.PI); ctx.stroke(); };
    ctx.strokeStyle = '#15dfb4'; ctx.fillStyle = '#15dfb4'; ctx.lineWidth = 4; ctx.font = 'bold 18px system-ui';
    for (const item of overlay?.items ?? []) {
      if (item.type === 'point') dot(item.at);
      else if (item.type === 'label') ctx.fillText(item.text, ...coordinates(item.at), frame.width / 2);
      else {
        const [a, b] = coordinates(item.from), [c, d] = coordinates(item.to);
        if (item.type === 'box') ctx.strokeRect(a, b, c - a, d - b);
        else if (item.type === 'ellipse') { ctx.beginPath(); ctx.ellipse((a + c) / 2, (b + d) / 2, Math.abs(c - a) / 2, Math.abs(d - b) / 2, 0, 0, Math.PI * 2); ctx.stroke(); }
        else if (item.type === 'arrow') {
          const angle = Math.atan2(d - b, c - a);
          ctx.beginPath(); ctx.moveTo(a, b); ctx.lineTo(c, d);
          ctx.lineTo(c - 18 * Math.cos(angle - .55), d - 18 * Math.sin(angle - .55));
          ctx.moveTo(c, d); ctx.lineTo(c - 18 * Math.cos(angle + .55), d - 18 * Math.sin(angle + .55)); ctx.stroke();
        }
      }
    }
    if (overlay?.virtual_cursor) dot(overlay.virtual_cursor);
    canvas.hidden = false;
  }
  const close = () => {
    socket?.close(); socket = null;
    frame?.close(); frame = null;
    clearTimeout(expiry); overlay = null;
    canvas.hidden = true;
    stopAudio();
    void playback?.close(); playback = null;
  };
  const target = () => device.value && displays.value ? `${device.value}#${displays.value}` : null;
  const list = async () => {
    if (!device.value) return;
    const value = await api(`/computer/devices/${encoded(device.value)}/targets`);
    displays.replaceChildren(...value.targets.map(d => opt(d.target_id, `${d.name} · ${d.width}×${d.height}`)));
    notice.textContent = value.observe_ready ? 'Display ready.' : 'Screen capture is not ready on this device.';
  };
  const scan = button('List displays', list);
  device.onchange = () => scan.click();
  async function binary(data, attached) {
    const bytes = new DataView(data);
    if (bytes.getUint8(0) === 1 && data.byteLength >= 33 && new TextDecoder().decode(data.slice(1, 5)) === 'ESF1' && bytes.getUint32(29) === data.byteLength - 33) {
      const sequence = ++imageSequence;
      const next = await createImageBitmap(new Blob([data.slice(33)], { type: 'image/jpeg' }));
      if (socket !== attached || sequence !== imageSequence) { next.close(); return; }
      frame?.close(); frame = next; paint();
    } else if (bytes.getUint8(0) === 2 && playback) {
      const length = Math.floor((data.byteLength - 1) / 2);
      if (!length) return;
      const buffer = playback.createBuffer(1, length, 24000);
      const samples = buffer.getChannelData(0);
      for (let i = 0; i < length; i++) samples[i] = bytes.getInt16(1 + i * 2, true) / 32768;
      const source = playback.createBufferSource();
      source.buffer = buffer;
      source.connect(playback.destination);
      const time = Math.max(playback.currentTime, playhead);
      activeSources.add(source);
      source.onended = () => activeSources.delete(source);
      source.start(time);
      playhead = time + buffer.duration;
    }
  }
  panel.append(device, scan, displays, mode, sound, button('Start session', async () => {
    const id = target();
    if (!id) throw new Error('Select a display first.');
    close();
    const outputAudio = audio.checked;
    if (outputAudio) { playback = new AudioContext(); await playback.resume(); }
    const attached = ws('/computer/ws'); socket = attached;
    attached.binaryType = 'arraybuffer';
    output.textContent = '';
    attached.onopen = () => send(attached, { type: 'start', target_id: id, mode: mode.value, audio_output: outputAudio });
    attached.onclose = () => { if (attached === socket) { close(); notice.textContent += ' Disconnected.'; } };
    attached.onmessage = ({ data }) => {
      if (attached !== socket) return;
      if (data instanceof ArrayBuffer) { void binary(data, attached).catch(() => {}); return; }
      const value = JSON.parse(data);
      if (value.type === 'overlay') {
        overlay = value.snapshot;
        clearTimeout(expiry);
        expiry = setTimeout(() => { overlay = null; paint(); }, overlay.ttl_ms);
        paint();
      } else if (value.type === 'display') {
        if (value.event?.type === 'TEXT_MESSAGE_CONTENT') output.textContent = (output.textContent + value.event.delta).slice(-128 * 1024);
      } else if (value.type === 'response') response = value.response_id;
      else if (value.type === 'started') notice.textContent = 'Live session started.';
      else if (value.type === 'mode') { mode.value = value.mode; notice.textContent = `Mode: ${value.mode}`; }
      else if (value.type === 'delivery_unconfirmed') notice.textContent = 'Delivery unconfirmed. Automation input has been disabled. Inspect the screen before starting a new session.';
      else if (value.type === 'stopped') { notice.textContent = value.head ? 'Session saved.' : 'Session stopped without replacing its prior checkpoint.'; }
      else if (value.type === 'error') notice.textContent = value.code;
    };
  }), button('Apply mode / display', () => send(socket, { type: 'switch', mode: mode.value, target_id: target() })),
  button('Yield', () => send(socket, { type: 'yield' })), button('Interrupt', () => { stopAudio(); if (response) send(socket, { type: 'interrupt', response_id: response }); }),
  button('Stop', () => send(socket, { type: 'stop' })), notice, canvas, output, prompt,
  button('Send text', () => { if (!prompt.value.trim()) return; send(socket, { type: 'text', text: prompt.value }); prompt.value = ''; }));
  return close;
}
