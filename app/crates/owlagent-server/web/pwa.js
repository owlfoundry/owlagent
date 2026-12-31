'use strict';
const $ = selector => document.querySelector(selector);
const message = $('#status');
const compose = $('#message');
const pathThread = location.pathname.match(/^\/threads\/(thread_[a-f0-9]{32})$/)?.[1];
let subscriptionId = localStorage.getItem('pushSubscription');
let microphone;
let pushSetup;

async function api(path, method = 'GET', body) {
  const headers = { 'X-OwlAgent-Csrf': '1' };
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const response = await fetch(`/api/v1${path}`, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    throw new Error(`${response.status} ${error?.code ?? response.statusText}`);
  }
  const data = await response.text();
  return data ? JSON.parse(data) : undefined;
}

function action(operation) {
  return async event => {
    event?.preventDefault();
    message.textContent = '';
    try { await operation(); } catch (error) { message.textContent = error.message; }
  };
}

function pushButtons() {
  $('#test').disabled = $('#unsubscribe').disabled = !subscriptionId;
}

function bytes64(text) {
  const normalized = text.replace(/-/g, '+').replace(/_/g, '/');
  return Uint8Array.from(atob(normalized.padEnd(Math.ceil(normalized.length / 4) * 4, '=')), c => c.charCodeAt(0));
}

async function preparePush() {
  const button = $('#subscribe');
  if (!('serviceWorker' in navigator) || !('PushManager' in window) || !('Notification' in window) || pushSetup) return;
  button.disabled = true;
  try {
    const [{ public_key }] = await Promise.all([api('/push/configuration'), navigator.serviceWorker.register('/sw.js')]);
    const { pushManager } = await navigator.serviceWorker.ready;
    pushSetup = { manager: pushManager, key: bytes64(public_key), existing: await pushManager.getSubscription() };
  } catch (error) {
    message.textContent = `Cannot prepare Web Push: ${error.message}`;
  } finally {
    button.disabled = false;
  }
}

$('#subscribe').onclick = action(async () => {
  if (!pushSetup) {
    throw new Error('Web Push is unavailable. On iOS and iPadOS, add this site to the Home Screen and open it there.');
  }
  // subscribe() requests permission in the click itself, without awaiting HTTP or worker setup first.
  const subscription = pushSetup.existing ?? await pushSetup.manager.subscribe({ userVisibleOnly: true, applicationServerKey: pushSetup.key });
  pushSetup.existing = subscription;
  const { endpoint, keys } = subscription.toJSON();
  const browser_id = localStorage.getItem('browserId') ?? crypto.randomUUID();
  localStorage.setItem('browserId', browser_id);
  ({ subscription_id: subscriptionId } = await api('/push/subscription', 'PUT', {
    browser_id, endpoint, ...keys, scope: $('#scope').value, locale: navigator.language.toLowerCase().startsWith('zh') ? 'zh-CN' : 'en',
  }));
  localStorage.setItem('pushSubscription', subscriptionId);
  pushButtons();
  message.textContent = 'Notifications are enabled.';
});
$('#test').onclick = action(async () => {
  await api(`/push/subscriptions/${subscriptionId}/test`, 'POST');
  message.textContent = 'Test notification queued.';
});
$('#unsubscribe').onclick = action(async () => {
  await api(`/push/subscriptions/${subscriptionId}`, 'DELETE');
  const registration = await navigator.serviceWorker.getRegistration();
  await (await registration?.pushManager.getSubscription())?.unsubscribe();
  if (pushSetup) pushSetup.existing = null;
  localStorage.removeItem('pushSubscription');
  subscriptionId = null;
  pushButtons();
  message.textContent = 'Notifications are disabled.';
});

async function load() {
  try { await api('/status'); } catch (error) {
    if (!error.message.startsWith('401')) throw error;
    $('#login').hidden = false;
    return;
  }
  $('#login').hidden = true;
  $('#notifications').hidden = false;
  $('#view').hidden = false;
  void import('/extensions.js').then(({ installExtensions }) => installExtensions({ api, action, thread: pathThread, composer: compose })).catch(error => { message.textContent = error.message; });
  if (location.pathname === '/control') {
    $('#view').hidden = true;
    $('#notifications').hidden = true;
    const { openControl } = await import('/control.js');
    await openControl({ api, action });
    return;
  }
  void preparePush();
  const items = $('#items');
  items.replaceChildren();
  const list = (values, render) => values.forEach(value => {
    const li = document.createElement('li');
    li.append(render(value));
    items.append(li);
  });
  const link = (href, text) => Object.assign(document.createElement('a'), { href, textContent: text });
  if (location.pathname === '/bot') {
    $('#heading').textContent = 'Assistant';
    list((await api('/bot/messages')).slice().reverse(), item => item.text);
    $('#compose').hidden = false;
    return;
  }
  const gitBadge = item => {
    const git = item.git_branch;
    if (!git) return '';
    return Object.assign(document.createElement('span'), {
      className: 'badge', textContent: `${git.branch ?? git.head_oid?.slice(0, 8) ?? 'Unborn'}${git.dirty ? ' • changes' : ''}`,
      title: `Git status observed ${git.observed_at}`,
    });
  };
  if (pathThread) {
    const [thread, links] = await Promise.all([api(`/threads/${pathThread}`), api(`/threads/${pathThread}/links`)]);
    $('#heading').textContent = thread.title ?? 'Thread';
    $('#heading').append(gitBadge(thread));
    list([thread.latest_input_excerpt, thread.latest_reply_excerpt].filter(Boolean), item => item);
    list(links, resource => {
      const row = document.createElement('span');
      if (resource.kind === 'url') {
        const anchored = link(resource.target, resource.label || resource.target);
        anchored.target = '_blank';
        anchored.rel = 'noopener noreferrer';
        row.append(anchored);
      } else row.textContent = resource.label || resource.target;
      if (resource.status) row.append(Object.assign(document.createElement('span'), {
        className: 'badge', textContent: resource.status.state, title: `Observed ${resource.status.observed_at}`,
      }));
      return row;
    });
    $('#compose').hidden = false;
    return;
  }
  if (location.pathname === '/inbox') {
    $('#heading').textContent = 'Inbox';
    const result = await api('/inbox');
    list(result.items ?? [], item => link(`/threads/${item.thread_id}`, item.entry?.title ?? 'Open thread'));
    return;
  }
  $('#heading').textContent = 'Threads';
  list(await api('/threads'), item => {
    const row = document.createElement('span');
    row.append(link(`/threads/${item.thread_id}`, item.title ?? 'Untitled thread'), gitBadge(item));
    return row;
  });
}
$('#login-form').onsubmit = action(async () => {
  const key = $('#login-form').elements.key.value;
  await api('/auth/session', 'POST', { api_key: key });
  $('#login-form').reset();
  await load();
});
$('#composer').onsubmit = action(async () => {
  const text = compose.value.trim();
  if (!text) return;
  if (pathThread) await api(`/threads/${pathThread}/runs`, 'POST', { parts: [text] });
  else await api('/bot/messages', 'POST', { text });
  compose.value = '';
  message.textContent = 'Message accepted.';
});

function encodeWav(frames, samples, rate) {
  const bytes = new ArrayBuffer(44 + samples * 2);
  const view = new DataView(bytes);
  const text = (offset, value) => [...value].forEach((c, index) => view.setUint8(offset + index, c.charCodeAt(0)));
  text(0, 'RIFF'); view.setUint32(4, bytes.byteLength - 8, true);
  text(8, 'WAVEfmt '); view.setUint32(16, 16, true);
  view.setUint16(20, 1, true); view.setUint16(22, 1, true);
  view.setUint32(24, rate, true); view.setUint32(28, rate * 2, true);
  view.setUint16(32, 2, true); view.setUint16(34, 16, true);
  text(36, 'data'); view.setUint32(40, samples * 2, true);
  let offset = 44;
  for (const frame of frames) for (const sample of frame) {
    view.setInt16(offset, Math.round(Math.max(-1, Math.min(1, sample)) * 32767), true);
    offset += 2;
  }
  let binary = '';
  for (let i = 0; i < bytes.byteLength; i += 8192) binary += String.fromCharCode(...new Uint8Array(bytes, i, Math.min(8192, bytes.byteLength - i)));
  return btoa(binary);
}

async function stopRecording(recording) {
  if (microphone !== recording) return;
  microphone = null;
  recording.stream.getTracks().forEach(track => track.stop());
  await recording.audio.close();
  $('#dictate').textContent = 'Dictate';
  if (!recording.samples) return;
  const result = await api('/dictation', 'POST', {
    wav_base64: encodeWav(recording.frames, recording.samples, recording.rate),
    thread_id: pathThread, locale: navigator.language, context: compose.value.slice(-4000),
  });
  if (result.text) {
    const position = compose.selectionStart;
    compose.setRangeText(result.text, position, compose.selectionEnd, 'end');
    compose.focus();
  }
  message.textContent = result.warning === 'cleanup_failed' ? 'Inserted the raw transcript; cleanup was unavailable.' : 'Dictation complete.';
}

$('#dictate').onclick = action(async () => {
  if (microphone) { await stopRecording(microphone); return; }
  if (!navigator.mediaDevices?.getUserMedia) throw new Error('Microphone access requires a secure context.');
  const stream = await navigator.mediaDevices.getUserMedia({ audio: { channelCount: 1 } });
  let audio;
  try {
    audio = new AudioContext({ sampleRate: 16000 });
    await audio.audioWorklet.addModule('/dictation-recorder.js');
    await audio.resume();
    const node = new AudioWorkletNode(audio, 'owl-dictation');
    const recording = { stream, audio, rate: audio.sampleRate, frames: [], samples: 0 };
    microphone = recording;
    node.port.onmessage = ({ data }) => {
      if (microphone !== recording) return;
      const remaining = 5 * 1024 * 1024 - recording.samples;
      const frame = data.length <= remaining ? data : data.slice(0, remaining);
      recording.frames.push(frame);
      recording.samples += frame.length;
      if (frame.length === remaining) void action(() => stopRecording(recording))();
    };
    audio.createMediaStreamSource(stream).connect(node).connect(audio.destination);
    $('#dictate').textContent = 'Stop recording';
  } catch (error) {
    stream.getTracks().forEach(track => track.stop());
    await audio?.close();
    throw error;
  }
});

void action(async () => {
  const key = new URLSearchParams(location.hash.slice(1)).get('api_key');
  if (key) {
    history.replaceState(null, '', `${location.pathname}${location.search}`);
    await api('/auth/session', 'POST', { api_key: key });
  }
  await load();
  if (subscriptionId) await api(`/push/subscriptions/${subscriptionId}/activity`, 'POST').catch(() => {});
  pushButtons();
})();
