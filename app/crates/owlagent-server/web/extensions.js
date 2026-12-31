// Owner presentation extensions. This module is loaded only after the Host session is verified.
const node = (tag, props = {}) => Object.assign(document.createElement(tag), props);
const pretty = value => JSON.stringify(value, null, 2);
const pending = new WeakMap();

export async function installExtensions({ api, action, thread, composer }) {
  const theme = document.querySelector('#theme');
  if (!theme.hidden) return;
  const requested = new URLSearchParams(location.search).get('theme');
  const catalog = await api('/themes');
  theme.replaceChildren(...catalog.themes.map(item => node('option', { value: item.id, textContent: item.id })));
  const apply = id => {
    document.querySelector('#owner-theme')?.remove();
    const item = catalog.themes.find(theme => theme.id === id);
    if (item) document.documentElement.dataset.theme = item.id;
    else delete document.documentElement.dataset.theme;
    if (item?.stylesheet) document.head.append(node('link', { id: 'owner-theme', rel: 'stylesheet', href: item.stylesheet }));
  };
  if (requested !== 'core') {
    theme.value = requested ?? localStorage.getItem('ownerTheme') ?? catalog.default ?? '';
    apply(theme.value);
  }
  theme.onchange = () => {
    localStorage.setItem('ownerTheme', theme.value);
    if (requested) {
      const url = new URL(location.href);
      url.searchParams.delete('theme');
      history.replaceState(null, '', url);
    }
    apply(theme.value);
  };
  theme.hidden = false;
  document.querySelector('#control-link').hidden = false;
  const slots = Object.fromEntries([...document.querySelectorAll('[data-plugin-slot]')].map(el => [el.dataset.pluginSlot, el]));
  for (const plugin of (await api('/plugins')).plugins) {
    try {
      const entry = await import(plugin.entry_url);
      if (typeof entry.mount !== 'function') throw new Error('Plugin does not export mount');
      const path = `/plugins/${encodeURIComponent(plugin.id)}/settings`;
      for (const slot of plugin.slots) {
        if (!slots[slot]) continue;
        const component = node('div');
        component.dataset.plugin = plugin.id;
        slots[slot].append(component);
        try {
          const unmount = await entry.mount(component, Object.freeze({
            slot, threadId: thread ?? null,
            settings: plugin.has_settings ? Object.freeze({
              read: () => api(path), write: (revision, settings) => api(path, 'PUT', { expected_revision: revision, settings }),
            }) : null,
            composer: Object.freeze({ insertText: text => {
              composer.setRangeText(String(text), composer.selectionStart, composer.selectionEnd, 'end');
              composer.focus();
            } }),
          }));
          if (typeof unmount === 'function') addEventListener('pagehide', unmount, { once: true });
        } catch (error) { component.remove(); throw error; }
      }
    } catch (error) { console.warn(`Plugin ${plugin.id}: ${error.message}`); }
  }
  if (thread) await showApps({ api, action, thread, composer });
}

async function showApps({ api, action, thread, composer }) {
  const section = document.querySelector('#mcp-apps');
  const base = `/threads/${encodeURIComponent(thread)}/apps`;
  const list = section.querySelector('[data-app-list]');
  const mount = section.querySelector('[data-app-view]');
  const approvals = section.querySelector('[data-app-approvals]');
  const refresh = async () => {
    const { enabled, apps } = await api(base);
    section.hidden = !enabled;
    list.replaceChildren(...apps.map(app => node('button', {
      textContent: app.tool_name,
      onclick: action(async () => {
        const path = `${base}/${encodeURIComponent(app.app_id)}`;
        const open = await api(`${path}/open`, 'POST', {});
        pending.get(mount)?.abort();
        approvals.replaceChildren();
        const lifecycle = new AbortController();
        pending.set(mount, lifecycle);
        const frame = node('iframe', { referrerPolicy: 'no-referrer', title: app.tool_name });
        frame.setAttribute('credentialless', '');
        frame.sandbox = 'allow-scripts allow-same-origin';
        frame.src = open.url;
        mount.replaceChildren(frame);
        const apiCall = (method, params, request_key) => api(`${path}/rpc`, 'POST', { method, params, request_key });
        const send = data => frame.contentWindow?.postMessage({ jsonrpc: '2.0', ...data }, open.origin);
        const requests = new Map();
        addEventListener('message', async event => {
          const { data } = event;
          if (event.source !== frame.contentWindow || event.origin !== open.origin || data?.jsonrpc !== '2.0' || typeof data.method !== 'string') return;
          if (data.method === 'owlagent/sandbox-ready') {
            send({ method: 'owlagent/sandbox-start' });
            return;
          }
          if (data.method === 'ui/notifications/initialized') {
            try {
              send({ method: 'ui/notifications/tool-input', params: await apiCall('ui/tool-input', {}) });
              send({ method: 'ui/notifications/tool-result', params: await apiCall('ui/tool-result', {}) });
            } catch (error) { mount.append(node('p', { textContent: error.message })); }
            return;
          }
          if (!['string', 'number'].includes(typeof data.id)) return;
          const { id, method } = data;
          const params = data.params ?? {};
          const reply = result => send({ id, result });
          const reject = message => send({ id, error: { code: -32000, message } });
          const settle = data => {
            if (data.error) reject(data.error);
            else if (data.state === 'settled') reply(data.result);
            else reject('App request did not settle');
          };
          try {
            if (JSON.stringify(params).length > 64 * 1024) throw new Error('App request is too large');
            if (requests.size >= 128 && !requests.has(id)) throw new Error('App request limit reached');
            const key = requests.get(id) ?? crypto.randomUUID();
            const duplicate = requests.has(id);
            requests.set(id, key);
            const result = await apiCall(method, params, key);
            if (result.state === 'pending' || result.state === 'attach_candidate') {
              if (duplicate) return;
              const card = node('article', { className: 'request-card' });
              card.append(node('strong', { textContent: ({ 'tools/call': 'Allow tool once', 'ui/message': 'Send once', 'ui/open-link': 'Review external link' })[method] ?? 'Attach to composer' }),
                node('pre', { textContent: pretty(params) }));
              const buttons = node('div', { className: 'toolbar' });
              const decide = async approve => {
                buttons.querySelectorAll('button').forEach(button => button.disabled = true);
                if (result.state === 'attach_candidate') {
                  if (approve) {
                    const text = composer.value ? `\n\n${result.context}` : result.context;
                    composer.setRangeText(text, composer.value.length, composer.value.length, 'end');
                    composer.focus();
                  }
                  reply({ accepted: approve });
                } else {
                  let followup;
                  try {
                    followup = await api(`${path}/requests/${encodeURIComponent(key)}`, 'POST', { approve });
                  } catch (error) {
                    reject(error.message);
                    card.remove();
                    return;
                  }
                  settle(followup);
                  if (approve && method === 'ui/open-link' && followup.result?.url) {
                    card.replaceChildren(node('a', { href: followup.result.url, textContent: `Open ${followup.result.url}`, target: '_blank', rel: 'noopener noreferrer' }));
                    return;
                  }
                }
                card.remove();
              };
              buttons.append(node('button', { textContent: 'Allow', onclick: action(() => decide(true)) }),
                node('button', { textContent: 'Deny', onclick: action(() => decide(false)) }));
              card.append(buttons);
              approvals.append(card);
            } else if (['tools/call', 'ui/message', 'ui/open-link'].includes(method)) settle(result);
            else reply(result);
          } catch (error) { reject(error.message); }
        }, { signal: lifecycle.signal });
        addEventListener('pagehide', () => lifecycle.abort(), { once: true });
      }),
    })));
  };
  await refresh();
  section.querySelector('button').onclick = action(refresh);
}
