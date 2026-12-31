// Two independent mounts share only local events and namespaced preferences.
export function mount(container, sdk) {
  const { signal, t, actions, storage } = sdk;
  const reset = () => window.dispatchEvent(new Event('deskbot:reset'));
  const narrow = matchMedia('(max-width: 600px)');
  const hidden = () => (storage.get('visible') ?? (narrow.matches ? 'off' : 'on')) === 'off';
  const node = (tag, props = {}) => Object.assign(document.createElement(tag), props);
  const button = (textContent, onclick) => node('button', { textContent, onclick });
  container.append(node('link', { rel: 'stylesheet', href: sdk.assetUrl('style.css') }));
  if (sdk.slot === 'status-bar') {
    const toggle = button('', () => {
      storage.set('visible', hidden() ? 'on' : 'off');
      window.dispatchEvent(new Event('deskbot:visibility'));
      label();
    });
    const label = () => toggle.textContent = hidden() ? t('Show DeskBot', '显示桌宠') : t('Hide DeskBot', '隐藏桌宠');
    label();
    narrow.addEventListener('change', label, { signal });
    const bar=node('div', {className:'toolbar'});
    const restore=button(t('Reset', '重置'),reset);
    bar.append(toggle,restore);
    sdk.subscribeEnvironment(()=>{label();restore.textContent=t('Reset','重置');});
    container.append(bar);
    return;
  }
  const pet = node('div', { className: 'deskbot' });
  const face = node('button', { className: 'face', ariaLabel: 'DeskBot' });
  face.innerHTML = `<svg viewBox="0 0 76 70" aria-hidden="true">
    <path fill="none" stroke="currentColor" stroke-width="3" d="M38 22V8"/>
    <circle cx="38" cy="7" r="5" fill="var(--signal)"/>
    <rect x="5" y="16" width="66" height="49" rx="19" fill="var(--panel)" stroke="var(--line)" stroke-width="2"/>
    <rect x="12" y="23" width="52" height="33" rx="14" fill="#252733"/>
    <g fill="#c4cbff"><rect x="24" y="33" width="7" height="13" rx="4"/><rect x="45" y="33" width="7" height="13" rx="4"/></g></svg>`;
  const eyes = face.querySelector('g');
  const menu = node('div', { className: 'menu', hidden: true });
  const status = node('small');
  menu.append(status, button(t('Reset position', '重置位置'), reset), button(t('Settings', '设置'), actions.openPluginSettings));
  const bubble = node('aside', { className: 'CompanionBubble', hidden: true });
  const text = node('p');
  bubble.append(text, button(t('Open', '打开'), () => {
    const id = sdk.getActivity().threadId;
    actions.navigate(id ? `/threads/${id}` : '/inbox');
    bubble.hidden = true;
  }), button(t('Dismiss', '关闭'), () => bubble.hidden = true));
  pet.append(face, menu, bubble);
  container.append(pet);
  function place(x, y) {
    const css = getComputedStyle(pet);
    const edge = key => parseFloat(css.getPropertyValue(key)) || 12;
    const left = Math.max(edge('--left'), Math.min(x, innerWidth - 76 - edge('--right')));
    const top = Math.max(edge('--top'), Math.min(y, (window.visualViewport?.height || innerHeight) - 70 - edge('--bottom')));
    Object.assign(pet.style, { left: `${left}px`, top: `${top}px` });
    pet.classList.toggle('west', left > innerWidth / 2 - 38);
    pet.classList.toggle('north', top > innerHeight / 2 - 35);
  }
  function restore() {
    pet.hidden = hidden();
    const coords = storage.get('position')?.split(',').map(Number);
    place(...(coords || [innerWidth - 100, innerWidth < 1200 ? 68 : innerHeight - 124]));
  }
  restore();
  addEventListener('resize', restore, { signal });
  addEventListener('deskbot:visibility', restore, { signal });
  window.visualViewport?.addEventListener('resize', restore, { signal });
  addEventListener('deskbot:reset', () => { storage.remove('position'); restore(); menu.hidden = bubble.hidden = true; }, { signal });
  let drag, moved = false, last;
  face.onpointerdown = e => {
    if (e.button !== 0) return;
    moved = false;
    drag = [e.clientX - pet.offsetLeft, e.clientY - pet.offsetTop];
    face.setPointerCapture(e.pointerId);
  };
  face.onlostpointercapture = () => {
    drag = null;
    if (moved) storage.set('position', `${pet.offsetLeft},${pet.offsetTop}`);
  };
  addEventListener('pointermove', e => {
    const x = e.clientX - pet.offsetLeft, y = e.clientY - pet.offsetTop;
    if (drag && (moved || Math.hypot(x - drag[0], y - drag[1]) > 4)) {
      moved = true;
      place(e.clientX - drag[0], e.clientY - drag[1]);
    } else if (!sdk.getEnvironment().reducedMotion) {
      const scale = Math.max(1, Math.hypot(x - 38, y - 38) / 4);
      eyes.setAttribute('transform', `translate(${(x-38)/scale} ${(y-38)/scale})`);
    }
  }, { signal });
  face.oncontextmenu = e => { e.preventDefault(); bubble.hidden = true; menu.hidden = !menu.hidden; };
  face.onclick = () => {
    if (moved) return;
    menu.hidden = true;
    text.textContent = sdk.getActivity().notice || status.textContent;
    bubble.hidden = !bubble.hidden;
  };
  const update = activity => {
    pet.dataset.state = activity.state;
    status.textContent = t(activity.state, { idle:'空闲', busy:'工作中', waiting:'等待处理', stale:'离线' }[activity.state]);
    if (activity.notice && activity.notice !== last && !document.hidden) {
      menu.hidden = true;
      text.textContent = activity.notice;
      bubble.hidden = false;
    }
    last = activity.notice;
  };
  update(sdk.getActivity());
  sdk.subscribeActivity(update);
  sdk.subscribeEnvironment(env => { if (env.reducedMotion) eyes.removeAttribute('transform'); });
  return () => pet.remove();
}
