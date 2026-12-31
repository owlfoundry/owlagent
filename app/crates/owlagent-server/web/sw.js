'use strict';

function destination(raw) {
  try {
    const url = new URL(raw, self.location.origin);
    if (url.origin === self.location.origin && !url.search && !url.hash &&
        (/^\/(?:inbox|bot)?$/.test(url.pathname) || /^\/threads\/thread_[a-f0-9]{32}$/.test(url.pathname))) {
      return url.href;
    }
  } catch (_) { /* Fall back to the app. */ }
  return self.location.origin + '/';
}

self.addEventListener('push', event => {
  event.waitUntil((async () => {
    let payload = {};
    try { payload = event.data?.json() ?? {}; } catch (_) { /* Still display a notification. */ }
    const value = typeof payload === 'object' && payload !== null ? payload : {};
    await self.registration.showNotification('OwlAgent', {
      body: typeof value.body === 'string' ? value.body : 'Open OwlAgent to see your updates.',
      tag: typeof value.tag === 'string' ? value.tag : undefined,
      icon: '/icons/icon-192.png',
      data: { path: destination(value.path) },
    });
  })());
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  event.waitUntil((async () => {
    const url = destination(event.notification.data?.path);
    const windows = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    const same = windows.find(client => client.url === url);
    if (same) { await same.focus(); return; }
    for (const client of windows) {
      if (destination(client.url) !== client.url) continue;
      try {
        const navigated = await client.navigate(url);
        if (navigated) { await navigated.focus(); return; }
      } catch (_) { /* A closed or busy client cannot be reused. */ }
    }
    await self.clients.openWindow(url);
  })());
});
