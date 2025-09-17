// Minimal service worker: shows notifications while site is open or in background.
// NOTE: True "browser closed" delivery requires Web Push (VAPID + server) – not enabled here.

self.addEventListener('install', (e) => self.skipWaiting());
self.addEventListener('activate', (e) => self.clients.claim());

// Mirror page-posted notifications (when tab is bg/hidden)
self.addEventListener('message', (e) => {
  const { kind = 'info', title = 'Notification', body = '', href = '' } = e.data || {};
  self.registration.showNotification(title, {
    body,
    icon: kind === 'confirmed' ? '/icons/confirmed.png'
         : kind === 'suspected' ? '/icons/suspected.png'
         : '/icons/wiki.png',
    data: { href },
    badge: '/icons/badge.png' // optional
  });
});

// Focus or open on click
self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const href = event.notification?.data?.href;
  event.waitUntil((async () => {
    const allClients = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    if (href) {
      for (const c of allClients) {
        // If a window exists, focus and navigate it
        try {
          c.focus && c.focus();
          // Some UAs allow navigate on controlled clients:
          if ('navigate' in c) { c.navigate(href); return; }
        } catch {}
      }
      // Otherwise open a new one
      await self.clients.openWindow(href);
      return;
    }
    if (allClients.length) return allClients[0].focus();
    return self.clients.openWindow('/');
  })());
});
