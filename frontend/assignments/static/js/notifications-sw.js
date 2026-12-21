function notificationPath(value) {
  try {
    const url = new URL(value || '/', self.location.origin);
    if (url.origin === self.location.origin && ['/', '/courses/messages'].includes(url.pathname)) {
      const task = url.pathname === '/' && /^#assignment-[1-9]\d{0,9}$/.test(url.hash) ? url.hash : '';
      return url.pathname + url.search + task;
    }
  } catch {}
  return '/';
}

async function reportTestStatus(tag, status) {
  if (!/^test:[a-f0-9]{32}$/.test(tag)) return;
  const windows = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
  for (const client of windows) {
    if (new URL(client.url).pathname === "/settings/notifications") {
      client.postMessage({ type: "e3-push-test-status", tag, status });
    }
  }
}

self.addEventListener("push", (event) => {
  let payload;
  try { payload = event.data?.json(); } catch { payload = null; }
  if (!payload) return;
  event.waitUntil((async () => {
    // A receipt is local-only and never sends assignment data back to the server.
    await reportTestStatus(payload.tag, "received").catch(() => {});
    try {
      await self.registration.showNotification(payload.title || "E3作業追蹤系統", {
        body: payload.body || "有新的作業提醒", tag: payload.tag || "e3-assignment",
        data: { url: notificationPath(payload.url) }, renotify: false,
      });
    } catch (error) {
      await reportTestStatus(payload.tag, "failed").catch(() => {});
      throw error;
    }
    await reportTestStatus(payload.tag, "shown").catch(() => {});
  })());
});
self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  event.waitUntil((async () => {
    const url = new URL(notificationPath(event.notification.data?.url), self.location.origin).href;
    const windows = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
    for (const client of windows) {
      if (client.url === url) return client.focus();
    }
    return self.clients.openWindow(url);
  })());
});
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (event) => event.waitUntil(self.clients.claim()));
