// Visiting the inbox clears the "new" highlight. Only reading an item reduces its count.
export function updateUnreadIndicator(link, count, label, unseen = count, showCount = true) {
  const badge = link?.querySelector('[data-unread-dot]');
  if (!badge) return;
  const total = Number.isSafeInteger(count) && count > 0 ? count : 0;
  const fresh = Number.isFinite(unseen) && unseen > 0;
  const numbered = showCount && total > 0;
  badge.hidden = !numbered && !fresh;
  badge.textContent = numbered ? (total > 99 ? '99+' : String(total)) : '';
  badge.toggleAttribute('data-fresh', fresh);
  const detail = numbered ? total + ' 則未讀' : fresh ? '有新訊息' : '';
  link.setAttribute('aria-label', detail ? label + '，' + detail : label);
  link.title = detail ? label + '，' + detail : label;
}

export function renderSidebarCounts(data, root = document.getElementById("workspaceNav")) {
  for (const link of root?.querySelectorAll('[data-message-kind]') || []) {
    const kind = link.dataset.messageKind;
    updateUnreadIndicator(link, data[kind], kind === 'mail' ? '課程信件' : '課程公告',
      data.unseen?.[kind] ?? data[kind], data.show_unread_counts !== false);
  }
}

export function createUnreadUpdater(endpoint, getSemester, render, request = fetch) {
  let revision = 0;
  let controller;
  let previousSemester;
  return async () => {
    const semester = getSemester();
    if (semester !== previousSemester) render({announcements: 0, mail: 0, total: 0});
    previousSemester = semester;
    const version = ++revision;
    controller?.abort();
    controller = new AbortController();
    const pending = controller;
    const timeout = setTimeout(() => pending.abort(), 8000);
    try {
      const response = await request(`${endpoint}${endpoint.includes("?") ? "&" : "?"}semester=${encodeURIComponent(semester)}`, {
        credentials: 'same-origin', cache: 'no-store', signal: pending.signal,
      });
      if (!response.ok || response.redirected) return;
      const data = await response.json();
      if (data.ok && version === revision && semester === getSemester()) render(data);
    } catch {
      // A failed badge refresh must not hide a previously known unread message.
    } finally { clearTimeout(timeout); }
  };
}
