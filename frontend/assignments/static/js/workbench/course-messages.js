import { createUnreadUpdater, updateUnreadIndicator } from '../course-message-unread.js';

export function register(ctx) {
  const entry = document.querySelector('.workspace-messages');
  const links = document.querySelectorAll('[data-course-semester-link]');
  if (!entry?.dataset.unreadUrl) return;
  const semester = () => ctx.currentSemesterFilters?.[0] || '';
  const refresh = createUnreadUpdater(entry.dataset.unreadUrl, semester, counts => {
    updateUnreadIndicator(entry, counts.unseen?.announcements || 0, '課程公告');
    updateUnreadIndicator(document.querySelector('[data-message-kind="mail"]'), counts.unseen?.mail || 0, '課程信件');
    ctx.renderDeskInbox?.(counts);
  });
  let previous;
  ctx.refreshCourseMessageUnread = (force = false) => {
    if (document.hidden || (!force && previous === semester())) return;
    previous = semester();
    for (const files of links) {
      const target = new URL(files.href);
      if (previous) target.searchParams.set('semester', previous); else target.searchParams.delete('semester');
      files.href = target.href;
    }
    void refresh();
  };
}

export function initialize(ctx) {
  if (!ctx.refreshCourseMessageUnread) return;
  let timer;
  const resume = (force = true) => {
    clearInterval(timer);
    if (document.hidden) return;
    ctx.refreshCourseMessageUnread(force);
    timer = setInterval(() => ctx.refreshCourseMessageUnread(true), 60000);
  };
  document.addEventListener("course-message-read", () => ctx.refreshCourseMessageUnread(true));
  resume(false);
  document.addEventListener('visibilitychange', () => resume());
  window.addEventListener('pageshow', event => { if (event.persisted) resume(); });
  window.addEventListener('pagehide', () => clearInterval(timer));
}
