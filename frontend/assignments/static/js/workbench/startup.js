const freshSeconds = 15 * 60;

export function register(ctx) {}

export function initialize(ctx) {
  if (!ctx.IS_GUEST && !ctx.IS_READONLY_VIEW) {
    // Use the same clock as the account snapshot. A different browser or
    // account must not suppress a first sync, and fresh data needs no refetch.
    const age = (ctx.config.serverNow || Date.now() / 1000) - ctx.currentCacheTs;
    const fresh = ctx.hasCache && ctx.currentCacheTs > 0 && age >= 0 && age < freshSeconds;
    if (!fresh) {
      setTimeout(() => {
        ctx.refreshAssignments(true, ctx.currentSemesterFilters, false, { silent: ctx.hasCache });
      }, ctx.hasCache ? 1000 : 0);
    }
  }

  window.addEventListener("orientationchange", function () {
    setTimeout(() => {
      ctx.applyFilters();
    }, 300);
  });
}
