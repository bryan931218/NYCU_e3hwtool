export function register(ctx) {
  ctx.fetchAndSwapContent = async function fetchAndSwapContent() {
    const url = new URL("/api/assignments/snapshot", window.location.href);
    url.search = window.location.search;
    const contentResponse = await fetch(url, { cache: "no-store", redirect: "error" });
    if (!contentResponse.ok) {
      throw new Error("無法獲取更新後的內容");
    }

    const html = await contentResponse.text();
    const parser = new DOMParser();
    const doc = parser.parseFromString(html, "text/html");

    const state = doc.body.dataset;
    const nextTs = Number(state.cacheTs);
    const newViewDue = doc.getElementById("viewDue");
    const newViewCourse = doc.getElementById("viewCourse");
    if (state.viewUser !== document.body.dataset.viewUser ||
        state.readonlyView !== document.body.dataset.readonlyView ||
        !newViewDue || !newViewCourse || !Number.isFinite(nextTs)) {
      throw new Error("頁面已變更，請重新整理");
    }
    if (nextTs < ctx.currentCacheTs) return;
    // Move the already parsed nodes. Serializing and parsing the whole table
    // again blocks clicks on large multi-semester accounts.
    ctx.viewDue.replaceChildren(...newViewDue.childNodes);
    ctx.viewCourse.replaceChildren(...newViewCourse.childNodes);
    if (!doc.getElementById("workspaceEmpty")) {
      document.getElementById("workspaceEmpty")?.remove();
    }

    const currentSemesterSelector = document.getElementById("semesterSelector");
    const newSemesterSelector = doc.getElementById("semesterSelector");
    if (currentSemesterSelector && newSemesterSelector) {
      // Don't close the menu or detach a pending click during background sync.
      newSemesterSelector.open = currentSemesterSelector.open;
      if (!currentSemesterSelector.isEqualNode(newSemesterSelector)) {
        const focused = document.activeElement;
        const restoreFocus = currentSemesterSelector.contains(focused);
        const replacement = newSemesterSelector.cloneNode(true);
        currentSemesterSelector.replaceWith(replacement);
        if (restoreFocus) {
          const option = [...replacement.querySelectorAll("[data-semester-filter]")]
            .find(input => input.value === focused.value);
          (option || replacement.querySelector("summary"))?.focus({ preventScroll: true });
        }
      }
    } else if (!currentSemesterSelector && newSemesterSelector) {
      const actions = document.querySelector(".workspace-actions");
      if (actions) actions.prepend(newSemesterSelector.cloneNode(true));
    } else if (currentSemesterSelector && !newSemesterSelector) {
      currentSemesterSelector.remove();
    }
    // A background response can still contain the previous term after a save
    // finishes. Preserve the visible selection if it is still available.
    const activeTerm = ctx.currentSemesterFilters?.[0];
    if (activeTerm) {
      const active = Array.from(document.querySelectorAll("[data-semester-filter]")).find(input => input.value === activeTerm);
      if (active) {
        active.checked = true;
        ctx.syncSemesterSelectorSummary(active);
      }
    }
    const refreshedSemesterFilters = ctx.readCheckedSemesterFilters();
    if (refreshedSemesterFilters.length) {
      ctx.currentSemesterFilters = refreshedSemesterFilters;
      ctx.USER_PREFERENCES.semester_filter = refreshedSemesterFilters.slice();
    }

    ["ignoredCount", "siteLastUpdated"].forEach((id) => {
      const current = document.getElementById(id);
      const next = doc.getElementById(id);
      if (current && next) current.textContent = next.textContent;
    });

    const workbook = document.getElementById("workbookExport");
    const replacement = doc.getElementById("workbookExport");
    if (workbook && replacement) workbook.querySelector("a").href = replacement.querySelector("a").href;
    else if (replacement) document.getElementById("moreOperationsPanel")?.prepend(replacement);
    else workbook?.remove();

    ctx.hydrateLocalAssignments();
    ctx.applyFilters();
    ctx.hasCache = !doc.getElementById("workspaceEmpty");
    ctx.currentCacheTs = nextTs;
    document.body.dataset.cacheTs = String(nextTs);
    void ctx.refreshUserAvatar?.(true);
  };

  ctx.fetchCacheStatus = async function fetchCacheStatus() {
    const resp = await fetch(ctx.CACHE_SYNC_ENDPOINT || ctx.config.cacheUrl, {
      cache: "no-store",
      credentials: "same-origin",
    });
    if (!resp.ok) throw new Error("HTTP " + resp.status);
    const data = await resp.json();
    if (!data.ok) throw new Error(data.error || "cache error");
    return data;
  };

  ctx.waitForCacheUpdate = async function waitForCacheUpdate(
    prevTs,
    timeoutMs = 300000,
    intervalMs = 2500,
  ) {
    const start = Date.now();
    let lastStatus = null;
    while (Date.now() - start < timeoutMs) {
      try {
        const status = await ctx.fetchCacheStatus();
        lastStatus = status;
        if (status.refresh_status === "error") {
          throw new Error(status.refresh_error || "背景更新失敗");
        }
        const ts = Number(status.ts || 0);
        if (!Number.isNaN(ts) && ts > prevTs) {
          return { ts, pending: false };
        }
        if (
          status.refresh_status === "success" &&
          !status.refresh_in_progress &&
          !Number.isNaN(ts) &&
          ts >= prevTs
        ) {
          return { ts, pending: false };
        }
      } catch (err) {
        if (lastStatus && lastStatus.refresh_status === "error") {
          throw err;
        }
        console.error("poll cache failed:", err.message);
      }
      await new Promise((res) => setTimeout(res, intervalMs));
    }
    if (lastStatus && lastStatus.refresh_in_progress) {
      return { ts: Number(lastStatus.ts || 0), pending: true };
    }
    throw new Error("等待更新逾時");
  };

  ctx.refreshAssignments = async function refreshAssignments(
    background = true,
    semesterFilters = ctx.currentSemesterFilters,
    includeArchived = false,
    { silent = false } = {},
  ) {
    if (ctx.refreshInFlight) {
      return;
    }
    ctx.refreshInFlight = true;
    let retryAfterCurrentRefresh = false;
    const normalizedSemesters = ctx.normalizeSemesterFilters(semesterFilters);
    document
      .querySelectorAll("#manualRefreshBtn, #archiveRefreshBtn")
      .forEach((button) => {
        button.disabled = true;
      });
    try {
      if (background) {
        if (!silent) ctx.bgRefreshIndicator?.classList.add("active");
      } else {
        ctx.showLoader("資料更新中，請稍候...");
      }

      const requestPayload = normalizedSemesters.length
        ? { semesterFilters: normalizedSemesters }
        : {};
      if (includeArchived) requestPayload.includeArchived = true;
      const r = await fetch(ctx.config.assignmentsUrl, {
        method: "POST",
        credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(requestPayload),
      });

      if (!r.ok) {
        throw new Error("HTTP " + r.status);
      }

      const response = await r.json();
      if (response.ok) {
        retryAfterCurrentRefresh =
          !!response.in_progress && normalizedSemesters.length > 0;
        const prevTs = Number(ctx.currentCacheTs || 0);
        if (response.background) {
          const updateResult = await ctx.waitForCacheUpdate(prevTs);
          if (updateResult.pending) {
            if (!silent) ctx.showToast("背景更新仍在進行，完成後會自動同步畫面。", "info");
            return;
          }
        }
        await ctx.fetchAndSwapContent();
        if (!silent && !retryAfterCurrentRefresh) {
          ctx.showToast(
            includeArchived ? "舊學期已載入" : "資料已成功更新",
            "success",
          );
        }
      } else {
        throw new Error("更新失敗");
      }
    } catch (e) {
      if (background) {
        ctx.bgRefreshIndicator &&
          ctx.bgRefreshIndicator.classList.remove("active");
        console.error("背景更新失敗：", e.message);
        ctx.showToast("背景更新失敗：" + e.message, "error");
      } else {
        ctx.hideLoader();
        ctx.showToast("更新失敗：" + e.message, "error");
      }
    } finally {
      ctx.refreshInFlight = false;
      document
        .querySelectorAll("#manualRefreshBtn, #archiveRefreshBtn")
        .forEach((button) => {
          button.disabled = false;
        });
      if (background) {
        ctx.bgRefreshIndicator &&
          ctx.bgRefreshIndicator.classList.remove("active");
      } else {
        ctx.hideLoader();
      }
      if (retryAfterCurrentRefresh) {
        setTimeout(
          () =>
            ctx.refreshAssignments(
              background,
              normalizedSemesters,
              includeArchived,
              { silent },
            ),
          100,
        );
      }
    }
  };
}

export function initialize(ctx) {}
