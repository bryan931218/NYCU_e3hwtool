const sources = { tasks: "作業", announcements: "公告", mail: "信件", files: "附件" };

export function localAssignment(value, semester) {
  let url;
  try { url = new URL(value); } catch { return ""; }
  const ids = url.searchParams.getAll("id");
  if (!["https://e3p.nycu.edu.tw", "https://e3.nycu.edu.tw"].includes(url.origin)
      || url.username || url.password || url.pathname !== "/mod/assign/view.php"
      || ids.length !== 1 || !/^[1-9]\d{0,9}$/.test(ids[0])) return "";
  const term = /^\d{2,3}-[1-3X]$/.test(semester) ? "?semester=" + semester : "";
  return "/" + term + "#assignment-" + ids[0];
}

export async function lookup(endpoint, payload, signal) {
  const response = await fetch(endpoint, { method: "POST", signal, cache: "no-store",
    headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
  if (response.redirected) throw new Error("請重新登入。");
  if (!response.ok) throw new Error((await response.json()).error || "查詢失敗");
  return response.json();
}

export function resultLink(kind, entry, related = false) {
  const result = document.createElement("a");
  result.className = "find-entry";
  const url = new URL(entry.url, location.origin);
  if (kind === "files" && entry.preview) {
    result.href = "#preview";
    result.dataset.filePreview = entry.preview;
    result.setAttribute("aria-haspopup", "dialog");
  } else if (kind === "files" && url.protocol === "https:") {
    result.target = "_blank";
    result.rel = "noopener noreferrer";
    result.href = url.href;
  } else if (url.origin === location.origin) result.href = url.href;
  const label = document.createElement("span");
  label.textContent = sources[kind] + (related && !entry.direct ? " · 可能相關" : "");
  const title = document.createElement("strong");
  title.textContent = entry.title;
  const info = document.createElement("small");
  const stamp = entry.updated ? new Date(entry.updated * 1000).toLocaleDateString("zh-TW", {
    timeZone: "Asia/Taipei", month: "numeric", day: "numeric" }) : "";
  if (related && stamp) label.textContent += " · " + stamp + " 更新";
  info.textContent = [!related && entry.course, entry.evidence || entry.snippet].filter(Boolean).join(" · ");
  result.append(label, title);
  if (info.textContent) result.append(info);
  return result;
}

export function openSearch(dialog, semester) {
  if (!dialog.open) return;
  const input = dialog.querySelector("input");
  const output = dialog.querySelector("#findResults");
  const status = dialog.querySelector("#findStatus");
  const tabs = dialog.querySelectorAll("[data-source]");
  let controller, timer, data, source = "all";
  const lifetime = new AbortController();
  const options = { signal: lifetime.signal };

  function render() {
    output.replaceChildren();
    for (const tab of tabs) tab.setAttribute("aria-pressed", String(tab.dataset.source === source));
    const scope = (data?.semester || semester || "本學期") + " · ";
    if (!data) {
      status.textContent = scope + "搜尋已同步的標題、訊息內文與檔名";
      return;
    }
    const keys = source === "all" ? Object.keys(sources) : [source];
    const items = keys.flatMap(key => data.groups[key].map(item => resultLink(key, item)));
    const limited = data.more.some(key => keys.includes(key));
    const partial = data.incomplete.filter(key => keys.includes(key)).map(key => sources[key]);
    status.textContent = scope + (limited ? "顯示前 " : "找到 ") + items.length + " 筆"
      + (partial.length ? " · " + partial.join("、") + "尚未同步完整" : "");
    output.append(...items);
    output.scrollTop = 0;
  }
  function update() {
    clearTimeout(timer);
    controller?.abort();
    data = null;
    render();
    const query = input.value.trim();
    if (!query) return;
    status.textContent = "搜尋中…";
    const request = new AbortController();
    controller = request;
    timer = setTimeout(async () => {
      try {
        const result = await lookup(dialog.dataset.endpoint, { semester, query }, request.signal);
        if (request.signal.aborted) return;
        data = result;
        render();
      } catch (error) {
        if (!request.signal.aborted) status.textContent = error instanceof TypeError ? "無法連線，請重試。" : error.message;
      }
    }, 240);
  }
  for (const tab of tabs) tab.addEventListener("click", () => { source = tab.dataset.source; render(); }, options);
  input.addEventListener("input", e => { if (!e.isComposing) update(); }, options);
  input.addEventListener("compositionend", update, options);
  input.addEventListener("keydown", event => {
    if (event.isComposing) return;
    if (event.key === "ArrowDown") { event.preventDefault(); output.firstElementChild?.focus(); }
    if (event.key === "Enter") {
      event.preventDefault();
      output.firstElementChild?.click();
    }
  }, options);
  output.addEventListener("keydown", event => {
    if (event.key === "Enter" && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) {
      event.preventDefault();
      event.target.closest("a")?.click();
      return;
    }
    if (!["ArrowDown", "ArrowUp"].includes(event.key)) return;
    event.preventDefault();
    if (event.key === "ArrowUp") (event.target.previousElementSibling || input).focus();
    else event.target.nextElementSibling?.focus();
  }, options);
  output.addEventListener("click", event => {
    if (event.target.closest("a:not([data-file-preview])") && !event.ctrlKey && !event.metaKey) dialog.close();
  }, options);
  dialog.addEventListener("close", () => {
    controller?.abort();
    clearTimeout(timer);
    lifetime.abort();
    output.replaceChildren();
    input.value = "";
  }, { once: true });
  input.focus();
  update();
}
