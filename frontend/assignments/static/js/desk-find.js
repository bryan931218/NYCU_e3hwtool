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
