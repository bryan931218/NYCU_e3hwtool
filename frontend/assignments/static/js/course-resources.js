// Shared by the course dialog, assignment reader, messages and file library.
export function recentlyUpdated(timestamp, now = Date.now() / 1000) {
  return Number.isFinite(timestamp) && timestamp > 0 && timestamp <= now && now - timestamp < 7 * 86400;
}

const paths = {
  home: "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  bookmark: "M6 3h12v18l-6-4-6 4z",
  clock: "M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0M12 7v5l3 2",
  down: "m6 9 6 6 6-6",
  members: "M15 21v-2a6 6 0 0 0-12 0v2m10-14a4 4 0 1 1-8 0 4 4 0 0 1 8 0zm4-4a4 4 0 0 1 0 8m1 3q4 1 4 7",
  list: "M4 5h1m4 0h11M4 12h1m4 0h11M4 19h1m4 0h11",
  star: "m12 2 3 6.5 7 1-5 5 1.2 7-6.2-3.4L5.8 21.5l1.2-7-5-5 7-1z",
  bell: "M5 10a7 7 0 1 1 14 0v5l2 3H3l2-3zm5 11q2 2 4 0",
  award: "M7 3h10v5a5 5 0 0 1-10 0zM7 5H3v1q0 5 5 5m9-6h4v1q0 5-5 5m-4 2v5m-5 3 1-3h8l1 3z",
  book: "M12 6Q7 3 2 5v14q5-2 10 1 5-3 10-1V5Q17 3 12 6v14",
  mail: "M3 5h18v14H3z M3 6l9 7 9-7",
  news: "M3 15V8l16-5v17L3 15Zm0 0 4 6h4l-3-4m14-7v3",
  clip: "M9 13l7-7a3 3 0 0 1 4 4L10 20a5 5 0 0 1-7-7L14 2m-7 11-1 1a2 2 0 0 0 3 3l8-8",
  edit: "M4 16 17 3l4 4L8 20l-5 1zM14 6l4 4",
  ignore: "M3 3l18 18M9 5q8-2 13 7l-3 4M6 7l-4 5q5 9 14 6M10 10a3 3 0 0 0 4 4",
  delete: "M3 6h18M9 6V3h6v3M6 6l1 15h10l1-15M10 10v7m4-7v7",
  external: "M14 4h6v6m0-6L10 14m9-1v6a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V6a1 1 0 0 1 1-1h6",
  preview: "M2 12Q12-3 22 12 12 27 2 12ZM15 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0Z",
  folder: "M3 19V5h7l2 3h9v11zm0-8h18",
  page: "M3 4h18v16H3zm0 5h18M6 6.5h.5m2 0h.5M7 13h10m-10 3h6",
  quiz: "M6 4H4v17h16V4h-2M8 3h8v4H8zm-.5 11 3 3 6-6",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0zm-2 5 6 6",
  right: "m9 6 6 6-6 6",
  link: "M9 14l6-6M11 6l2-2a5 5 0 0 1 7 7l-3 3M7 10l-3 3a5 5 0 0 0 7 7l2-2",
  discussion: "M4 4h16v13H9l-5 4zM8 9h8m-8 4h5",
  file: "M5 3h9l5 5v13H5zM14 3v6h5M8 13h8m-8 4h5",
};
export function icon(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  const path = document.createElementNS(svg.namespaceURI, "path");
  svg.setAttribute("class", "resource-icon");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("aria-hidden", "true");
  path.setAttribute("d", paths[name] || paths.file);
  svg.append(path);
  return svg;
}

const types = {
  pdf: "pdf", ppt: "slides", pptx: "slides", key: "slides", odp: "slides",
  docx: "document", doc: "document", txt: "document", odt: "document", md: "document",
  xls: "spreadsheet", xlsx: "spreadsheet", csv: "spreadsheet", ods: "spreadsheet",
  zip: "archive", rar: "archive", "7z": "archive", tar: "archive", gz: "archive",
  png: "image", jpg: "image", jpeg: "image", svg: "image", gif: "image", webp: "image",
  py: "code", java: "code", cpp: "code", js: "code", ipynb: "code", c: "code",
};
const activities = { link:"link", 網頁:"page", 資料夾:"folder", 連結:"link", 書籍:"book", 討論區:"discussion", 測驗:"quiz", 作業:"quiz", 公告:"news", 信件:"mail" };

export function fileKind(item) {
  if (Object.hasOwn(activities, item.type)) return { kind: activities[item.type] };
  const name = item.filename || item.title || "";
  let path = "";
  try { path = decodeURIComponent(new URL(item.url).pathname); } catch {}
  const ext = (item.extension || name.match(/\.([a-z0-9]{1,8})$/i)?.[1] ||
    path.match(/\/pluginfile\.php\/.*\.([a-z0-9]{1,8})$/i)?.[1] || "").toLowerCase();
  if (Object.hasOwn(types, ext)) return { kind: types[ext], label: ext.toUpperCase() };
  if (item.type && /[\u3400-\u9fff]/.test(item.type) && item.type !== "檔案") return { kind: "page" };
  if (!item.preview && !item.type && item.url) return { kind: "link" };
  return { kind: "file", label: ext.length <= 4 ? ext.toUpperCase() : "" };
}

export function resourceMark(item) {
  const mark = document.createElement("span");
  const { kind, label } = fileKind(item);
  mark.className = "resource-mark";
  mark.dataset.kind = kind;
  mark.setAttribute("aria-hidden", "true");
  if (label) {
    const sheet = document.createElement("span");
    sheet.className = "resource-sheet";
    const tag = document.createElement("b");
    tag.textContent = label;
    sheet.append(tag);
    mark.append(sheet);
  } else mark.append(icon(kind));
  return mark;
}

export function decorateResource(row, item, meta = "", action = "") {
  row.classList.add("resource-row");
  const copy = document.createElement("span");
  copy.className = "resource-copy";
  const title = document.createElement("strong");
  title.textContent = item.title || item.filename || "附件";
  if (recentlyUpdated(item.modified)) {
    const mark = document.createElement("span");
    mark.className = "fresh-mark";
    mark.textContent = "近期更新";
    title.append(mark);
  }
  copy.append(title);
  if (meta) {
    const detail = document.createElement("small");
    detail.textContent = meta;
    copy.append(detail);
  }
  row.replaceChildren(resourceMark(item), copy);
  const symbol = action || (row.tagName === "SUMMARY" ? "right" : item.preview ? "preview" :
    row.target === "_blank" ? "external" : row.tagName === "A" || row.tagName === "BUTTON" ? "right" : "");
  if (symbol) row.append(icon(symbol));
  return row;
}

export function materialGroups(items, query = "") {
  const normalize = s => s.normalize("NFKC").toLowerCase();
  const terms = normalize(query).split(/\s+/).filter(Boolean);
  const groups = new Map();
  for (const item of items) {
    const text = normalize([item.title, item.filename, item.folder, item.section, item.type, fileKind(item).label].join(" "));
    if (!terms.every(term => text.includes(term))) continue;
    const key = item.section_index ?? item.section;
    if (!groups.has(key)) groups.set(key, { key, title: item.section || "課程資料", items: [] });
    groups.get(key).items.push(item);
  }
  return [...groups.values()];
}

export function messagePhoto(entry) {
  if (!entry.preview) return null;
  const path = String(entry.url || "").split(/[?#]/)[0];
  if (![path, entry.filename, entry.title].some(value => /\.(?:png|jpe?g|webp|gif|bmp|avif)$/i.test(value || ""))) return null;
  const photo = document.createElement("e3-photo");
  const button = document.createElement("button");
  button.type = "button";
  button.dataset.filePreview = entry.preview;
  button.setAttribute("aria-haspopup","dialog");
  button.title = entry.title || "圖片附件";
  const caption = document.createElement("span");
  caption.textContent = button.title;
  const hint = document.createElement("small");
  hint.textContent = "讀取圖片中…";
  button.append(caption, hint);
  photo.append(button);
  return photo;
}
