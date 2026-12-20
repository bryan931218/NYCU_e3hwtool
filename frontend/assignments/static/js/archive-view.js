import { zipDirectory } from "./workbench/zip-check.js";

// Read only small, named worksheet XML parts. Never follow relationships or evaluate formulas.
async function xml(file, meta) {
  const limit = 3 * 1024 * 1024;
  if (!meta || meta.size > limit || ![0, 8].includes(meta.method)) throw Error();
  const header = new DataView(await file.slice(meta.offset, meta.offset + 30).arrayBuffer());
  if (header.getUint32(0, true) !== 0x04034b50) throw Error();
  const start = meta.offset + 30 + header.getUint16(26, true) + header.getUint16(28, true);
  const part = file.slice(start, start + meta.length);
  const stream = meta.method === 8 ? part.stream().pipeThrough(new DecompressionStream("deflate-raw")) : part.stream();
  const reader = stream.getReader();
  const bytes = new Uint8Array(meta.size);
  let at = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    if (at + value.length > meta.size) { await reader.cancel(); throw Error(); }
    bytes.set(value, at);
    at += value.length;
  }
  const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  if (at !== meta.size || /<!DOCTYPE|<!ENTITY/i.test(text)) throw Error();
  const doc = new DOMParser().parseFromString(text, "application/xml");
  if (doc.querySelector("parsererror")) throw Error();
  return doc;
}

export async function archiveView(file, ext, body, tools) {
  const entries = new Map();
  const names = await zipDirectory(file, entries);
  if (ext === "zip") {
    tools.textContent = names.size + " 個檔案";
    body.replaceChildren(document.createElement("pre"));
    body.firstChild.textContent = [...names.keys()].join("\n") || "沒有檔案";
    return;
  }
  const sheets = [...names.keys()].filter(k => /^xl\/worksheets\/sheet\d+\.xml$/.test(k))
    .sort((a, b) => a.localeCompare(b, "en", { numeric: true }));
  if (!sheets.length) throw Error();
  const shared = entries.get("xl/sharedStrings.xml");
  const strings = shared ? [...(await xml(file, shared)).querySelectorAll("si")].map(el => el.textContent) : [];
  const pick = document.createElement("select");
  pick.setAttribute("aria-label", "選擇工作表");
  sheets.forEach((k, index) => pick.add(new Option("工作表 " + (index + 1), k)));
  tools.append(pick);
  async function render() {
    pick.disabled = true;
    try {
      const doc = await xml(file, entries.get(pick.value));
      const table = document.createElement("table");
      const rows = doc.querySelectorAll("sheetData row");
      let limited = rows.length > 300;
      for (const row of [...rows].slice(0, 300)) {
        const tr = table.insertRow();
        for (const cell of row.querySelectorAll("c")) {
          const letters = cell.getAttribute("r")?.match(/^[A-Z]+/)?.[0] || "";
          const col = [...letters].reduce((n, c) => n * 26 + c.charCodeAt(0) - 64, 0);
          if (col > 40 || tr.cells.length >= 40) { limited = true; break; }
          while (tr.cells.length < col - 1) tr.insertCell();
          const value = cell.querySelector("v, is")?.textContent || "";
          tr.insertCell().textContent = (cell.getAttribute("t") === "s" ? strings[Number(value)] || "" : value).slice(0, 2000);
        }
      }
      const note = document.createElement("caption");
      note.textContent = limited ? "數值預覽，最多 300 列、40 欄" : "數值預覽";
      table.prepend(note);
      body.replaceChildren(table);
    } catch { body.textContent = "無法預覽此工作表，可下載原檔查看。"; }
    finally { pick.disabled = false; }
  }
  pick.onchange = render;
  await render();
}
