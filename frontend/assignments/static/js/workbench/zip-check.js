// Read only the directory of a conventional single-volume ZIP. Never extract contents.
const unsupported = "無法核對這份 ZIP。請確認檔案完整，並使用一般、未加密的 ZIP 格式。";
const reject = (message = unsupported) => { throw new Error(message); };
const read = async blob => new DataView(await blob.arrayBuffer());

export async function zipDirectory(file, entries = null) {
  const tail = await read(file.slice(-65557));
  let offset = tail.byteLength - 22;
  while (offset >= 0 && (tail.getUint32(offset, true) !== 0x06054b50 ||
         offset + 22 + tail.getUint16(offset + 20, true) !== tail.byteLength)) offset--;
  if (offset < 0 || tail.getUint32(offset + 4, true)) reject();
  const count = tail.getUint16(offset + 10, true);
  const size = tail.getUint32(offset + 12, true);
  const start = tail.getUint32(offset + 16, true);
  if (count !== tail.getUint16(offset + 8, true) || start + size !== file.size - tail.byteLength + offset) reject();
  if (count > 3000 || size > 2 * 1024 * 1024) reject("目錄過大，請在電腦上檢查壓縮檔。");
  const data = await read(file.slice(start, start + size));
  const names = new Map();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let at = 0;
  for (let i = 0; i < count; i++) {
    if (at + 46 > size || data.getUint32(at, true) !== 0x02014b50 || data.getUint16(at + 8, true) & 1 ||
        data.getUint16(at + 34, true) || data.getUint32(at + 42, true) + 30 > start) reject();
    const length = data.getUint16(at + 28, true);
    const end = at + 46 + length + data.getUint16(at + 30, true) + data.getUint16(at + 32, true);
    if (!length || length > 1024 || end > size) reject();
    let path;
    try {
      path = decoder.decode(new Uint8Array(data.buffer, at + 46, length)).normalize("NFC").replaceAll("\\", "/");
    } catch { reject("無法辨識檔名編碼，請用 UTF-8 重新壓縮。"); }
    if (/[\x00-\x1f\u202a-\u202e\u2066-\u2069]|(^|\/)\.{1,2}(\/|$)|^\/|\/\//.test(path) || names.has(path)) reject();
    const bytes = data.getUint32(at + 24, true);
    if (bytes === 0xffffffff) reject();
    if (!path.endsWith("/") && !/(^|\/)(__MACOSX|\.DS_Store|Thumbs\.db|[.]_.*)(\/|$)/i.test(path))
      names.set(path, bytes);
    if (entries) entries.set(path, {
      method: data.getUint16(at + 10, true), size: bytes,
      length: data.getUint32(at + 20, true), offset: data.getUint32(at + 42, true),
    });
    at = end;
  }
  if (at !== size) reject();
  return names;
}

export function compareNames(names, required) {
  const paths = [...names.keys()];
  const expected = required.normalize("NFC").replaceAll("\\", "/").split(/[,，\n]/).map(s => s.trim()).filter(Boolean);
  const notes = [];
  if (!paths.length) return ["未找到可繳交的檔案"];
  for (const name of new Set(expected)) {
    if (names.has(name)) continue;
    const same = paths.find(p => p.toLowerCase() === name.toLowerCase());
    const nested = paths.find(p => p.endsWith("/" + name));
    if (same) notes.push("大小寫不同　" + same + " → " + name);
    else if (nested) notes.push("路徑不同　" + nested + " → " + name);
    else notes.push("未找到　" + name);
  }
  const first = paths[0].split("/")[0];
  if (!expected.length && paths.every(p => p.startsWith(first + "/")))
    notes.push("所有檔案都在 " + first + "/ 內，請核對是否需要這層資料夾。");
  for (const [name, size] of names) if (size === 0) notes.push("空檔案　" + name);
  return notes;
}

export function setupZip(root, description) {
  const input = root.querySelector('input[type=file]');
  const required = root.querySelector("textarea");
  const output = root.querySelector("[role=status]");
  const hints = root.querySelector(".zip-hints");
  let names, revision = 0;
  function review() {
    if (!names) return;
    const notes = compareNames(names, required.value);
    const summary = notes.length ? "請確認 " + notes.length + " 項" :
      /[^,，\s]/.test(required.value) ? "已找到指定檔名" : "可填入要比對的檔名";
    output.textContent = [names.size + " 個檔案 · " + summary, ...notes.slice(0, 8),
      ...(notes.length > 8 ? ["另有 " + (notes.length - 8) + " 項"] : [])].join("\n");
    output.classList.toggle("review-needed", !!notes.length);
    const directory = root.querySelector(".zip-list");
    directory.hidden = names.size === 0;
    directory.querySelector("pre").textContent = [...names.keys()].slice(0, 100).join("\n") +
      (names.size > 100 ? "\n… 僅顯示前 100 個檔名" : "");
  }
  input.addEventListener("change", async () => {
    const current = ++revision;
    const file = input.files[0];
    names = null;
    root.querySelector(".zip-list").hidden = true;
    output.textContent = file ? "讀取目錄中…" : "";
    if (!file) return;
    try {
      const result = await zipDirectory(file);
      if (current !== revision) return;
      names = result;
      review();
    } catch (error) {
      if (current === revision) output.textContent = error instanceof DOMException ? unsupported : error.message;
    }
  });
  required.addEventListener("input", review);
  const tokens = description.match(/(?<![\w./-])(?:[\w-]+\/){0,5}[\w-]+\.(?:py|md|pdf|txt|docx?|pptx?|ipynb|cpp|c|java|js|h|csv|json|v|sv)\b/gi);
  if (tokens) {
    hints.textContent = "說明中提到的檔名";
    for (const path of [...new Set(tokens)].slice(0, 8)) {
      const add = document.createElement("button");
      add.type = "button";
      add.textContent = "+ " + path;
      add.addEventListener("click", () => {
        const entries = new Set(required.value.split(/[,，\n]/).map(s => s.trim()).filter(Boolean));
        entries.add(path);
        required.value = [...entries].join(", ");
        review();
      });
      hints.append(add);
    }
  }
}
