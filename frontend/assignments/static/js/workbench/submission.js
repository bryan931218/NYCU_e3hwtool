import { reviewOutcome } from "./delivery-review.js";
import { submissionReview } from "./zip-check.js";
// Show a separate confirmation step. No upload starts when files are selected.
const size = n => n >= 1048576 ? +(n / 1048576).toFixed(2) + " MB" : Math.ceil(n / 1024) + " KB";

export function selectionError(options, files, text) {
  if (options.existing_files && !files.length) return "請重新選擇本次要繳交的所有檔案。";
  if (!files.length && !text.trim()) return "請先選擇檔案或輸入文字。";
  if (files.length > options.count) return "超過可繳交的檔案數量。";
  if (files.some(f => !f.size || f.size > options.size)) return "檔案為空或超過單檔限制。";
  if (files.reduce((sum, f) => sum + f.size, 0) > options.total) return "檔案總大小超過 " + size(options.total) + "。";
  if (new Set(files.map(f => f.name.toLowerCase())).size !== files.length) return "請移除重複的檔名。";
  const ext = options.types.toLowerCase().split(/[,\s]+/).filter(Boolean);
  if (ext.length && ext.every(s => /^\.[a-z0-9.+_-]+$/.test(s)) &&
      files.some(f => !ext.some(e => f.name.toLowerCase().endsWith(e)))) return "檔案格式須符合 " + options.types;
  return "";
}

export function composeSubmission({ api, semester, course, module, item, data, action, done }) {
  const options = data.submission;
  const finalize = action === "submit";
  const draft = options.draft && !finalize;
  const label = draft ? "儲存草稿" : "正式繳交";
  const modal = document.getElementById("submissionTemplate").content.firstElementChild.cloneNode(true);
  const get = selector => modal.querySelector(selector);
  const picker = get("input[type=file]");
  const editor = get("textarea");
  const note = get("[role=status]");
  const list = get(".send-files");
  const next = get(".send-next");
  const back = get(".send-back");
  const close = get(".send-close");
  let files = [], checking = finalize, busy = false;
  get("h2").textContent = finalize ? "提交現有草稿" : options.replace ? (draft ? "修改草稿" : "重新繳交") : "繳交作業";
  get(".send-course").textContent = item.course;
  get(".send-task").textContent = item.title;
  get(".send-drop").hidden = !options.file || finalize;
  picker.multiple = options.count > 1;
  get(".send-limit").textContent = [options.types && options.types !== "*" ? options.types : "",
    "最多 " + options.count + " 個", options.size < options.total ? "單檔 " + size(options.size) : "", "合計 " + size(options.total)].filter(Boolean).join(" · ");
  get(".send-text").hidden = !options.text || finalize;
  editor.value = data.answer || "";
  get(".send-words").textContent = options.words ? "上限 " + options.words + " 字詞" : "";
  get(".send-notice").textContent = draft ? "這份作業需要兩步驟。儲存後還須正式繳交。"
    : "送出後會直接提交至 E3，可能無法再修改。";
  const checks = get(".send-checks");
  checks.onchange = () => { if (!busy && !next.disabled) note.textContent = ""; };
  function consent(name, text) {
    const row = document.createElement("label");
    const input = document.createElement("input");
    input.type = "checkbox";
    input.name = name;
    row.append(input, text);
    checks.append(row);
  }
  if (!finalize && options.replace) consent("replace", "我確認以這次的完整內容取代舊文字與所有舊檔案。");
  if (options.team) consent("team", "我確認這是小組作業，操作會影響同組成員。");
  if (options.statement) consent("accept", options.statement);
  let revision = 0;
  async function audit(version, entries) {
    const panel = get(".send-audit");
    panel.replaceChildren();
    panel.classList.remove("review-needed");
    next.disabled = true;
    const title = document.createElement("strong");
    title.textContent = "正在核對繳交內容…";
    panel.append(title);
    const report = finalize
      ? { notes: entries.some(f => /\.zip$/i.test(f.name)) ? ["現有草稿只能核對檔名，請先確認 ZIP 內容。"] : [], archives: [] }
      : await submissionReview(files.slice(), data.content || "").catch(() => ({ notes:["無法核對內容，請自行確認。"], archives:[] }));
    if (version !== revision) return;
    title.textContent = ["繳交確認", entries.length + " 個檔案", editor.value.trim() && "含線上文字"].filter(Boolean).join(" · ");
    const [state, label] = reviewOutcome({...data, team: options.team});
    const due = Number(data.due || options.due || item.dueTs);
    const when = due > 0 && Number.isFinite(due) ? new Date(due * 1000).toLocaleString("zh-TW", {
      timeZone: "Asia/Taipei", month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", hour12: false
    }) : "";
    const status = document.createElement("div");
    status.textContent = [state !== "unknown" && "目前狀態 · " + label, when && "截止 " + when].filter(Boolean).join("　");
    panel.append(status);
    for (const {name, paths} of report.archives) {
      const details = document.createElement("details");
      const summary = document.createElement("summary");
      summary.textContent = name + " · " + paths.length + " 個檔案";
      const contents = document.createElement("pre");
      contents.textContent = paths.slice(0,100).join("\n") + (paths.length > 100 ? "\n… 僅顯示前 100 個檔名" : "");
      details.append(summary, contents);
      panel.append(details);
    }
    panel.classList.toggle("review-needed", !!report.notes.length);
    for (const line of report.notes.slice(0,16)) {
      const detail = document.createElement("div");
      detail.textContent = line;
      panel.append(detail);
    }
    next.disabled = false;
  }
  function render() {
    revision++;
    next.disabled = false;
    note.textContent = "";
    get(".send-edit").hidden = checking;
    get(".send-review").hidden = !checking;
    back.hidden = !checking || finalize;
    next.textContent = checking ? "確認" + label : "下一步 · " + label;
    list.replaceChildren();
    const entries = finalize ? data.files.map(name => ({ name })) : files;
    entries.forEach(({ name, size: bytes }, i) => {
      const row = document.createElement("li");
      row.append(name);
      if (bytes != null) {
        const meta = document.createElement("small");
        meta.textContent = size(bytes);
        row.append(meta);
      }
      if (!checking) {
        const remove = document.createElement("button");
        remove.type = "button";
        remove.textContent = "×";
        remove.setAttribute("aria-label", "移除 " + name);
        remove.onclick = () => { files.splice(i, 1); render(); };
        row.append(remove);
      }
      list.append(row);
    });
    if (checking) void audit(revision, entries);
    get(".send-answer").textContent = editor.value;
    get(".send-answer").hidden = !editor.value;
    for (const input of checks.querySelectorAll("input")) input.checked = false;
  }
  picker.onchange = () => {
    files = picker.multiple ? files.concat([...picker.files]) : [...picker.files];
    picker.value = "";
    render();
  };
  back.onclick = () => { checking = false; render(); };
  close.onclick = () => modal.close();
  modal.oncancel = event => { if (busy) event.preventDefault(); };
  modal.addEventListener("backdrop-dismiss", event => {
    if (busy || ((files.length || editor.value !== (data.answer || "")) &&
        !window.confirm("關閉會清除本次選擇的檔案和未送出的修改，確定關閉嗎？"))) event.preventDefault();
  });
  modal.onclose = () => modal.remove();
  next.onclick = async () => {
    if (busy || next.disabled) return;
    if (!checking) {
      const message = selectionError(options, files, editor.value);
      if (message) { note.textContent = message; note.scrollIntoView({ block: "nearest" }); return; }
      checking = true;
      render();
      get(".send-scroll").scrollTop = 0;
      (checks.querySelector("input") || back).focus();
      return;
    }
    const missing = checks.querySelector("input:not(:checked)");
    if (missing) { note.textContent = "請先閱讀並勾選確認事項。"; missing.focus(); return; }
    const body = new FormData();
    for (const [key, value] of Object.entries({ semester, course, module, action, revision: options.revision, confirm: "1" }))
      body.set(key, value);
    if (!finalize && options.text) body.set("text", editor.value);
    for (const file of files) body.append("files", file);
    for (const input of checks.querySelectorAll("input:checked")) body.set(input.name, "1");
    busy = close.disabled = next.disabled = back.disabled = true;
    note.textContent = "正在送出並核對 E3 紀錄…";
    note.scrollIntoView({ block: "nearest" });
    const unknown = "無法確認結果，請先重新核對繳交狀態，避免重複送出。";
    try {
      const response = await fetch(api, { method: "POST", body, cache: "no-store", redirect: "error" });
      if (response.status === 413) throw new Error("檔案過大，請縮小後再試。");
      const result = await response.json();
      if (!response.ok || !result.ok) {
        if (response.status === 400 || response.status === 413) next.disabled = false;
        throw new Error(result.error || unknown);
      }
      modal.close();
      done(result);
    } catch (error) {
      note.textContent = error instanceof TypeError || error instanceof SyntaxError ? unknown : error.message;
      if (next.disabled) back.hidden = true;
      note.scrollIntoView({ block: "nearest" });
    } finally {
      busy = close.disabled = back.disabled = false;
    }
  };
  render();
  document.querySelector(".desk-dialogs").append(modal);
  modal.showModal();
}
