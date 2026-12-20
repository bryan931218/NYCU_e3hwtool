// One modal for files opened from the library, messages, search or an assignment.
const element = (tag, text, cls) => {
  const el = document.createElement(tag);
  if (text) el.textContent = text;
  if (cls) el.className = cls;
  return el;
};

async function pdfView(bytes, body, tools, signal) {
  const base = "/line/pdf/";
  const pdf = await import(base + "pdf.min.mjs");
  if (signal.aborted) return;
  pdf.GlobalWorkerOptions.workerSrc = base + "pdf.worker.min.mjs";
  const load = pdf.getDocument({ data: bytes, isEvalSupported: false, useWasm: false, maxImageSize: 16000000,
    cMapUrl: base + "cmaps/", cMapPacked: true, standardFontDataUrl: base + "standard_fonts/" });
  signal.addEventListener("abort", () => load.destroy().catch(() => {}), { once: true });
  const file = await load.promise;
  const control = (text, name) => {
    const b = element("button", text);
    b.type = "button";
    b.setAttribute("aria-label", name);
    return b;
  };
  const prev = control("‹", "上一頁"), next = control("›", "下一頁");
  const zoomIn = control("＋", "放大"), zoomOut = control("−", "縮小");
  const count = element("span");
  tools.append(prev, count, next, zoomOut, zoomIn);
  let current = 1, busy = false, zoom = 1;
  async function render(n) {
    if (busy || signal.aborted || n < 1 || n > file.numPages) return;
    busy = true;
    prev.disabled = next.disabled = true;
    try {
      const page = await file.getPage(n);
      if (signal.aborted) return;
      const { width, height } = page.getViewport({ scale: 1 });
      const scale = Math.min(Math.max(1280, body.clientWidth * 2) / width, Math.sqrt(5000000 / (width * height)));
      const viewport = page.getViewport({ scale });
      const canvas = element("canvas");
      canvas.width = Math.ceil(viewport.width);
      canvas.height = Math.ceil(viewport.height);
      canvas.setAttribute("aria-label", "第 " + n + " 頁");
      await page.render({ canvas, canvasContext: canvas.getContext("2d"), viewport }).promise;
      page.cleanup();
      if (signal.aborted) return;
      current = n;
      body.replaceChildren(canvas);
      body.scrollTo(0, 0);
      count.textContent = n + " / " + file.numPages;
    } catch {
      if (!signal.aborted) body.replaceChildren(element("p", "無法顯示這一頁，可下載原檔查看。"));
    } finally {
      busy = false;
      prev.disabled = current <= 1;
      next.disabled = current >= file.numPages;
    }
  }
  const resize = delta => {
    zoom = Math.min(3, Math.max(0.5, zoom + delta));
    body.style.setProperty("--zoom", zoom);
  };
  prev.onclick = () => render(current - 1);
  next.onclick = () => render(current + 1);
  zoomIn.onclick = () => resize(0.25);
  zoomOut.onclick = () => resize(-0.25);
  body.closest("dialog").addEventListener("keydown", event => {
    if (event.key === "ArrowLeft") render(current - 1);
    if (event.key === "ArrowRight") render(current + 1);
  }, { signal });
  await render(1);
}

async function showFile(response, body, tools, download, heading, signal) {
  const name = decodeURIComponent(response.headers.get("X-File-Name") || "attachment");
  const ext = name.split(".").pop().toLowerCase();
  const split = Number(response.headers.get("X-Preview-Bytes") || 0);
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (signal.aborted) return;
  heading.textContent = name;
  heading.title = name;
  const file = new Blob([bytes.subarray(split)], { type: "application/octet-stream" });
  const objectUrl = blob => {
    const url = URL.createObjectURL(blob);
    signal.addEventListener("abort", () => URL.revokeObjectURL(url), { once: true });
    return url;
  };
  download.href = objectUrl(file);
  download.download = name;
  download.hidden = false;
  const unsupported = () => body.replaceChildren(element("p", "無法預覽這份檔案，可下載原檔查看。"));
  try {
    if (split || /^(txt|csv|tsv|md|log|py|cpp|c|h|hpp|java|js|ts|json|css|sql|r|sh|tex|v|go|rs|s|xml|html|yaml|yml)$/.test(ext)) {
      const text = new TextDecoder().decode(bytes.subarray(0, split || 500000));
      const limited = response.headers.get("X-Preview-Limited") === "1" || (!split && bytes.length > 500000);
      if (split || limited) tools.append(element("span", limited ? "部分文字預覽" : "文字預覽"));
      body.replaceChildren(element("pre", text));
    } else if (ext === "pdf" || new TextDecoder().decode(bytes.subarray(0, 5)) === "%PDF-") {
      await pdfView(bytes, body, tools, signal);
    } else if (/^(png|jpe?g|gif|webp|bmp|avif|mp4|webm|mp3|wav|m4a|ogg)$/.test(ext)) {
      const type = /^(mp4|webm)$/.test(ext) ? "video" : /^(mp3|wav|m4a|ogg)$/.test(ext) ? "audio" : "image";
      const media = element(type === "image" ? "img" : type);
      const subtype = ({ jpg: "jpeg", mp3: "mpeg", m4a: "mp4" })[ext] || ext;
      media.controls = true;
      media.alt = name;
      media.onerror = unsupported;
      media.src = objectUrl(file.slice(0, file.size, type + "/" + subtype));
      body.replaceChildren(media);
    } else if (ext === "zip" || ext === "xlsx") {
      const { archiveView } = await import("./archive-view.js");
      await archiveView(file, ext, body, tools);
    } else unsupported();
  } catch {
    if (!signal.aborted) unsupported();
  }
}

async function openPreview(source) {
  const controller = new AbortController();
  const { signal } = controller;
  const dialog = element("dialog", "", "file-viewer");
  const bar = element("header");
  const heading = element("strong", source.textContent.trim() || source.title || "檔案預覽");
  const tools = element("div", "", "viewer-tools");
  const download = element("a", "下載原檔");
  const close = element("button", "×");
  const body = element("div", "", "viewer-body");
  dialog.setAttribute("aria-label", "檔案預覽");
  close.type = "button";
  close.setAttribute("aria-label", "關閉預覽");
  close.onclick = () => dialog.close();
  download.hidden = true;
  bar.append(heading, tools, download, close);
  const loading = element("p", "正在開啟檔案…");
  loading.setAttribute("role", "status");
  body.append(loading);
  dialog.append(bar, body);
  document.body.append(dialog);
  dialog.addEventListener("close", () => {
    controller.abort();
    dialog.remove();
    if (source.isConnected) source.focus({ preventScroll: true });
  }, { once: true });
  dialog.addEventListener("click", event => { if (event.target === dialog) dialog.close(); });
  dialog.showModal();
  try {
    const response = await fetch("/api/course-files/preview", {
      method: "POST", cache: "no-store", signal, headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ticket: source.dataset.filePreview }),
    });
    if (response.redirected || response.status === 401) {
      loading.textContent = "登入已失效，請重新登入。";
    } else if (!response.ok) {
      loading.textContent = (await response.json()).error || "暫時無法讀取附件。";
    } else if (response.headers.get("X-File-Name")) {
      await showFile(response, body, tools, download, heading, signal);
    } else loading.textContent = "無法取得檔案，請重新整理後重試。";
  } catch {
    if (!signal.aborted) loading.textContent = "目前無法讀取檔案，請檢查連線後再試。";
  }
}

document.addEventListener("click", event => {
  const source = event.target.closest("[data-file-preview]");
  if (!source || event.defaultPrevented) return;
  event.preventDefault();
  openPreview(source);
}, true);
