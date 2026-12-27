import { bookmark, changeReading, readingState, showMark, shelfKey, watchReading } from "./reading-store.js";
// One modal for files opened from the library, messages, search or an assignment.
const element = (tag, text, cls) => {
  const el = document.createElement(tag);
  if (text) el.textContent = text;
  if (cls) el.className = cls;
  return el;
};

async function showFile(response, body, tools, download, heading, signal, assignment) {
  const name = decodeURIComponent(response.headers.get("X-File-Name") || "attachment");
  const ext = name.split(".").pop().toLowerCase();
  const paginated = response.headers.get("X-Preview-Format") === "pdf";
  const split = Number(response.headers.get("X-Preview-Bytes") || 0);
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (signal.aborted) return;
  heading.textContent = name;
  heading.title = name;
  if (document.getElementById("windowFile")) document.title = name;
  const file = new Blob([bytes.subarray(split)], { type: "application/octet-stream" });
  const objectUrl = blob => {
    const url = URL.createObjectURL(blob);
    signal.addEventListener("abort", () => URL.revokeObjectURL(url), { once: true });
    return url;
  };
  download.href = objectUrl(file);
  const identity = response.headers.get("X-Reading-Ref");
  if (identity) {
    const [account, term, course, ref] = identity.split(":");
    const key = shelfKey(account, term, course);
    changeReading(key, ref, "open", assignment);
    const toggle = bookmark(key, ref, name, message => window.alert(message));
    tools.after(toggle);
    watchReading(updated => {
      if (!updated || updated === key) showMark(toggle, name, readingState(key).saved.has(ref));
    }, signal);
  }
  download.download = name;
  download.hidden = false;
  const unsupported = () => body.replaceChildren(element("p", "無法預覽這份檔案，可下載原檔查看。"));
  try {
    if (paginated || (!split && (ext === "pdf" || new TextDecoder().decode(bytes.subarray(0, 5)) === "%PDF-"))) {
      const { documentReader } = await import("./document-reader.js");
      if (signal.aborted) return;
      // PDF.js transfers the buffer to its worker. Keep the original separate for downloading.
      await documentReader(paginated ? bytes.slice(0, split) : bytes, body, tools, signal);
    } else if (split || /^(txt|csv|tsv|md|log|py|cpp|c|h|hpp|java|js|ts|json|css|sql|r|sh|tex|v|go|rs|s|xml|html|yaml|yml)$/.test(ext)) {
      const text = new TextDecoder().decode(bytes.subarray(0, split || 500000));
      const limited = response.headers.get("X-Preview-Limited") === "1" || (!split && bytes.length > 500000);
      if (split || limited) tools.append(element("span", limited ? "部分文字預覽" : "文字預覽"));
      body.replaceChildren(element("pre", text));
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
    if (!signal.aborted) { tools.replaceChildren(); unsupported(); }
  }
}

async function openPreview(source) {
  const entry = source.closest(".reading-entry");
  const list = entry?.parentElement;
  const assignment = Number(source.closest("[data-reading-assignment]")?.dataset.readingAssignment);
  const controller = new AbortController();
  const { signal } = controller;
  const dialog = element("dialog", "", "file-viewer");
  const bar = element("header");
  const heading = element("strong", source.querySelector(".resource-copy strong")?.textContent || source.title || source.textContent.trim() || "檔案預覽");
  const tools = element("div", "", "viewer-tools");
  const download = element("a", "下載原檔");
  const close = element("button", "×");
  const body = element("div", "", "viewer-body");
  dialog.setAttribute("aria-label", "檔案預覽");
  close.type = "button";
  close.setAttribute("aria-label", "關閉預覽");
  close.onclick = () => dialog.close();
  download.hidden = true;
  download.setAttribute("aria-label", "下載原檔");
  download.title = "下載原檔";
  const standalone = source.id === "windowFile";
  const popout = element("button", "", "viewer-open");
  const symbol = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  symbol.setAttribute("viewBox", "0 0 24 24");
  symbol.setAttribute("aria-hidden", "true");
  const path = document.createElementNS(symbol.namespaceURI, "path");
  path.setAttribute("d", "M13 4H4v16h16v-9M11 13l9-9m-5 0h5v5");
  symbol.append(path);
  popout.append(symbol);
  popout.type = "button";
  popout.title = "在新視窗開啟";
  popout.setAttribute("aria-label", popout.title);
  popout.onclick = () => {
    // POST keeps the private ticket out of URLs, referrers and browser history links.
    const form = element("form");
    form.method = "post";
    form.action = "/courses/files/viewer";
    form.target = "_blank";
    form.rel = "noopener";
    const ticket = element("input");
    ticket.type = "hidden";
    ticket.name = "ticket";
    ticket.value = source.dataset.filePreview;
    form.append(ticket);
    document.body.append(form);
    form.submit();
    form.remove();
  };
  bar.append(heading, tools);
  if (!standalone) bar.append(popout);
  else close.onclick = () => { dialog.close(); window.close(); };
  bar.append(download, close);
  const loading = element("p", "正在開啟檔案…");
  loading.setAttribute("role", "status");
  body.append(loading);
  dialog.append(bar, body);
  document.body.append(dialog);
  dialog.addEventListener("close", () => {
    controller.abort();
    dialog.remove();
    if (source.isConnected) source.focus({ preventScroll: true });
    else if (list?.isConnected) {
      // A successful open can move this row to the top while the dialog is open.
      const row = [...list.children].find(el => el.dataset.reading === entry.dataset.reading);
      (row?.querySelector(".reading-open") || list.querySelector("a, button"))?.focus({preventScroll:true});
    }
  }, { once: true });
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
      await showFile(response, body, tools, download, heading, signal, assignment);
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

const standaloneFile = document.getElementById("windowFile");
if (standaloneFile) openPreview(standaloneFile);

// Never load remote tracking images from message HTML. Use only signed E3 attachments.
class MessagePhoto extends HTMLElement {
  connectedCallback() {
    if (this.querySelector("img")) return;
    const observer = this.observer = new IntersectionObserver(entries => {
      if (observer !== this.observer || !entries.some(entry => entry.isIntersecting)) return;
      observer.disconnect();
      this.loadPhoto();
    }, { rootMargin:"240px" });
    observer.observe(this);
  }

  disconnectedCallback() {
    this.observer?.disconnect();
    this.observer = null;
    this.request?.abort();
  }

  async loadPhoto() {
    const button = this.querySelector("button");
    const hint = button.querySelector("small");
    const img = new Image();
    img.alt = button.title;
    const controller = this.request = new AbortController();
    let src;
    try {
      const response = await fetch("/api/course-files/preview", {
        method:"POST", cache:"no-store", redirect:"error", signal:controller.signal,
        headers:{"Content-Type":"application/json"},
        body:JSON.stringify({ticket:button.dataset.filePreview}),
      });
      if (!response.ok) throw Error();
      const ext = decodeURIComponent(response.headers.get("X-File-Name") || "").split(".").pop().toLowerCase();
      if (!/^(png|jpe?g|webp|gif|bmp|avif)$/.test(ext)) throw Error();
      const file = await response.blob();
      src = URL.createObjectURL(file.slice(0,file.size,"image/" + (ext === "jpg" ? "jpeg" : ext)));
      img.src = src;
      await img.decode();
      if (controller.signal.aborted) return;
      button.prepend(img);
      hint.textContent = "放大檢視 ↗";
    } catch {
      if (!controller.signal.aborted) hint.textContent = "未能顯示 · 點此開啟";
    } finally {
      if (src) URL.revokeObjectURL(src);
    }
  }
}
customElements.define("e3-photo", MessagePhoto);
