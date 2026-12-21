// Loaded only for paginated documents. Keep the full document on this origin.
const paths = {
  pages: "M4 3h16v18H4zM10 3v18M6 7h2M6 11h2M6 15h2",
  previous: "m6 15 6-6 6 6", next: "m6 9 6 6 6-6",
  minus: "M5 12h14", plus: "M5 12h14M12 5v14",
  fit: "M5 3h14v18H5zM10 8l2-2 2 2m-4 8 2 2 2-2",
  width: "M3 5v14m18-14v14M6 12h12m-9-3-3 3 3 3m6-6 3 3-3 3",
  rotate: "M4 10a8 8 0 1 1 2 8M4 4v6h6M9 13l4-4 3 3-4 4z",
  print: "M6 8V3h12v5M6 17H3V8h18v9h-3M6 14h12v7H6zM17 11h1",
  download: "M12 3v12m-5-5 5 5 5-5M4 16v4h16v-4",
};

function make(tag, cls, text = "") {
  const el = document.createElement(tag);
  el.className = cls;
  el.textContent = text;
  return el;
}

function glyph(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  const path = document.createElementNS(svg.namespaceURI, "path");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("aria-hidden", "true");
  path.setAttribute("d", paths[name]);
  svg.append(path);
  return svg;
}

function button(name, title, action) {
  const el = make("button", "reader-" + name);
  el.type = "button";
  el.title = title;
  el.setAttribute("aria-label", title);
  el.append(glyph(name));
  el.onclick = action;
  return el;
}

function field(label, commit) {
  const input = make("input", "reader-field");
  input.type = "text";
  input.inputMode = "numeric";
  input.autocomplete = "off";
  input.maxLength = 6;
  input.setAttribute("aria-label", label);
  input.onfocus = () => input.select();
  input.onkeydown = event => {
    if (event.key === "Enter") input.blur();
  };
  input.onblur = () => commit(input.value.trim());
  return input;
}

const clamp = (value, min, max) => Math.min(max, Math.max(min, value));

export async function documentReader(bytes, body, tools, signal) {
  const base = "/line/pdf/";
  const pdf = await import(base + "pdf.min.mjs");
  if (signal.aborted) return;
  pdf.GlobalWorkerOptions.workerSrc = base + "pdf.worker.min.mjs";
  const load = pdf.getDocument({ data: bytes, isEvalSupported: false, useWasm: false, maxImageSize: 16000000,
    cMapUrl: base + "cmaps/", cMapPacked: true, standardFontDataUrl: base + "standard_fonts/" });
  signal.addEventListener("abort", () => load.destroy().catch(() => {}), { once: true });
  const file = await load.promise;
  const first = await file.getPage(1);
  if (signal.aborted) return;
  const total = file.numPages;
  if (!total || total > 5000) throw Error("Page limit");
  const dialog = body.closest("dialog");
  const bar = tools.parentElement;
  const content = make("div", "reader-content");
  const rail = make("nav", "reader-rail");
  rail.setAttribute("aria-label", "頁面縮圖");
  rail.hidden = true;
  const stack = make("div", "reader-stack");
  const compact = matchMedia("(max-width: 760px)");
  let current = 1, rotation = 0, mode = "width", scale = 1, frame = 0;
  const natural = 96 / 72;
  const pages = [];
  const jump = index => {
    const page = pages[clamp(index, 1, total) - 1];
    if (!page) return;
    body.scrollTop = page.el.offsetTop - stack.offsetTop;
    setCurrent(page.index);
    body.focus({ preventScroll: true });
  };
  const side = button("pages", "頁面縮圖", () => {
    rail.hidden = !rail.hidden;
    side.setAttribute("aria-expanded", String(!rail.hidden));
    if (!rail.hidden) showThumb();
  });
  side.setAttribute("aria-expanded", "false");
  const prev = button("previous", "上一頁", () => jump(current - 1));
  const next = button("next", "下一頁", () => jump(current + 1));
  const number = field("頁碼", value => {
    if (/^\d+$/.test(value)) jump(+value);
    number.value = String(current);
  });
  number.style.width = Math.max(3, String(total).length + 1) + "ch";
  const percent = field("縮放比例", value => {
    if (/^\d+%?$/.test(value)) zoom(parseInt(value, 10) / 100);
    percent.value = percentage();
  });
  const percentage = () => Math.round(scale / natural * 100) + "%";
  const out = button("minus", "縮小", () => zoom(scale / natural / 1.25));
  const plus = button("plus", "放大", () => zoom(scale / natural * 1.25));
  const fit = button("fit", "符合整頁", () => {
    mode = mode === "page" ? "width" : "page";
    resize();
    jump(current);
  });
  const rotate = button("rotate", "順時針旋轉", () => {
    rotation = (rotation + 90) % 360;
    resize();
    jump(current);
  });
  const print = button("print", "列印", () => printDocument(file, rotation, dialog, print, signal));
  dialog.classList.add("document-reader");
  bar.prepend(side);
  bar.querySelector("a").replaceChildren(glyph("download"));
  tools.append(prev, number, make("span", "reader-total", "/ " + total), next, make("i", "divider"),
    out, percent, plus, make("i", "divider"), fit, rotate);
  bar.insertBefore(print, bar.querySelector("a"));
  body.replaceWith(content);
  content.append(rail, body);
  body.tabIndex = 0;
  body.setAttribute("aria-label", "文件頁面");
  body.replaceChildren(stack);

  function showThumb() {
    const el = pages[current - 1].thumb;
    if (el.offsetTop < rail.scrollTop || el.offsetTop + el.offsetHeight > rail.scrollTop + rail.clientHeight)
      rail.scrollTop = el.offsetTop - (rail.clientHeight - el.offsetHeight) / 2;
  }
  function setCurrent(index) {
    pages[current - 1].thumb.removeAttribute("aria-current");
    current = index;
    pages[current - 1].thumb.setAttribute("aria-current", "page");
    if (!rail.hidden) showThumb();
    if (document.activeElement !== number) number.value = String(current);
    prev.disabled = current === 1;
    next.disabled = current === total;
  }
  // Binary search avoids measuring every page on each scroll.
  function track() {
    frame = 0;
    const y = body.scrollTop + Math.min(40, body.clientHeight * .15);
    let lo = 0, hi = total;
    while (lo + 1 < hi) {
      const mid = (lo + hi) >> 1;
      if (pages[mid].el.offsetTop <= y) lo = mid;
      else hi = mid;
    }
    if (body.scrollTop && body.scrollTop + body.clientHeight >= body.scrollHeight - 1) lo = total - 1;
    if (lo + 1 !== current) setCurrent(lo + 1);
  }
  body.onscroll = () => { if (!frame) frame = requestAnimationFrame(track); };
  dialog.addEventListener("keydown", event => {
    if (event.target.tagName === "INPUT" || event.ctrlKey || event.metaKey || event.altKey) return;
    const target = { ArrowRight: current + 1, ArrowLeft: current - 1, PageDown: current + 1,
      PageUp: current - 1, Home: 1, End: total }[event.key];
    if (typeof target === "number") { event.preventDefault(); jump(target); }
    else if (event.key === "+" || event.key === "=") plus.click();
    else if (event.key === "-") out.click();
  }, { signal });

  const measure = page => page.getViewport({ scale: 1 });
  function dimensions(item) {
    const { width, height } = item.size;
    return rotation % 180 ? [height, width] : [width, height];
  }
  function layout(item) {
    const [w, h] = dimensions(item);
    item.el.style.width = Math.round(w * scale) + "px";
    item.el.style.height = Math.round(h * scale) + "px";
    item.small.style.aspectRatio = w + " / " + h;
  }
  function zoom(ratio) {
    mode = "manual";
    scale = clamp(ratio, .1, 5) * natural;
    resize();
  }

  const visible = new Set(), queue = new Set();
  let active = 0;
  function release(tile) {
    queue.delete(tile);
    tile.revision++;
    tile.render?.cancel();
    tile.text?.cancel();
    tile.el.replaceChildren();
  }
  function pump() {
    while (!signal.aborted && active < 2 && queue.size) {
      const tile = queue.values().next().value;
      queue.delete(tile);
      active++;
      draw(tile).finally(() => { active--; pump(); });
    }
  }
  async function draw(tile) {
    const id = tile.revision;
    const { item, el, miniature } = tile;
    const stale = () => signal.aborted || id !== tile.revision;
    let page;
    try {
      page = await file.getPage(item.index);
      if (stale()) return;
      if (!item.measured) {
        item.size = measure(page);
        item.measured = true;
        layout(item);
      }
      const [w, h] = dimensions(item);
      const cssScale = miniature ? 116 / w : scale;
      const raster = Math.min(cssScale * Math.max(1.5, devicePixelRatio),
        Math.sqrt((miniature ? 50000 : 4800000) / (w * h)), 8192 / Math.max(w, h));
      const angle = (page.rotate + rotation) % 360;
      const viewport = page.getViewport({ scale: raster, rotation: angle });
      const canvas = make("canvas", "");
      canvas.width = Math.ceil(viewport.width);
      canvas.height = Math.ceil(viewport.height);
      canvas.setAttribute("aria-label", "第 " + item.index + " 頁");
      tile.render = page.render({ canvas, canvasContext: canvas.getContext("2d"), viewport });
      await tile.render.promise;
      if (stale()) return;
      el.replaceChildren(canvas);
      if (miniature) return;
      const layer = make("div", "reader-text");
      layer.style.setProperty("--total-scale-factor", String(cssScale * page.userUnit));
      layer.style.setProperty("--scale-round-x", "1px");
      layer.style.setProperty("--scale-round-y", "1px");
      el.append(layer);
      tile.text = new pdf.TextLayer({ container: layer, viewport: page.getViewport({ scale: cssScale, rotation: angle }),
        textContentSource: page.streamTextContent() });
      await tile.text.render();
    } catch {
      if (!stale() && !el.querySelector("canvas")) {
        el.replaceChildren(make("p", "", miniature ? "—" : "第 " + item.index + " 頁無法顯示，可下載原檔查看。"));
      }
    } finally {
      if (!stale()) tile.render = tile.text = null;
      page?.cleanup();
    }
  }

  function observe(root) {
    return new IntersectionObserver(entries => {
      if (signal.aborted) return;
      for (const entry of entries) {
        const tile = entry.target.tile;
        if (entry.isIntersecting) {
          visible.add(tile);
          queue.add(tile);
        } else if (visible.delete(tile)) release(tile);
      }
      pump();
    }, { root, rootMargin: "360px 0px" });
  }
  const pageObserver = observe(body), thumbObserver = observe(rail);
  const initial = measure(first);
  for (let index = 1; index <= total; index++) {
    const el = make("section", "reader-page");
    const thumb = make("button", "reader-thumb");
    thumb.type = "button";
    thumb.setAttribute("aria-label", "前往第 " + index + " 頁");
    thumb.onclick = () => {
      if (compact.matches) side.click();
      jump(index);
    };
    const small = make("span", "reader-small");
    thumb.append(small, String(index));
    stack.append(el);
    rail.append(thumb);
    const item = { index, el, thumb, small, size: initial };
    el.tile = { item, el, revision: 0 };
    small.tile = { item, el: small, revision: 0, miniature: true };
    pages.push(item);
    pageObserver.observe(el);
    thumbObserver.observe(small);
  }
  function resize() {
    if (signal.aborted || !body.clientWidth) return;
    const anchor = pages[current - 1].el;
    const fraction = (body.scrollTop - anchor.offsetTop) / (anchor.offsetHeight || 1);
    const x = (body.scrollLeft + body.clientWidth / 2) / body.scrollWidth;
    const [w, h] = dimensions(pages[0]);
    if (mode !== "manual") {
      scale = Math.min((body.clientWidth - 20) / w, mode === "width" ? Infinity : (body.clientHeight - 20) / h);
    }
    for (const item of pages) layout(item);
    body.scrollTop = anchor.offsetTop + fraction * anchor.offsetHeight;
    body.scrollLeft = body.scrollWidth * x - body.clientWidth / 2;
    percent.value = percentage();
    out.disabled = scale <= .1 * natural;
    plus.disabled = scale >= 5 * natural;
    fit.replaceChildren(glyph(mode === "page" ? "width" : "fit"));
    fit.title = mode === "page" ? "符合頁寬" : "符合整頁";
    fit.setAttribute("aria-label", fit.title);
    for (const tile of visible) { release(tile); queue.add(tile); }
    pump();
  }
  resize();
  setCurrent(1);
  let lastWidth = body.clientWidth, lastHeight = body.clientHeight;
  const watcher = new ResizeObserver(() => {
    if (body.clientWidth === lastWidth && body.clientHeight === lastHeight) return;
    lastWidth = body.clientWidth;
    lastHeight = body.clientHeight;
    resize();
  });
  watcher.observe(body);
  signal.addEventListener("abort", () => {
    cancelAnimationFrame(frame);
    watcher.disconnect();
    pageObserver.disconnect();
    thumbObserver.disconnect();
    for (const tile of visible) release(tile);
    queue.clear();
  }, { once: true });
  body.focus({ preventScroll: true });
}

// Print from the rendered pages, without embedding untrusted PDF objects.
async function printDocument(file, rotation, dialog, button, signal) {
  const progress = make("div", "reader-progress");
  progress.setAttribute("role", "status");
  const printout = make("div", "reader-print");
  button.disabled = true;
  dialog.append(progress);
  try {
    if (file.numPages > 120) throw Error("Print limit");
    for (let n = 1; n <= file.numPages; n++) {
      if (signal.aborted) return;
      progress.textContent = "準備列印 " + n + " / " + file.numPages;
      const page = await file.getPage(n);
      if (signal.aborted) return;
      const { width, height } = page.getViewport({ scale: 1 });
      const scale = Math.min(Math.sqrt(1800000 / (width * height)), 2400 / Math.max(width, height));
      const viewport = page.getViewport({ scale, rotation: (rotation + page.rotate) % 360 });
      const canvas = make("canvas", "");
      canvas.width = Math.ceil(viewport.width);
      canvas.height = Math.ceil(viewport.height);
      await page.render({ canvas, canvasContext: canvas.getContext("2d"), viewport }).promise;
      page.cleanup();
      const image = new Image();
      image.src = canvas.toDataURL("image/jpeg", .95);
      canvas.width = canvas.height = 0;
      await image.decode();
      printout.append(image);
    }
    if (signal.aborted) return;
    document.body.append(printout);
    window.print();
  } catch {
    progress.textContent = "無法在此列印整份文件，請下載原檔後列印。";
    await new Promise(resolve => setTimeout(resolve, 3500));
  } finally {
    button.disabled = false;
    printout.remove();
    progress.remove();
  }
}
