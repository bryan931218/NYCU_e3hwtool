import { button, node } from "./student-desk.js";

const tiles = {
  banner: ["今日摘要", 6],
  agenda: ["作業與考試", 4],
  today: ["今日課表", 2],
  courses: ["我的課程", 2],
  messages: ["公告與信件", 4],
  exams: ["近期考試", 3, "考試日期與測驗截止"],
  progress: ["學期進度", 3, "各課作業完成比例"],
  scores: ["作業成績", 3, "已評分作業與評語"],
  links: ["常用連結", 3, "自訂共筆或課程網址"],
};
const widths = new Map([[2, "1/3 寬"], [3, "半寬"], [4, "2/3 寬"], [6, "全寬"]]);

// Upgrade only the original unmodified template. Keep custom sizes and order.
export function isStandardLayout(items, messageSpan = tiles.messages[1]) {
  const order = Object.keys(tiles);
  if (items.some(t => tiles[t.id][2] && !t.off)) return false;
  const basic = items.filter(t => !tiles[t.id][2]);
  return basic.every(({ id, span, off }, i) => !off && (i === 0 || order.indexOf(basic[i - 1].id) < order.indexOf(id))
    && span === (id === "messages" ? messageSpan : tiles[id][1]));
}

// Preserve saved order, discard unknown widgets and append any newly introduced ones.
export function readLayout(ids, saved) {
  const available = new Set(ids.filter(id => Object.hasOwn(tiles, id)));
  const result = [];
  for (const item of Array.isArray(saved) ? saved : []) {
    if (!available.delete(item?.id)) continue;
    result.push({ id: item.id, span: widths.has(item.span) ? item.span : tiles[item.id][1], off: item.off === true });
  }
  for (const id of available) result.push({ id, span: tiles[id][1], off: !!tiles[id][2] });
  return result.some(t => !t.off) ? result : result.map(t => ({ ...t, off: !!tiles[t.id][2] }));
}

export function initLayout(ctx, root) {
  const grid = root.querySelector(".desk-grid");
  const elements = new Map(Array.from(grid.children, el => [el.dataset.tile, el]));
  const ids = [...elements.keys()];
  const editor = root.querySelector("#layoutEditor");
  const key = "e3:home:" + ctx.config.onboardingKey;
  const nav = root.querySelector(".desk-mobile-nav");
  const anchors = new Map(Array.from(nav.children, a => [root.querySelector(a.hash).closest("[data-tile]").dataset.tile, a]));
  let saved;
  if (editor) {
    try { saved = JSON.parse(localStorage.getItem(key)); } catch {}
  }
  let current = readLayout(ids, saved?.tiles ?? saved);
  if (Array.isArray(saved) && isStandardLayout(current, 2)) current = readLayout(ids);
  function apply() {
    grid.classList.toggle("standard", isStandardLayout(current));
    for (const { id, span, off } of current) {
      const el = elements.get(id);
      el.classList.toggle("tile-off", off);
      el.style.setProperty("--width", span);
      grid.append(el);
      if (anchors.has(id)) {
        const link = anchors.get(id);
        link.classList.toggle("tile-off", off);
        nav.append(link);
      }
    }
  }
  apply();
  // Pack variable-height cards without stretching short widgets to match the longest list.
  if ("ResizeObserver" in window) {
    const resize = new ResizeObserver(entries => {
      for (const { target, borderBoxSize } of entries) {
        const height = borderBoxSize?.[0]?.blockSize || target.offsetHeight;
        if (height) target.style.setProperty("--rows", Math.ceil((height + 18) / 4));
      }
    });
    for (const element of elements.values()) resize.observe(element);
    grid.classList.add("packed");
  }
  if (!editor) return;

  const list = editor.querySelector("#layoutList");
  const preview = editor.querySelector("#layoutPreview");
  const error = editor.querySelector("[role=alert]");
  const save = editor.querySelector("#layoutSave");
  let draft, drag;
  function showPreview() {
    const visible = draft.filter(t => !t.off);
    preview.classList.toggle("standard", isStandardLayout(draft));
    preview.replaceChildren(...visible.map(({ id, span }) => {
      const block = node("span", tiles[id][0]);
      block.style.setProperty("--width", span);
      block.dataset.item = id;
      if (id === "agenda" || id === "courses") block.style.gridRow = "span 2";
      return block;
    }));
    save.disabled = !visible.length;
    error.hidden = !save.disabled;
    error.textContent = "請至少保留一個區塊。";
  }
  function move(from, to, focus) {
    if (from === to || to < 0 || to >= draft.length) return;
    draft.splice(to, 0, ...draft.splice(from, 1));
    draw();
    const row = list.children[to];
    (row.querySelector(focus + ":enabled") || row.querySelector("input")).focus({ preventScroll: true });
  }
  function draw() {
    list.replaceChildren(...draft.map((tile, i) => {
      const name = tiles[tile.id][0];
      const row = node("div");
      row.dataset.item = tile.id;
      const grip = node("span", "⠿", "layout-grip");
      grip.setAttribute("aria-hidden", "true");
      const visible = node("input");
      visible.type = "checkbox";
      visible.checked = !tile.off;
      const label = node("label");
      const caption = node("span", name);
      if (tiles[tile.id][2]) caption.append(node("small", tiles[tile.id][2]));
      label.append(visible, caption);
      const width = node("select");
      width.setAttribute("aria-label", name + "寬度");
      for (const [value, title] of widths) width.add(new Option(title, value, false, value === tile.span));
      width.disabled = tile.off;
      width.onchange = () => { tile.span = Number(width.value); showPreview(); };
      visible.onchange = () => { width.disabled = tile.off = !visible.checked; showPreview(); };
      row.append(grip, label, width);
      for (const [delta, icon, dir, cls] of [[-1, "↑", "上移", "up"], [1, "↓", "下移", "down"]]) {
        const arrow = button(icon, () => move(i, i + delta, "." + cls), cls);
        arrow.disabled = !draft[i + delta];
        arrow.setAttribute("aria-label", dir + name);
        row.append(arrow);
      }
      return row;
    }));
    showPreview();
  }

  // Pointer capture allows both touch and mouse drags without blocking scroll outside the grip.
  for (const area of [list, preview]) {
    area.addEventListener("pointerdown", event => {
      if (event.button !== 0 || drag || event.target.closest("button,label,select,input")) return;
      const origin = event.target.closest("[data-item]");
      if (!origin) return;
      area.setPointerCapture(event.pointerId);
      origin.classList.add("moving");
      drag = { origin, pointer: event.pointerId };
    });
    area.addEventListener("pointermove", event => {
      if (drag?.pointer !== event.pointerId) return;
      const target = document.elementFromPoint(event.clientX, event.clientY)?.closest("[data-item]");
      drag.target?.classList.remove("landing");
      drag.target = target !== drag.origin && area.contains(target) ? target : null;
      drag.target?.classList.add("landing");
    });
    area.addEventListener("lostpointercapture", event => {
      if (drag?.pointer !== event.pointerId) return;
      drag.origin.classList.remove("moving");
      drag.target?.classList.remove("landing");
      drag = null;
    });
    area.addEventListener("pointerup", event => {
      if (drag?.pointer !== event.pointerId || !drag.target) return;
      const index = el => draft.findIndex(t => t.id === el.dataset.item);
      move(index(drag.origin), index(drag.target), "input");
    });
  }
  document.getElementById("arrangeHome").onclick = () => {
    draft = current.map(item => ({ ...item }));
    draw();
    editor.showModal();
    editor.scrollTop = 0;
  };
  for (const close of editor.querySelectorAll("[data-layout-close]")) close.onclick = () => editor.close();
  editor.querySelector("#layoutReset").onclick = () => { draft = readLayout(ids); draw(); };
  save.onclick = () => {
    try { localStorage.setItem(key, JSON.stringify({ tiles: draft })); }
    catch {
      error.hidden = false;
      error.textContent = "瀏覽器無法儲存版面，請確認允許本機儲存。";
      return;
    }
    current = draft;
    apply();
    ctx.syncOverview?.();
    editor.close();
  };
}
