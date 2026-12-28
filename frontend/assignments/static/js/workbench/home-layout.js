import { button, node } from "./student-desk.js";

const tiles = {
  banner: ["今日摘要", 6],
  agenda: ["作業與考試", 4],
  today: ["今日課表", 2],
  messages: ["課程訊息", 4],
  courses: ["我的課程", 2],
  recent: ["近期存取", 3, "接著看上次開啟的教材與附件"],
  saved: ["我的收藏", 3, "收好各門課常用的教材與附件"],
  exams: ["近期考試", 3, "考試日期與測驗截止"],
  deadlines: ["到期日", 3, "依日期查看待交作業與代辦"],
  scores: ["作業成績", 3, "已評分作業與評語"],
  month: ["迷你日曆", 3, "點選日期查看作業、考試與測驗"],
};
const widths = new Map([[2, "1/3 寬"], [3, "半寬"], [4, "2/3 寬"], [6, "全寬"]]);

// Upgrade only the original unmodified template. Keep custom sizes and order.
export function isStandardLayout(items, messageSpan = tiles.messages[1]) {
  const order = ["banner","agenda","today","courses","messages"];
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

// Decide the columns once per edit. Semester data only affects vertical offsets.
export function planLayout(items, fill = true) {
  const rows = [];
  for (const { id, span, off } of items) {
    if (off) continue;
    let row = rows.at(-1);
    if (!row || row.remaining < span) {
      row = { remaining: 6, cells: [] };
      rows.push(row);
    }
    row.cells.push({ id, span, row: rows.length });
    row.remaining -= span;
  }
  return rows.flatMap(({ cells, remaining }) => {
    if (fill && remaining) {
      // At most two cards can share an incomplete row (2+2 or 2+3).
      for (const cell of cells) cell.span = 6 / cells.length;
    }
    let col = 1;
    for (const cell of cells) {
      cell.col = col;
      col += cell.span;
    }
    return cells;
  });
}

// Only join consecutive slots with identical edges. A different width or
// a full-width card ends the column. Native flow owns all vertical sizing.
export function layoutColumns(plan, compact) {
  const columns = [];
  const tails = new Map();
  for (const cell of plan) {
    let column = tails.get(cell.col);
    if (!compact || !column || column.span !== cell.span || column.row + column.ids.length !== cell.row) {
      column = { col:cell.col, span:cell.span, row:cell.row, ids:[] };
      columns.push(column);
      tails.set(cell.col,column);
    }
    column.ids.push(cell.id);
  }
  return columns;
}

function position(el, cell) {
  el.style.setProperty("--col", cell.col);
  el.style.setProperty("--width", cell.span);
  el.style.setProperty("--row", cell.row);
}

export function initLayout(ctx, root) {
  const grid = root.querySelector(".desk-grid");
  const elements = new Map(Array.from(grid.children, el => [el.dataset.tile, el]));
  const ids = Object.keys(tiles).filter(id => elements.has(id));
  const editor = root.querySelector("#layoutEditor");
  const key = "e3:home:" + ctx.config.onboardingKey;
  const nav = root.querySelector(".desk-mobile-nav");
  const anchors = new Map(Array.from(nav.children, a => [root.querySelector(a.hash).closest("[data-tile]").dataset.tile, a]));
  let saved;
  if (editor) {
    try { saved = JSON.parse((globalThis.e3Preferences || localStorage).getItem(key)); } catch {}
  }
  let current = readLayout(ids, saved?.tiles ?? saved);
  if (Array.isArray(saved) && isStandardLayout(current, 2)) current = readLayout(ids);
  let fill = saved?.fill !== false;
  // Legacy auto-fill only expresses a width preference. Never let a later
  // row (for example a deadline below a short course list) jump the queue.
  let compact = saved?.compact === true;
  function apply() {
    const plan = planLayout(current, fill);
    const fragment = document.createDocumentFragment();
    for (const [index,{id,off}] of current.entries()) {
      const el = elements.get(id);
      el.classList.toggle("tile-off", off);
      el.style.setProperty("--sequence",index);
      if (off) fragment.append(el);
      if (anchors.has(id)) {
        const link = anchors.get(id);
        link.classList.toggle("tile-off",off);
        nav.append(link);
      }
    }
    for (const column of layoutColumns(plan, compact)) {
      const lane = node("div","","home-lane");
      position(lane,column);
      if (!compact && column.span !== 6) lane.classList.add("row-aligned");
      lane.style.setProperty("--depth",column.ids.length);
      for (const id of column.ids) lane.append(elements.get(id));
      fragment.append(lane);
    }
    grid.replaceChildren(fragment);
  }
  apply();
  if (!editor) return;

  const list = editor.querySelector("#layoutList");
  const preview = editor.querySelector("#layoutPreview");
  const error = editor.querySelector("[role=alert]");
  const save = editor.querySelector("#layoutSave");
  const autoFill = editor.querySelector("#layoutFill");
  const tight = editor.querySelector("#layoutCompact");
  const hint = editor.querySelector("#layoutHint");
  let draft, drag;
  function showPreview() {
    const visible = planLayout(draft, autoFill.checked);
    preview.replaceChildren(...visible.map(cell => {
      const block = node("span", tiles[cell.id][0]);
      position(block, cell);
      block.dataset.item = cell.id;
      return block;
    }));
    const adjusted = visible.filter(cell => draft.find(t => t.id === cell.id).span !== cell.span);
    const changes = adjusted.map(cell => tiles[cell.id][0]).join("、");
    const flow = tight.checked ? "同欄卡片會往上靠齊，可能高於同列其他卡片。" : "同列卡片上下對齊，按預覽順序顯示。";
    hint.textContent = changes ? "已加寬「" + changes + "」。" + flow : flow;
    save.disabled = !visible.length;
    error.hidden = !save.disabled;
    error.textContent = "請至少保留一個區塊。";
  }
  tight.onchange = autoFill.onchange = showPreview;
  function move(from, to, focus) {
    if (from === to || to < 0 || to >= draft.length) return;
    draft.splice(to, 0, ...draft.splice(from, 1));
    draw();
    const row = list.children[to];
    row.scrollIntoView({block:"nearest"});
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
      const art = elements.get(tile.id).querySelector(".tile-art");
      label.append(visible);
      if (art) label.append(art.cloneNode(true));
      label.append(caption);
      const width = node("select");
      width.setAttribute("aria-label", name + "寬度");
      for (const [value, title] of widths) width.add(new Option(title, value, false, value === tile.span));
      width.disabled = tile.off;
      width.onchange = () => { tile.span = Number(width.value); showPreview(); };
      visible.onchange = () => {
        tile.off = !visible.checked;
        draw();
        list.children[i].querySelector("input").focus({ preventScroll: true });
      };
      row.append(grip, label, width);
      for (const [delta, icon, dir, cls] of [[-1, "↑", "上移", "up"], [1, "↓", "下移", "down"]]) {
        let target = i + delta;
        while (!tile.off && draft[target]?.off) target += delta;
        const arrow = button(icon, () => move(i, target, "." + cls), cls);
        arrow.disabled = !draft[target];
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
      const from = index(drag.origin), to = index(drag.target);
      if (area === preview) {
        // Move content between the two exact slots shown in the preview.
        [draft[from].id, draft[to].id] = [draft[to].id, draft[from].id];
        draw();
      } else {
        move(from, to, "input");
      }
    });
  }
  document.getElementById("arrangeHome").onclick = () => {
    autoFill.checked = fill;
    tight.checked = compact;
    draft = current.map(item => ({ ...item }));
    draw();
    editor.showModal();
    editor.scrollTop = 0;
    editor.querySelector(".layout-body").scrollTop = 0;
    list.scrollTop = 0;
    editor.querySelector(".layout-options").scrollTop = 0;
  };
  editor.addEventListener("backdrop-dismiss", event => {
    if ((tight.checked !== compact || autoFill.checked !== fill || JSON.stringify(draft) !== JSON.stringify(current)) &&
        !window.confirm("要放棄未儲存的版面調整嗎？")) event.preventDefault();
  });
  for (const close of editor.querySelectorAll("[data-layout-close]")) close.onclick = () => editor.close();
  editor.querySelector("#layoutDates")?.addEventListener("click", () => {
    const order = ["banner", "deadlines", "month", "messages", "today", "courses", "agenda"];
    draft = readLayout(ids, order.map(id => ({ id, span: tiles[id][1] })));
    tight.checked = false;
    autoFill.checked = true;
    draw();
  });
  editor.querySelector("#layoutReset").onclick = () => { draft = readLayout(ids); tight.checked = false; autoFill.checked = true; draw(); };
  save.onclick = () => {
    try { (globalThis.e3Preferences || localStorage).setItem(key, JSON.stringify({ tiles: draft, fill: autoFill.checked, compact: tight.checked })); }
    catch {
      error.hidden = false;
      error.textContent = "無法儲存版面，請稍後再試。";
      return;
    }
    current = draft;
    fill = autoFill.checked;
    compact = tight.checked;
    apply();
    ctx.syncOverview?.();
    editor.close();
  };
}
