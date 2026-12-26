import { button, node } from "./student-desk.js";

const tiles = {
  banner: ["今日摘要", 6],
  agenda: ["作業與考試", 4],
  today: ["今日課表", 2],
  courses: ["我的課程", 2],
  messages: ["公告與信件", 4],
  exams: ["近期考試", 3, "考試日期與測驗截止"],
  deadlines: ["到期日", 3, "依日期查看待交作業與代辦"],
  scores: ["作業成績", 3, "已評分作業與評語"],
  month: ["迷你日曆", 3, "點選日期查看作業、考試與測驗"],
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
  return rows.flatMap(({ cells, remaining }, index) => {
    if (fill && remaining) {
      // At most two cards can share an incomplete row (2+2 or 2+3).
      for (const cell of cells) cell.span = 6 / cells.length;
    }
    const previous = rows[index - 1]?.cells;
    let col = 1;
    for (const cell of cells) {
      // Keep complementary widths in the same lanes, even if entered in reverse.
      const match = fill && cells.length === 2 && cell.span !== 3 &&
        previous?.find(other => other.span === cell.span);
      cell.col = match ? match.col : col;
      col += cell.span;
    }
    return cells;
  });
}

// One cursor per grid column. A wide tile must clear every column it covers.
export function stackLayout(plan, heights, gap) {
  const ends = Array(6).fill(0);
  return plan.map(({ col, span }, i) => {
    const start = Math.max(...ends.slice(col - 1, col - 1 + span));
    const height = Math.ceil(heights[i]);
    if (height) ends.fill(start + height + gap, col - 1, col - 1 + span);
    return { start, height };
  });
}

// Extra courses may consume slack, but must never push another card down.
export function fitCourses(plan, heights, gap, index, extras) {
  if (!extras.length) return 0;
  const stack = stackLayout(plan, heights, gap);
  const { col, span } = plan[index];
  const next = plan.findIndex((cell, i) => i > index && cell.col < col + span && col < cell.col + cell.span);
  const end = next < 0 ? Math.max(...stack.map(t => t.start + t.height)) : stack[next].start - gap;
  let space = end - stack[index].start - heights[index];
  for (let i = 0; i < extras.length; i++) {
    space -= extras[i];
    if (space < 0) return i;
  }
  return extras.length;
}

function position(el, cell) {
  el.style.setProperty("--col", cell.col);
  el.style.setProperty("--width", cell.span);
  el.style.setProperty("--row", cell.row);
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
  let fill = saved?.fill !== false;
  let plan;
  function pack() {
    if (!grid.clientWidth || getComputedStyle(grid).getPropertyValue("--desktop").trim() !== "1") return;
    const cards = plan.map(cell => elements.get(cell.id));
    const heights = cards.map(el => el.getBoundingClientRect().height);
    const gap = parseFloat(getComputedStyle(grid).columnGap);
    const index = plan.findIndex(cell => cell.id === "courses");
    if (index >= 0) {
      const extra = [...cards[index].querySelectorAll(".course-spare")];
      const sizes = extra.map(row => row.getBoundingClientRect().height);
      extra.forEach((row, i) => {
        if (row.classList.contains("fits")) heights[index] -= sizes[i];
      });
      const count = fill ? fitCourses(plan, heights, gap, index, sizes) : 0;
      extra.forEach((row, i) => {
        row.classList.toggle("fits", i < count);
        if (i < count) heights[index] += sizes[i];
      });
    }
    stackLayout(plan, heights, gap).forEach(({ start, height }, i) => {
      cards[i].style.setProperty("--start", start + 1);
      cards[i].style.setProperty("--rows", Math.max(1, height));
    });
    grid.classList.add("packed");
  }
  function apply() {
    plan = planLayout(current, fill);
    grid.classList.remove("packed");
    for (const { id, off } of current) {
      const el = elements.get(id);
      el.classList.toggle("tile-off", off);
      grid.append(el);
      if (anchors.has(id)) {
        const link = anchors.get(id);
        link.classList.toggle("tile-off", off);
        nav.append(link);
      }
    }
    for (const cell of plan) position(elements.get(cell.id), cell);
  }
  // syncOverview packs after populating the cards, including after edits.
  apply();
  if ("ResizeObserver" in window) {
    ctx.packHome = pack;
    let frame;
    const resize = new ResizeObserver(() => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(pack);
    });
    for (const element of elements.values()) resize.observe(element, { box: "border-box" });
  }
  if (!editor) return;

  const list = editor.querySelector("#layoutList");
  const preview = editor.querySelector("#layoutPreview");
  const error = editor.querySelector("[role=alert]");
  const save = editor.querySelector("#layoutSave");
  const autoFill = editor.querySelector("#layoutFill");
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
    hint.textContent = !autoFill.checked ? "依指定寬度從左到右排列，未滿一列時保留空位。" :
      adjusted.length ? "已自動加寬「" + adjusted.map(cell => tiles[cell.id][0]).join("」、「") + "」。關閉可保留原寬。" :
        "相同寬度的卡片上下對齊，未滿一列時自動加寬。";
    save.disabled = !visible.length;
    error.hidden = !save.disabled;
    error.textContent = "請至少保留一個區塊。";
  }
  autoFill.onchange = showPreview;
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
    draft = current.map(item => ({ ...item }));
    draw();
    editor.showModal();
    editor.scrollTop = 0;
  };
  editor.addEventListener("backdrop-dismiss", event => {
    if ((autoFill.checked !== fill || JSON.stringify(draft) !== JSON.stringify(current)) &&
        !window.confirm("要放棄未儲存的版面調整嗎？")) event.preventDefault();
  });
  for (const close of editor.querySelectorAll("[data-layout-close]")) close.onclick = () => editor.close();
  editor.querySelector("#layoutDates")?.addEventListener("click", () => {
    const order = ["banner", "deadlines", "month", "messages", "today", "courses", "agenda"];
    draft = readLayout(ids, order.map(id => ({ id, span: tiles[id][1] })));
    autoFill.checked = true;
    draw();
  });
  editor.querySelector("#layoutReset").onclick = () => { draft = readLayout(ids); autoFill.checked = true; draw(); };
  save.onclick = () => {
    try { localStorage.setItem(key, JSON.stringify({ tiles: draft, fill: autoFill.checked })); }
    catch {
      error.hidden = false;
      error.textContent = "瀏覽器無法儲存版面，請確認允許本機儲存。";
      return;
    }
    current = draft;
    fill = autoFill.checked;
    apply();
    ctx.syncOverview?.();
    editor.close();
  };
}
