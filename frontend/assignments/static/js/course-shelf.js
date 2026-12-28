import { node, button, link } from "./workbench/student-desk.js";
import { validSlot, shortTitle } from "./workbench/week-grid.js";
import { taipeiDeadline, adjacentCalendarDay } from "./workbench/deadline-calendar.js";
import { icon } from "./course-resources.js";

const byId = id => document.getElementById(id);

export function taskGroups(tasks, now = Date.now()/1000) {
  const groups = {pending:[],late:[],done:[],ignored:[]};
  for (const item of tasks) {
    if (item.ignored) groups.ignored.push(item);
    else if (item.completed || item.grade_text) groups.done.push(item);
    else if (item.due_ts && item.due_ts <= now) groups.late.push(item);
    else groups.pending.push(item);
  }
  groups.pending.sort((a,b)=>(a.due_ts || Infinity)-(b.due_ts || Infinity));
  for (const group of [groups.late,groups.done]) group.sort((a,b)=>(b.due_ts || 0)-(a.due_ts || 0));
  return groups;
}

export function nextLabel(timestamp, now = Date.now()/1000) {
  const due = taipeiDeadline(timestamp);
  if (!due) return "無截止日期";
  const today = taipeiDeadline(now).day;
  const day = due.day === today ? "今天" : due.day === adjacentCalendarDay(today,1) ? "明天" :
    Number(due.day.slice(5,7)) + "/" + Number(due.day.slice(-2));
  return day + " " + due.time;
}

export function selectCourses(courses, filter, query, pins) {
  const normalize = text => text.normalize("NFKC").toLowerCase().replace(/\s+/g,"");
  const term = normalize(query);
  return courses.filter(c => (!term || normalize(c.code+c.title).includes(term)) &&
    (filter === "all" || (filter === "pins" ? pins.has(String(c.id)) :
      filter === "pending" ? c.groups.pending.length : c.unread)))
    .sort((a,b)=>Number(pins.has(String(b.id)))-Number(pins.has(String(a.id))));
}

// The last reading also counts towards the three places on the overview.
export function readingGroups(items, {saved,last}, overview) {
  const previous = last && items.find(item => item.ref === last);
  const others = items.filter(item => item !== previous && saved.has(item.ref));
  const room = previous ? 2 : 3;
  const pinned = overview ? others.slice(0,room) : others;
  const recent = overview && room > pinned.length ? items
    .filter(item => item !== previous && !saved.has(item.ref))
    .sort((a,b) => (b.modified || 0) - (a.modified || 0))
    .slice(0,room - pinned.length) : [];
  return {previous,pinned,recent};
}

export function courseTitle(title) {
  const name = shortTitle(title);
  const label = node("span",name,"course-label");
  if (name !== title) label.append(node("small",title.slice(name.length).trim()));
  return label;
}

export function shelfView(hub,courses,semester,visit) {
  const cards = byId("courseCards"), search = byId("findCourse");
  const filters = byId("shelfFilters").querySelectorAll("button");
  const empty = hub.querySelector(".shelf-empty");
  const key = "e3:weekly:" + hub.dataset.account + ":" + semester;
  let filter = "all", pins, slots, newsState = "loading";
  function preferences() {
    const saved = JSON.parse((globalThis.e3Preferences || localStorage).getItem(key)) || {};
    if (typeof saved !== "object" || Array.isArray(saved)) throw Error();
    return saved;
  }
  function restore() {
    let data = {};
    try { data = preferences(); } catch {}
    pins = new Set(Array.isArray(data.pins) ? data.pins : []);
    slots = Array.isArray(data.slots) ? data.slots.filter(validSlot) : [];
  }
  function pin(c) {
    const id = String(c.id);
    try {
      const saved = preferences();
      const next = new Set(Array.isArray(saved.pins) ? saved.pins : []);
      if (next.has(id)) next.delete(id); else next.add(id);
      (globalThis.e3Preferences || localStorage).setItem(key,JSON.stringify({...saved,pins:[...next]}));
      pins = next;
      draw();
      (byId("pin-"+id) || byId("shelfFilters").querySelector("[aria-pressed=true]")).focus();
    } catch {
      byId("hubAlert").textContent = "無法儲存釘選，請稍後再試。";
    }
  }
  function meetings(c) {
    return slots.filter(s=>s.course===String(c.id) && s.day>=1 && s.day<=5)
      .sort((a,b)=>a.day-b.day || a.start.localeCompare(b.start))
      .map(s=>"週"+"日一二三四五六"[s.day]+" "+s.start+"–"+s.end+(s.room ? " · "+s.room : ""));
  }

  function cardFor(c) {
    const id = String(c.id);
    const card = node("article","","course-tile");
    card.style.setProperty("--course",c.color);
    const a = link("", "/courses?" + new URLSearchParams({semester,course:id}));
    a.dataset.openCourse = id;
    a.addEventListener("click", event=>visit(event,id));
    const code = node("span", c.code || "課程 "+id, "tile-code");
    const copy = node("div","","tile-copy");
    const title = node("h2");
    title.append(courseTitle(c.title));
    copy.append(code,title);
    const tail = node("div","","tile-foot");
    const {pending,late} = c.groups;
    const next = pending[0];
    const status = node("span","","tile-status");
    if (next) {
      status.append(icon("clock"), (next.personal_due ? "個人期限 " : "") +
        (next.due_ts ? nextLabel(next.due_ts) : "無截止日期"));
      status.classList.toggle("urgent",!!next.due_ts && next.due_ts <= Date.now()/1000+86400);
      status.title = next.title;
      status.setAttribute("aria-label",next.title+"，"+status.textContent);
      tail.append(status, node("span",pending.length+" 件待交"));
    } else if (!late.length) {
      const slot = meetings(c)[0];
      status.textContent = slot || "無待交作業";
      status.title = status.textContent;
      tail.append(status);
    }
    if (late.length) tail.append(node("span",late.length+" 件逾期","expired"));
    if (c.unread) {
      const alert = node("span",c.unread+" 則未讀","unread-count");
      alert.title = "公告 "+(c.news?.announcements?.unread||0)+" · 郵件 "+(c.news?.mail?.unread||0);
      tail.append(alert);
    }
    copy.append(tail);
    a.append(copy);
    const toggle = button("",()=>pin(c),"tile-pin");
    toggle.id = "pin-"+id;
    toggle.title = (pins.has(id) ? "取消釘選 " : "釘選 ")+c.title;
    toggle.setAttribute("aria-label",toggle.title);
    toggle.setAttribute("aria-pressed",String(pins.has(id)));
    toggle.append(icon("star"));
    card.append(a,toggle);
    return card;
  }
  function draw() {
    const now = Date.now()/1000;
    for (const c of courses) c.groups = taskGroups(c.tasks,now);
    for (const b of filters) {
      b.setAttribute("aria-pressed",String(b.dataset.filter === filter));
      const count = selectCourses(courses,b.dataset.filter,"",pins).length;
      b.querySelector("span").textContent = b.dataset.filter === "unread" && newsState !== "ready" ? "–" : count;
    }
    const active = document.activeElement;
    const refocus = cards.contains(active) && (active.id || active.dataset.openCourse);
    const results = selectCourses(courses,filter,search.value,pins);
    cards.replaceChildren(...results.map(cardFor));
    empty.hidden = results.length > 0;
    if (!empty.hidden) empty.querySelector("p").textContent = search.value ? "找不到符合條件的課程。" :
      {pins:"點課程右上角的星號，常用課程會排到最前面。",pending:"目前沒有待交作業。",unread:newsState === "loading" ? "讀取未讀訊息中…" :
          newsState === "failed" ? "無法取得未讀訊息，請稍後重新整理。" : "目前沒有已同步的未讀訊息。"}[filter];
    if (refocus) (byId(refocus) || cards.querySelector('[data-open-course="'+refocus+'"]'))?.focus({preventScroll:true});
  }
  function reset() {
    search.value = "";
    filter = "all";
    draw();
    search.focus();
  }
  search.parentNode.prepend(icon("search"));
  search.oninput = draw;
  for (const b of filters) b.onclick = ()=>{ filter = b.dataset.filter; draw(); };
  empty.querySelector("button").onclick = reset;
  window.addEventListener("storage", event=>{ if (event.key === key) { restore(); draw(); } });
  window.addEventListener("pageshow", event=>{ if (event.persisted) { restore(); draw(); } });
  restore();
  return {draw,meetings,newsChanged(state) { newsState = state; if (!byId("courseShelf").hidden) draw(); }};
}
