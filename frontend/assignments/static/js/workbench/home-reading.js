import { shelfKey, historyLimit, clearHistory, readingState, changeReading, bookmark, watchReading } from "../reading-store.js";
import { resourceMark } from "../course-resources.js";
import { node, button, link, readDesk } from "./student-desk.js";
import { courseName } from "./deadline-calendar.js";

export function shelves(courses) {
  const recent = [], saved = [];
  for (const course of courses) {
    const state = readingState(course.key);
    const entry = ref => ({...course, ref, assignment:state.assignments.get(ref), id:course.course + ":" + ref});
    for (const [ref, at] of state.recent) recent.push({...entry(ref), at});
    for (const ref of state.saved) saved.push({...entry(ref), at:state.times.get(ref) || 0});
  }
  const newest = (a,b) => b.at - a.at;
  return { recent:recent.sort(newest).slice(0,historyLimit), saved:saved.sort(newest) };
}

function relative(at) {
  const minutes = Math.max(0, Math.floor((Date.now() - at) / 60000));
  if (minutes < 1) return "剛剛";
  if (minutes < 60) return minutes + " 分鐘前";
  if (minutes < 1440) return Math.floor(minutes / 60) + " 小時前";
  return new Date(at).toLocaleDateString("zh-TW", {timeZone:"Asia/Taipei", month:"numeric", day:"numeric"});
}

export function initHomeReading(ctx, root, live) {
  const account = ctx.config.onboardingKey;
  if (!account || !root.querySelector(".reading-list")) return () => {};
  const cache = new Map();
  const pageSize = 4;
  const panels = ["recent","saved"].map(id => {
    const tile = root.querySelector('[data-tile="' + id + '"]');
    const action = tile.querySelector(".reading-all");
    const count = node("small");
    tile.querySelector("h2").append(count);
    if (id === "recent") {
      action.onclick = () => {
        if (!window.confirm("清除這台裝置上本學期的近期存取紀錄？收藏會保留。")) return;
        clearing = true;
        const ok = clearHistory(courses.map(c => c.key));
        clearing = false;
        refresh();
        if (!ok) warn("無法清除全部紀錄，請檢查瀏覽器設定。");
      };
    }
    return {id, tile, count, action, box:tile.querySelector(".reading-list"), limit:pageSize};
  });
  let active = [], courses = [], term, controller, layout, clearing, lastLoad = 0;
  const warn = message => ctx.showToast(message, "warning");

  function row(entry, recent) {
    const {id, key, ref, name, at, card} = entry;
    const item = cache.get(id);
    const wrap = node("div", "", "reading-entry");
    wrap.dataset.reading = id;
    if (!cache.has(id)) {
      wrap.append(node("span","", "reading-placeholder"), node("small",name + " · 讀取中"));
      return wrap;
    }
    const label = item?.title || item?.filename || "暫時無法讀取";
    const copy = node("span", "", "reading-copy");
    const meta = node("small");
    const course = node("span",name);
    course.title = name;
    course.style.setProperty("--accent",ctx.courseAccent("e3:" + entry.course));
    meta.append(course);
    if (recent && at) {
      const time = node("time", relative(at));
      time.dateTime = new Date(at).toISOString();
      time.title = new Date(at).toLocaleString("zh-TW");
      meta.append(time);
    }
    copy.append(node("strong",label),meta);
    if (!item) {
      wrap.classList.add("reading-unavailable");
      const retry = button("重試", () => { cache.delete(id); refresh(); });
      const remove = button(recent ? "移除" : "取消收藏", () => {
        if (!changeReading(key,ref,recent ? "remove" : "save")) warn("無法更新這筆紀錄。");
      });
      wrap.append(copy,retry,remove);
      return wrap;
    }
    const open = item.type === "網頁" && item.module
      ? button("", () => live.openCourse(card,"materials",item))
      : link("",item.url,true,item.preview);
    if (!item.preview && item.type !== "網頁")
      open.addEventListener("click", () => changeReading(key,ref,"open"));
    open.classList.add("reading-open");
    open.title = label;
    open.append(resourceMark(item),copy);
    wrap.append(open,bookmark(key,ref,label,warn));
    return wrap;
  }

  function draw(panel) {
    const {id,box,entries,limit} = panel;
    const recent = id === "recent";
    panel.count.textContent = entries.length || "";
    if (recent) panel.action.hidden = !entries.length;
    box.classList.toggle("expanded", limit > pageSize);
    const focus = box.contains(document.activeElement) ? document.activeElement : null;
    const previous = focus?.closest(".reading-entry");
    const index = previous ? [...box.children].indexOf(previous) : -1;
    const top = box.scrollTop;
    const fragment = document.createDocumentFragment();
    if (!entries.length) {
      const hint = node("p",recent ? "開過的講義和附件會依時間排在這裡。" : "點教材或附件旁的書籤，就能在這裡找到。");
      hint.append(link("前往課程專區 →", "/courses?semester=" + encodeURIComponent(term)));
      fragment.append(hint);
    }
    for (const entry of entries.slice(0,limit)) fragment.append(row(entry,recent));
    if (entries.length > pageSize) {
      const more = button(entries.length > limit ? "再看 " + Math.min(10,entries.length-limit) + " 份 ↓" : "收合 ↑", () => {
        panel.limit = entries.length > limit ? limit + 10 : pageSize;
        refresh();
        (box.children[limit]?.querySelector(".reading-open") || box.lastElementChild).focus({preventScroll:true});
        if (panel.limit === pageSize) box.scrollTop = 0;
      },"reading-more");
      fragment.append(more);
    }
    box.replaceChildren(fragment);
    box.scrollTop = top;
    if (index >= 0) {
      const next = [...box.children].find(el => el.dataset.reading === previous.dataset.reading)
        || box.children[index] || box.lastElementChild;
      const target = next.querySelector(focus.classList.contains("reading-mark") ? ".reading-mark" : ".reading-open");
      (target || next.querySelector("button,a") || next).focus({preventScroll:true});
    }
  }

  async function load(pending, signal) {
    // Read the existing file index in one batch. Some materials exist only
    // in the Moodle outline. Limit those lookups to courses actually shown.
    const keys = [...pending.keys()];
    for (let i = 0; i < keys.length; i += 100) {
      const refs = keys.slice(i,i+100);
      try {
        const data = await readDesk("/api/course-files/reading",term,{refs},signal);
        if (signal.aborted) return;
        for (const item of data.items) {
          const id = item.course_id + ":" + item.ref;
          if (pending.delete(id)) cache.set(id,item);
        }
      } catch {
        if (signal.aborted) return;
        // A failed batch should not trigger a burst of requests to E3.
        for (const id of refs) {
          cache.set(id,null);
          pending.delete(id);
        }
      }
    }
    active.forEach(draw);
    // A teacher's assignment attachment may be opened before the first file sync.
    const queue = new Map();
    for (const entry of pending.values()) {
      const group = entry.course + ":" + (entry.assignment || "outline");
      if (!queue.has(group)) queue.set(group, []);
      queue.get(group).push(entry);
    }
    const groups = queue.values();
    async function next() {
      for (const work of groups) {
        if (signal.aborted) return;
        const {course, assignment} = work[0];
        let rows;
        try {
          if (assignment)
            rows = (await readDesk(root.dataset.studentApi,term,{panel:"assignment",course,module:assignment},signal)).links;
          else if (root.dataset.mobileApi === "1")
            rows = (await readDesk(root.dataset.studentApi,term,{panel:"outline",course},signal)).materials;
        } catch { /* Show a retry on this course only. */ }
        if (signal.aborted) return;
        const index = new Map((rows || []).map(item => [item.ref,item]));
        for (const {id, ref} of work) cache.set(id,index.get(ref) || null);
        active.forEach(draw);
      }
    }
    await Promise.all([next(),next()]);
  }

  function refresh() {
    if (clearing) return;
    controller?.abort();
    if (!active.length) return;
    const data = shelves(courses);
    const pending = new Map();
    for (const panel of active) {
      panel.entries = data[panel.id];
      for (const entry of panel.entries.slice(0,panel.limit)) {
        if (!cache.has(entry.id)) pending.set(entry.id, entry);
      }
      draw(panel);
    }
    if (pending.size) {
      if (!lastLoad) lastLoad = Date.now();
      controller = new AbortController();
      void load(pending, controller.signal);
    }
  }
  function updateAge() {
    if (document.hidden || !active.length) return;
    // Tickets last six hours. Reissue from the index after a long idle tab.
    if (lastLoad && Date.now() - lastLoad > 5 * 3600000) {
      cache.clear();
      lastLoad = 0;
      refresh();
    }
    for (const stamp of root.querySelectorAll(".reading-list time"))
      stamp.textContent = relative(Date.parse(stamp.dateTime));
  }
  document.addEventListener("visibilitychange", updateAge);
  watchReading(key => {
    if (!key || courses.some(c => c.key === key)) refresh();
  });
  return semester => {
    const visible = panels.filter(p => !p.tile.classList.contains("tile-off"));
    const signature = visible.map(p => p.id).join();
    if (term === semester && signature === layout) return updateAge();
    layout = signature;
    active = visible;
    term = semester;
    cache.clear();
    lastLoad = 0;
    for (const panel of panels) {
      panel.box.replaceChildren();
      panel.limit = pageSize;
      if (panel.id === "saved") panel.action.href = "/courses/files?semester=" + encodeURIComponent(term || "");
    }
    courses = [];
    if (active.length && term) {
      for (const card of document.querySelectorAll("#viewCourse .course-card[data-course-id]")) {
        const course = Number(card.dataset.courseId);
        if (course && card.dataset.semester === term)
          courses.push({course, card, name:courseName(card.dataset.courseTitle), key:shelfKey(account,term,course)});
      }
    }
    refresh();
  };
}
