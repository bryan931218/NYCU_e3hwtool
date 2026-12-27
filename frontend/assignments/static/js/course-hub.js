import { node, button, link, readDesk } from "./workbench/student-desk.js";
import { createCourseColorRegistry } from "./workbench/course-colors.js";
import { taipeiDeadline } from "./workbench/deadline-calendar.js";
import { formattedText } from "./rich-text.js";
import { decorateResource, icon, messagePhoto } from "./course-resources.js";

import { shelfView, courseTitle, taskGroups, nextLabel, readingGroups } from "./course-shelf.js";
import { renderSidebarCounts } from "./course-message-unread.js";

const byId = id => document.getElementById(id);
const stamp = value => {
  const d = taipeiDeadline(value);
  return d ? d.day.replaceAll("-", "/") + " " + d.time : "";
};
const hint = text => node("p", text, "hub-note");
const external = (label, url) => link(label + " ↗", url, true);
const row = (element, data, meta) => decorateResource(element, data, meta);

function start(hub) {
  const courses = JSON.parse(byId("hubData").textContent);
  const picker = byId("hubCourse"), semester = byId("hubTerm").value;
  const body = byId("hubBody"), reload = byId("hubRefresh");
  const tabs = [...byId("hubNav").querySelectorAll("button")];
  const colors = createCourseColorRegistry();
  colors.ensure(courses.map(c=>"e3:"+c.id));
  courses.forEach(c=>{ c.color = colors.colorFor("e3:"+c.id); c.unread = 0; });
  const shelf = byId("courseShelf"), surface = hub.querySelector(".hub-surface");
  const more = byId("hubMore"), returnLink = byId("returnShelf");
  const menuLabel = more.querySelector("summary");
  const baseTitle = document.title;
  const files = byId("hubFiles");
  files.prepend(icon("clip"));
  let original;
  returnLink.prepend(icon("right"));
  const plainClick = e => !e.defaultPrevented && e.button===0 && !e.metaKey && !e.ctrlKey && !e.shiftKey && !e.altKey;
  let shelfScroll = 0;
  const gallery = shelfView(hub,courses,semester,(e,id)=>{
    if (!plainClick(e)) return;
    e.preventDefault();
    shelfScroll = scrollY;
    history.replaceState({scroll:shelfScroll,card:id},"");
    history.pushState(null,"",e.currentTarget.href);
    render();
    window.scrollTo(0,0);
    byId("hubName").focus({preventScroll:true});
  });
  returnLink.onclick = e=>{
    if (!plainClick(e)) return;
    e.preventDefault();
    const id = course.id;
    history.pushState({scroll:shelfScroll,card:id},"",returnLink.href);
    render();
    focusShelf(history.state);
  };
  document.addEventListener("click",e=>{ if (!more.contains(e.target)) more.open=false; });
  document.addEventListener("keydown",e=>{
    if (e.key === "Escape" && more.open) { more.open=false; menuLabel.focus(); }
  });
  more.addEventListener("focusout",e=>{ if (e.relatedTarget && !more.contains(e.relatedTarget)) more.open=false; });
  const cache = new Map();
  let course, current, request;
  const homeTask = mid => "/?semester=" + encodeURIComponent(semester) + "#assignment-" + mid;
  const api = (panel, args = {}) => readDesk(hub.dataset.api, semester, {panel, course:course.id, ...args}, request.signal);
  const conduct = (section, page = 0) => {
    const url = new URL(location.href);
    url.search = new URLSearchParams({semester,course:picker.value,section});
    if (page) url.searchParams.set("page",page);
    if (url.href !== location.href) history.pushState(null, "",url);
    render();
    const top = byId("hubNav").getBoundingClientRect().top;
    if (top < 0) byId("hubNav").scrollIntoView({block:"start"});
  };
  byId("hubTerm").onchange = event => {
    const url = new URL(location.href);
    url.search = new URLSearchParams({semester:event.target.value});
    location.assign(url);
  };
  picker.onchange = () => conduct(current);
  reload.onclick = () => {
    if (current === "tasks") location.reload();
    else render(true);
  };
  for (const tab of tabs) {
    tab.prepend(icon(tab.dataset.glyph));
    tab.onclick = () => conduct(tab.dataset.section);
  }
  function focusShelf(state) {
    const card = hub.querySelector('[data-open-course="'+CSS.escape(state.card)+'"]');
    const target = card || byId("findCourse");
    target.focus({preventScroll:true});
    window.scrollTo(0,card ? state.scroll || 0 : 0);
    target.scrollIntoView({block:"nearest"});
  }
  window.addEventListener("popstate", event=>{
    render();
    if (!course && event.state?.card) focusShelf(event.state);
  });

  function heading() {
    byId("hubName").replaceChildren(courseTitle(course.title));
    hub.style.setProperty("--course",course.color);
    const url = new URL(files.href);
    url.searchParams.set("course",course.id);
    files.href = url;
    const summary = byId("hubSummary");
    summary.replaceChildren(node("span",course.code || semester,"tile-code"));
    const meetings = gallery.meetings(course);
    if (meetings.length) summary.append(node("span",meetings.join("　")));
    const attachments = link("附件",files.href);
    attachments.prepend(icon("clip"));
    summary.append(attachments);
    original?.remove();
    original = external("E3 原頁",course.url);
    if (original.href) {
      original.prepend(icon("external"));
      files.after(original);
    }
  }

  let newsRevision = 0, newsState = "loading";
  async function updateNews() {
    const revision = ++newsRevision;
    try {
      const url = new URL(hub.dataset.summary,location.href);
      url.searchParams.set("semester",semester);
      const response = await fetch(url,{cache:"no-store",redirect:"error",signal:AbortSignal.timeout(10000)});
      const data = await response.json();
      if (!response.ok || !data.ok || data.semester !== semester || !data.by_course) throw Error();
      if (revision !== newsRevision) return;
      for (const c of courses) {
        c.news = data.by_course[c.id] || {};
        c.unread = (c.news.announcements?.unread || 0)+(c.news.mail?.unread || 0);
      }
      renderSidebarCounts(data);
      newsState = "ready";
    } catch {
      if (revision !== newsRevision) return;
      newsState = "failed";
    }
    gallery.newsChanged(newsState);
    if (current === "home") drawNews();
  }
  window.addEventListener("pageshow",updateNews);
  document.addEventListener("visibilitychange",()=>{ if (!document.hidden) updateNews(); });

  function documentBody(box, data) {
    const content = formattedText(data.rich_content || data.rich_feedback, data.links, semester);
    if (content || data.content || data.feedback) box.append(content || node("p", data.content || data.feedback, "hub-text"));
    for (const file of data.links || []) {
      box.append(messagePhoto(file) || row(link("",file.url,true,file.preview),file,""));
    }
  }

  // Details stay inside the selected course. Load a row only when opened.
  function expandable(item, meta, load) {
    const wrap = node("details","","hub-detail");
    const box = node("div","","hub-reading");
    wrap.append(row(node("summary"),item,meta),box);
    const controller = request;
    let started = false;
    async function run() {
      if (started || controller.signal.aborted) return;
      started = true;
      box.replaceChildren(hint("正在讀取…"));
      try {
        const content = new DocumentFragment();
        await load(content);
        if (!controller.signal.aborted) box.replaceChildren(content.childElementCount ? content : hint("沒有其他說明。"));
      } catch (e) {
        started = false;
        if (!controller.signal.aborted) box.replaceChildren(hint(e.message),button("重試",run,"hub-action"));
      }
    }
    wrap.ontoggle = () => { if (wrap.open) run(); };
    return wrap;
  }

  function taskRow(t) {
    const state = t.ignored ? "已忽略" : t.grade_text ? "已評分" : t.completed ? "已繳交" : t.due_ts && t.due_ts <= Date.now()/1000 ? "逾期" : "待處理";
    const when = stamp(t.due_ts) || t.due_at || "無期限";
    const meta = [state, (t.personal_due ? "個人期限 " : "") + when, t.grade_text].filter(Boolean).join("　·　");
    const data = {...t,type:"作業"};
    if (!t.module) return row(node("div"),data,meta);
    const group = node("div","","hub-task");
    group.dataset.state = state;
    const detail = expandable(data, meta, async box => {
      const info = await api("assignment",{module:t.module});
      if (info.status) box.append(node("strong",info.status));
      documentBody(box,info);
      if (info.feedback && info.content) box.append(hint("評語　"+info.feedback));
    });
    const action = link(state === "待處理" ? "查看與繳交" : "作業詳情",homeTask(t.module));
    action.className = "hub-action";
    group.append(detail,action);
    return group;
  }

  function quizRow(q) {
    const timing = [q.timeopen && stamp(q.timeopen)+" 開放",q.timeclose && stamp(q.timeclose)+" 截止",
      q.timelimit && "限時 "+Math.ceil(q.timelimit/60)+" 分鐘"].filter(Boolean).join(" · ");
    return expandable({...q,type:"測驗"},timing || "未指定時間", async box => {
      const data = await api("quiz",{module:q.id});
      documentBody(box,data);
      const states = {finished:"已交卷", inprogress:"作答中", overdue:"逾時", abandoned:"未交卷"};
      if (!data.attempts?.length) box.append(hint("尚未作答"));
      for (const a of data.attempts || []) box.append(hint("第 "+a.attempt+" 次 · "+(states[a.state] || "待確認")+"　"+stamp(a.timefinish || a.timestart)));
      box.append(external("前往 E3 查看試卷",q.url));
    });
  }

  function forumRow(item) {
    return expandable(item,item.section,async box => {
      const data = await api("forum",{module:item.module});
      for (const thread of data.threads) {
        box.append(expandable({...thread,type:"討論區"},[thread.author,stamp(thread.updated_ts)].filter(Boolean).join(" · "),async contents => {
          const post = await api("discussion",{module:Number(thread.id)});
          documentBody(contents,post);
          contents.append(external("在 E3 查看回覆",thread.url));
        }));
      }
      if (!data.threads.length) box.append(hint("尚無可閱讀的主題。"));
      box.append(external("完整討論區",item.url));
    });
  }

  function resource(item) {
    if (item.type === "說明") return node("p",item.title,"hub-text");
    if (item.type === "討論區") return forumRow(item);
    if (item.type === "作業") {
      const t = course.tasks.find(t=>t.module === item.module);
      if (t) return taskRow(t);
    }
    if (item.type === "測驗") return quizRow({...item,id:item.module});
    const meta = current === "home" ? "" : [item.type,item.folder,item.filename,stamp(item.modified)].filter(Boolean).join(" · ");
    if (item.type === "網頁") return expandable(item,meta,async box => documentBody(box,await api("page",{module:item.module})));
    return row(link("",item.url,true,item.preview),item,meta);
  }

  const isReading = m => ["檔案","資料夾","網頁","書籍","連結","課程"].includes(m.type);
  const shelfKey = () => ["e3:reading",hub.dataset.account,semester,course.id].join(":");
  function readingState() {
    let data;
    try { data = JSON.parse(localStorage.getItem(shelfKey())); } catch {}
    return {saved:new Set(Array.isArray(data?.saved) ? data.saved : []),last:data?.last};
  }
  function remember(item, save) {
    const {saved,last} = readingState();
    if (save) {
      if (saved.has(item.ref)) saved.delete(item.ref); else saved.add(item.ref);
    }
    try {
      localStorage.setItem(shelfKey(),JSON.stringify({saved:[...saved],last:save ? last : item.ref}));
      byId("hubAlert").textContent = "";
    } catch {
      if (save) byId("hubAlert").textContent = "無法儲存收藏，請確認瀏覽器允許本站儲存資料。";
      return;
    }
    if (!save) return;
    for (const toggle of body.querySelectorAll("[data-save-ref]")) {
      if (toggle.dataset.saveRef === item.ref) setMark(toggle,item,saved);
    }
    const list = body.querySelector(".saved-items");
    if (list) {
      const moving = list.contains(document.activeElement);
      drawSaved(list,cache.get(course.id+"/outline/0").materials);
      if (moving) {
        const replacement = [...body.querySelectorAll("[data-save-ref]")].find(b=>b.dataset.saveRef === item.ref);
        (replacement || byId("hubName")).focus({preventScroll:true});
      }
    }
  }
  function setMark(toggle,item,saved) {
    const on = saved.has(item.ref);
    toggle.title = (on ? "取消收藏 " : "收藏教材 ")+item.title;
    toggle.setAttribute("aria-pressed",String(on));
    toggle.setAttribute("aria-label",toggle.title);
  }
  function material(item) {
    const el = resource(item);
    if (!item.ref || !isReading(item)) return el;
    const wrap = node("div","","hub-reading-row");
    const toggle = button("",()=>remember(item,true),"save-reading");
    toggle.append(icon("bookmark"));
    toggle.dataset.saveRef = item.ref;
    setMark(toggle,item,readingState().saved);
    const trigger = el.querySelector("summary") || el;
    trigger.addEventListener("click",()=>{
      if (trigger === el || !el.open) remember(item,false);
    });
    wrap.append(el,toggle);
    return wrap;
  }

  function drawSaved(list,items) {
    const readable = items.filter(isReading);
    const {previous,pinned,recent} = readingGroups(readable,readingState(),current === "home");
    const existing = new Map([...list.querySelectorAll("[data-save-ref]")].map(b=>[b.dataset.saveRef,b.parentElement]));
    const entry = i => existing.get(i.ref) || material(i);
    list.replaceChildren();
    if (previous) list.append(node("h4","上次開啟"),entry(previous));
    if (pinned.length) list.append(node("h4","收藏教材"),...pinned.map(entry));
    if (current === "home") {
      if (recent.length) list.append(node("h4",recent[0].modified ? "最近更新" : "課堂教材"),...recent.map(entry));
      if (!readable.length) list.append(hint("目前沒有可顯示的教材。"),link("查看課程附件",files.href));
    } else if (!pinned.length && !previous && readable.some(i=>i.ref)) {
      list.append(hint("點教材右側的書籤，收藏後就能在這門課的重點頁快速開啟。"));
    }
    list.hidden = !list.childElementCount;
  }

  function homeBlock(title,glyph,section,action) {
    const block = node("section","","hub-block");
    block.dataset.block = section;
    const head = node("div","","block-title");
    const name = node("h3",title);
    name.prepend(icon(glyph));
    const go = button(action,()=>conduct(section));
    go.append(icon("right"));
    head.append(name,go);
    block.append(head);
    return block;
  }

  function messagePreview() {
    const panel = node("section","","hub-block");
    panel.dataset.block = "news";
    const head = node("div","","block-title");
    const tabs = node("div","","news-switch");
    tabs.setAttribute("role","group");
    tabs.setAttribute("aria-label","課程訊息");
    let active = "announcements";
    const all = button("查看全部",()=>conduct(active));
    all.append(icon("right"));
    head.append(tabs,all);
    panel.append(head);
    for (const [kind,label] of [["announcements","公告"],["mail","郵件"]]) {
      const list = node("div");
      list.id = "recent-"+kind;
      list.hidden = kind !== active;
      panel.append(list);
      const choice = button(label,()=>{
        active = kind;
        for (const b of tabs.children) {
          const selected = b === choice;
          b.setAttribute("aria-pressed",String(selected));
          byId(b.getAttribute("aria-controls")).hidden = !selected;
        }
      });
      choice.setAttribute("aria-controls",list.id);
      choice.setAttribute("aria-pressed",String(!list.hidden));
      choice.append(node("span"));
      tabs.append(choice);
    }
    return panel;
  }

  function drawNews() {
    for (const [kind,label] of [["announcements","公告"],["mail","郵件"]]) {
      const list = byId("recent-"+kind);
      if (!list) continue;
      const {items = [],unread} = course.news?.[kind] || {};
      body.querySelector('[aria-controls="'+list.id+'"] span').textContent = unread || "";
      list.replaceChildren(...items.map(i=>messageRow(i,kind)));
      if (newsState === "failed") list.append(hint("暫時無法取得最新訊息。"),button("重試",updateNews,"hub-action"));
      else if (!items.length) list.append(hint(newsState === "loading" ? "讀取中…" : "目前沒有已同步的"+label+"。"));
    }
  }

  function overview(controller) {
    const {pending,late,done} = taskGroups(course.tasks);
    const tasks = homeBlock("近期作業","quiz","tasks","全部作業");
    if (pending.length || late.length) {
      const priority = [...pending,...late].slice(0,3);
      for (const t of priority) {
        const overdue = late.includes(t);
        const item = t.module ? link("",homeTask(t.module)) : node("div");
        item.className = "upcoming-task";
        const when = node("strong",nextLabel(t.due_ts));
        if (t.personal_due) when.prepend(node("small","個人期限 "));
        const status = node("span",overdue ? "已逾期" : "待交");
        const name = node("span");
        name.append(when,node("b",t.title));
        item.classList.toggle("urgent",overdue || !!t.due_ts && t.due_ts <= Date.now()/1000+86400);
        item.append(name,status);
        if (t.module) item.append(icon("right"));
        tasks.append(item);
      }
      if (pending.length+late.length > priority.length) tasks.append(button("還有 "+(pending.length+late.length-priority.length)+" 件未交作業",()=>conduct("tasks"),"hub-action"));
    } else {
      tasks.append(hint(done.length ? "已完成 "+done.length+" 件作業，目前沒有待交項目。" : "目前沒有待交的作業。"));
    }
    const reading = homeBlock("常用教材","bookmark","materials","全部教材");
    const materials = node("div");
    reading.append(materials);
    const left = node("div","","hub-stack"), right = node("div","","hub-stack");
    left.append(tasks,messagePreview());
    right.append(reading);
    body.replaceChildren(left,right);
    drawNews();
    if (hub.dataset.mobile !== "1") {
      materials.append(hint("使用 E3 帳號密碼登入後即可讀取教材。"),link("開啟已同步附件",files.href));
      return;
    }
    const cacheKey = course.id+"/outline/0";
    async function showReadings() {
      materials.replaceChildren(hint("正在整理教材…"));
      try {
        const data = cache.get(cacheKey) || await api("outline");
        if (controller.signal.aborted) return;
        if (!data.materials) throw Error("請重新登入 E3 以讀取教材。");
        cache.set(cacheKey,data);
        const list = node("div","","saved-items");
        drawSaved(list,data.materials);
        materials.replaceChildren(list);
      } catch (e) {
        if (!controller.signal.aborted) materials.replaceChildren(hint(e.message),button("重試",showReadings,"hub-action"),link("課程附件",files.href));
      }
    }
    showReadings();
  }

  function chapters(target, data, onlyMaterials) {
    const search = node("input");
    search.type = "search";
    search.placeholder = onlyMaterials ? "搜尋教材或檔名" : "搜尋章節或活動";
    search.setAttribute("aria-label",search.placeholder);
    const list = node("div");
    const groups = new Map();
    for (const section of data.sections) groups.set(section.section_index,{...section,items:[]});
    for (const item of data.materials) {
      if (onlyMaterials && !isReading(item)) continue;
      groups.get(item.section_index)?.items.push(item);
    }
    function draw() {
      const query = search.value.trim().normalize("NFKC").toLowerCase();
      const match = text => String(text).normalize("NFKC").toLowerCase().includes(query);
      const rows = [];
      for (const group of groups.values()) {
        const title = group.section || "第 "+(group.section_index+1)+" 單元";
        const summary = onlyMaterials ? "" : group.summary;
        const all = match(title+" "+summary);
        const entries = all ? group.items : group.items.filter(i=>match([i.title,i.filename,i.folder].join(" ")));
        if (!entries.length && !(all && summary)) continue;
        const section = node("details","","hub-section");
        const head = node("summary");
        head.append(node("span",title),node("small",entries.length + " 項"),icon("right"));
        section.append(head);
        let filled = false;
        function fill() {
          if (filled || !section.open) return;
          filled = true;
          if (summary) section.append(node("p",summary,"hub-text"));
          section.append(...entries.map(material));
        }
        section.ontoggle = fill;
        section.open = !!query || rows.length === 0;
        fill();
        rows.push(section);
      }
      list.replaceChildren(...(rows.length ? rows : [hint(query ? "找不到相符項目。" : "目前沒有可顯示的內容。")]));
    }
    search.oninput = draw;
    draw();
    target.append(search,list);
  }

  async function messages(target, kind, refresh, controller, polling) {
    const path = "/api/course-"+kind;
    async function call(suffix, options={}) {
      const res = await fetch(path+suffix,{signal:controller.signal,cache:"no-store",redirect:"error",...options});
      const data = await res.json();
      if (!res.ok || !data.ok) throw Error(data.error || "無法讀取訊息。");
      return data;
    }
    const get = () => call("?semester="+encodeURIComponent(semester));
    let data = await get();
    if (!data.running && (refresh || (!polling && !data.fetched_at && !data.error))) {
      try {
        const result = await call("/refresh",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({semester})});
        data = await get();
        if (result.status === "running" && !data.running && !data.fetched_at) data.running = true;
      } catch (e) { data.error = e.message; }
    }
    if (controller.signal.aborted) return;
    if (data.running) {
      target.append(hint("正在同步，已有的訊息仍可閱讀。"));
      setTimeout(() => { if (!controller.signal.aborted) render(false,true); },3500);
    } else if (data.error) target.append(hint(data.error));
    const entries = data.items.filter(i=>Number(i.course_id) === course.id);
    for (const item of entries) target.append(messageRow(item,kind));
    if (!entries.length && !data.running) target.append(hint("這門課沒有已同步的"+(kind==="mail"?"信件":"公告")+"。"));
    if (!data.running && !polling) updateNews();
  }

  function messageRow(item,kind) {
    const url = new URL("/courses/messages",location.origin);
    url.search = new URLSearchParams({semester,course:course.id,tab:kind,item:item.key});
    const open = link("",url);
    open.className = "hub-message";
    open.dataset.unread = String(!item.read_at);
    if (current === "home") {
      const date = taipeiDeadline(item.updated_ts);
      const title = node("strong",item.title || "無主旨");
      open.title = title.textContent;
      open.append(title,node("time",date ? date.day.slice(5).replace("-","/") : ""));
      return open;
    }
    return row(open,{...item,type:kind === "mail" ? "信件" : "公告"},[item.author,stamp(item.updated_ts)].filter(Boolean).join(" · "));
  }

  async function content(target, key, page, refresh, controller, polling) {
    if (key === "tasks") {
      const {pending,late,done,ignored} = taskGroups(course.tasks);
      for (const [title,rows] of [["待交",pending],["已逾期",late],["已繳交或評分",done],["已忽略",ignored]]) {
        if (!rows.length) continue;
        target.append(node("h4",title+"　"+rows.length),...rows.map(taskRow));
      }
      return;
    }
    if (key === "announcements" || key === "mail") return messages(target,key,refresh,controller,polling);
    if (hub.dataset.mobile !== "1" && key !== "syllabus") {
      if (key === "grades") {
        for (const task of course.tasks.filter(t=>t.grade_text)) target.append(taskRow(task));
      }
      target.append(hint("此項完整資料需要使用 E3 帳號密碼登入。"),link("前往登入","/login"));
      return;
    }
    const panel = ["materials","forums"].includes(key) ? "outline" : key;
    const id = [course.id,panel,page].join("/");
    let data = cache.get(id);
    if (refresh || !data || panel === "members" || panel === "grades") {
      data = await api(panel,key === "members" ? {page} : {});
      if (controller.signal.aborted) return;
      if (data.requires_api) throw Error("請使用 E3 帳號密碼重新登入。");
      if (["outline","syllabus","quizzes"].includes(panel)) cache.set(id,data);
    }
    if (key === "syllabus") {
      for (const part of data.outline) {
        const card = node("article","","hub-prose");
        card.append(node("h4",part.title),node("p",part.content,"hub-text"));
        target.append(card);
      }
      if (data.outline.length) target.append(external("陽明交大課程綱要原文",data.outline[0].url));
      else {
        target.append(hint(data.unavailable ? "校方課程綱要暫時無法讀取。" : "校方未提供可對應的課程綱要。"));
        if (hub.dataset.mobile === "1") {
          const outlineId = [course.id,"outline",0].join("/");
          try {
            const outline = (!refresh && cache.get(outlineId)) || await api("outline");
            if (controller.signal.aborted) return;
            cache.set(outlineId,outline);
            const files = outline.materials.filter(m=>["檔案","網頁","連結","書籍"].includes(m.type) &&
              /課綱|課程(?:簡介|介紹|大綱|綱要)|syllabus|course[ _-]*(?:outline|overview)|^outline/i.test([m.title,m.filename].join(" ")));
            const intro = outline.sections[0]?.summary;
            if (intro) target.append(node("h4","E3 首章說明"),node("p",intro,"hub-text"));
            if (files.length) target.append(node("h4","E3 相關教材"),...files.map(material));
          } catch {
            if (controller.signal.aborted) return;
            target.append(hint("暫時無法取得 E3 相關教材。"));
          }
        }
      }
      target.append(button("查看 E3 章節與活動 →",()=>conduct("outline"),"hub-action"));
    } else if (key === "members") {
      const list = node("div","","hub-members");
      for (const member of data.members) {
        const entry = node("div");
        entry.append(node("span",Array.from(member.name)[0]),node("strong",member.name));
        if (member.roles.length) entry.append(node("small",member.roles.join(" · ")));
        list.append(entry);
      }
      if (list.childElementCount) target.append(list);
      if (page || data.more) {
        const nav = node("div","","hub-pages");
        if (page) nav.append(button("上一頁",()=>conduct(key,page-1)));
        nav.append(node("span","第 "+(page+1)+" 頁"));
        if (data.more) nav.append(button("下一頁",()=>conduct(key,page+1)));
        target.append(nav);
      }
    } else if (key === "forums") target.append(...data.materials.filter(m=>m.type === "討論區").map(forumRow));
    else if (key === "outline" || key === "materials") {
      if (key === "materials") {
        const bookmarks = node("div","","saved-items");
        target.append(bookmarks);
        drawSaved(bookmarks,data.materials);
      }
      chapters(target,data,key === "materials");
    }
    else if (key === "quizzes") target.append(...data.quizzes.filter(q=>q.course_id === course.id).map(quizRow));
    else if (key === "grades") {
      for (const item of data.grades) {
        const grade = node("article","","hub-grade");
        grade.classList.toggle("total",item.total);
        grade.append(node("strong",item.title),node("b",item.grade || "—"));
        if (item.range) grade.append(node("small","範圍 "+item.range));
        documentBody(grade,item);
        target.append(grade);
      }
    }
  }

  async function render(refresh=false, polling=false) {
    request?.abort();
    const controller = request = new AbortController();
    const params = new URL(location.href).searchParams;
    more.open = false;
    byId("hubAlert").textContent = "";
    course = courses.find(c=>String(c.id) === params.get("course"));
    shelf.hidden = !!course;
    surface.hidden = !course;
    document.title = course ? course.title+" · "+baseTitle : baseTitle;
    if (!course) {
      current = "";
      body.replaceChildren();
      body.removeAttribute("aria-busy");
      gallery.draw();
      return;
    }
    picker.value = course.id;
    const tab = tabs.find(b=>b.dataset.section === params.get("section")) || tabs[0];
    current = tab.dataset.section;
    const page = current === "members" && /^\d{1,3}$/.test(params.get("page")) ? Number(params.get("page")) : 0;
    for (const entry of tabs) entry.setAttribute("aria-pressed",String(entry === tab));
    surface.dataset.view = current;
    const extra = more.contains(tab);
    menuLabel.replaceChildren(node("span",extra ? tab.textContent : "更多"),icon("down"));
    menuLabel.classList.toggle("active",extra);
    byId("hubHeading").textContent = tab.textContent;
    heading();
    if (current === "home") {
      body.removeAttribute("aria-busy");
      overview(controller);
      return;
    }
    if (!polling) body.replaceChildren(hint("讀取"+tab.textContent+"…"));
    body.setAttribute("aria-busy","true");
    reload.textContent = ["mail","announcements"].includes(current) ? "同步訊息" : "重新整理";
    try {
      const target = new DocumentFragment();
      await content(target,current,page,refresh,controller,polling);
      if (controller.signal.aborted) return;
      body.replaceChildren(target.childElementCount ? target : hint("這門課目前沒有可顯示的"+tab.textContent+"。"));
    } catch (e) {
      if (controller.signal.aborted) return;
      body.replaceChildren(hint(e.message || "暫時無法讀取這門課。"),button("重試",()=>render(true),"hub-action"));
      if (e.status === 409 || e.status === 401) body.append(link("重新登入","/login"));
    } finally {
      if (!controller.signal.aborted) body.removeAttribute("aria-busy");
    }
  }
  document.addEventListener("course-message-read", () => {
    updateNews();
    if (current === "mail" || current === "announcements") render(false,true);
  });
  render();
  if (document.readyState === "complete") updateNews();
}
const root = byId("courseHub");
if (root) start(root);
