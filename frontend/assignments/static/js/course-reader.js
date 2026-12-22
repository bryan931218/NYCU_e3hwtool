import { node, button, link, readDesk } from "./workbench/student-desk.js";
import { localAssignment } from "./desk-find.js";
import { formattedText } from "./rich-text.js";
import { decorateResource, messagePhoto } from "./course-resources.js";

const names = {materials:"教材", tasks:"作業", grades:"成績", quizzes:"測驗", files:"附件",
  announcements:"公告", mail:"信件", overview:"課綱", plan:"提醒設定"};

function style(file) {
  const href = new URL("../css/" + file + ".css", import.meta.url).href;
  if ([...document.styleSheets].some(s => s.href === href)) return;
  const css = node("link");
  css.rel = "stylesheet";
  css.href = href;
  document.head.append(css);
}

export function openReader(url, anchor) {
  const params = url.searchParams;
  const [, id, panel] = url.hash.match(/^#course-(\d+)-(\w+)$/) || [];
  const course = Number(id || params.get("course"));
  const semester = params.get("semester") || "";
  const section = url.pathname.split("/").pop();
  const kind = panel || (section === "messages" ? (params.get("tab") === "mail" ? "mail" : "announcements") : section);
  const dialog = node("dialog", "", "course-reader");
  dialog.setAttribute("aria-label", names[kind]);
  const header = node("header");
  const pages = [];
  const title = node("strong");
  const back = button("‹ 返回", () => {
    if (pages.length === 1) return dialog.close();
    const current = pages.pop();
    current.request.abort();
    current.box.remove();
    const previous = pages.at(-1);
    previous.box.hidden = false;
    title.textContent = previous.name;
    previous.focus?.focus({preventScroll:true});
  });
  const close = button("×", () => dialog.close());
  close.setAttribute("aria-label","關閉");
  header.append(back, title, close);
  const full = link("開啟完整頁面 ↗", url, true);
  const foot = node("footer");
  foot.append(full);
  dialog.append(header, foot);
  style("course-resources");
  const context = anchor.closest(".directory-course")?.querySelector("strong")?.firstChild?.textContent ||
    anchor.closest("dialog")?.querySelector("#lessonTitle,#courseDeskName")?.textContent;
  if (context) foot.prepend(node("small",context));
  document.body.append(dialog);
  // Chromium can group multiple close requests. Return exactly one level per Escape.
  dialog.addEventListener("keydown", event => {
    if (event.key !== "Escape" || event.isComposing) return;
    event.preventDefault();
    event.stopPropagation();
    if (!event.repeat) back.click();
  });
  dialog.addEventListener("cancel", event => {
    event.preventDefault();
    back.click();
  });
  dialog.addEventListener("close", () => {
    pages.forEach(p => p.request.abort());
    dialog.remove();
    if (anchor.isConnected) anchor.focus({preventScroll:true});
  });
  dialog.showModal();

  function push(name, render) {
    const last = pages.at(-1);
    if (last) {
      last.focus = document.activeElement;
      last.box.hidden = true;
    }
    title.textContent = name;
    const box = node("div", "", "course-reader-body");
    const request = new AbortController();
    pages.push({box, name, request});
    foot.before(box);
    back.focus({preventScroll:true});
    async function load() {
      const signal = AbortSignal.any([request.signal, AbortSignal.timeout(30000)]);
      box.replaceChildren(node("p", "讀取中…"));
      try {
        const content = document.createDocumentFragment();
        await render(content, signal);
        if (request.signal.aborted) return;
        box.replaceChildren(content.childElementCount ? content : node("p","目前沒有已同步的資料。"));
      } catch (error) {
        if (!request.signal.aborted) box.replaceChildren(node("p", error.name === "TimeoutError" ?
          "連線逾時，請再試一次。" : "暫時無法讀取，請重試或開啟完整頁面。"), button("重新載入", load));
      }
    }
    load();
  }

  async function fetchData(path, signal, payload) {
    const response = await fetch(path,{cache:"no-store", signal, redirect:"error",
      ...(payload ? {method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload)} : {})});
    const data = await response.json();
    if (!response.ok || !data.ok) throw Error();
    return data;
  }
  const desk = (panel, signal, module) => readDesk("/api/student-desk", semester,
    {panel, ...(panel === "quizzes" ? {} : {course}), module}, signal);
  function documentBody(body, item) {
    const text = item.content ?? item.feedback;
    const rich = formattedText(item.rich_content || item.rich_feedback, item.links || [], semester);
    if (text || rich) body.append(rich || node("p", text));
    for (const file of item.links || []) {
      const photo = messagePhoto(file);
      if (photo) body.append(photo);
      else fileRow(body, file);
    }
  }
  function fileRow(body, item) {
    const task = localAssignment(item.url, semester);
    if (course && task && !item.preview) {
      activity(body, {...item,module:task.split("#assignment-")[1]}, "assignment");
      return;
    }
    const row = link(item.title || item.filename, item.url, true, item.preview);
    body.append(decorateResource(row, item, item.folder || ""));
  }
  function activity(body, item, type) {
    const open = button("", () => push(item.title, async (page, signal) => {
      const info = await desk(type, signal, Number(item.module ?? item.id));
      page.append(node("h2",item.title));
      if (item.due_at) page.append(node("p","截止時間　" + item.due_at));
      if (info.status) page.append(node("strong",info.status));
      if (info.grade && info.grade !== "-") page.append(node("p","成績　" + info.grade));
      documentBody(page,info);
      if (info.feedback && info.content) page.append(node("p",info.feedback));
      if (type === "assignment") page.append(link("開啟完整作業與繳交 ↗",localAssignment(item.url,semester),true));
      if (type === "quiz") page.append(link("前往 E3 作答 ↗",item.url,true));
    }));
    body.append(decorateResource(open,item,[item.due_at,item.raw_status_text].filter(Boolean).join(" · ")));
  }
  const api = "/api/course-" + kind;
  function message(key) {
    push(names[kind], async (body,signal) => {
      const {item} = await fetchData(api+"/item",signal,{semester,key,read:true});
      body.append(node("h2",item.title),node("small",[item.course_title,item.author].filter(Boolean).join(" · ")));
      documentBody(body,item);
      if (!signal.aborted) document.dispatchEvent(new Event("course-message-read"));
    });
  }
  if (section === "messages" && params.get("item")) return message(params.get("item"));
  push(names[kind], async (body, signal) => {
    if (kind === "plan" || kind === "overview") {
      const response = await fetch(url,{cache:"no-store",signal,redirect:"error"});
      if (!response.ok) throw Error();
      const doc = new DOMParser().parseFromString(await response.text(),"text/html");
      if (kind === "plan") {
        style("assignment-actions");
        const {mountPlan} = await import("./assignment-plan.js");
        const config = JSON.parse(doc.getElementById("assignment-plan-config").textContent);
        const form = node("div","","reader-plan");
        form.append(...doc.querySelectorAll("main > .plan-subject,main > .plan-layout"));
        if (!form.children.length) throw Error();
        body.append(form);
        mountPlan(form, config);
      } else {
        const overview = doc.querySelector('[data-course-info="'+course+'"]');
        if (!overview) throw Error();
        const events = doc.querySelectorAll('[data-event-course="'+course+'"]');
        if (events.length) body.append(node("h3","考試與期限"));
        for (const event of events) {
          const date = event.querySelector("time")?.dateTime || "已取消";
          body.append(node("p",date+"　"+event.querySelector(".insight-event-heading strong").textContent));
        }
        for (const entry of overview.querySelectorAll("h3,h4,p,.insight-grades tbody tr")) {
          if (entry.matches("tr")) body.append(node("p",entry.querySelector("strong").textContent+"　"+entry.lastElementChild.textContent.trim()));
          else body.append(node(entry.localName,entry.textContent.trim()));
        }
      }
      return;
    }
    if (["announcements","mail","files"].includes(kind)) {
      const data = await fetchData(api+"?semester="+encodeURIComponent(semester),signal);
      for (const item of data.items.filter(i => !course || Number(i.course_id) === course)) {
        if (kind === "files") fileRow(body,item);
        else body.append(decorateResource(button("",()=>message(item.key)),item,[!course && item.course_title,item.author,
          item.updated_ts && new Date(item.updated_ts*1000).toLocaleDateString("zh-TW",{timeZone:"Asia/Taipei"})].filter(Boolean).join(" · ")));
      }
      return;
    }
    if (kind === "tasks" || (kind === "grades" && document.querySelector("#weeklyPage,#courseOverviewPage")?.dataset.mobileApi !== "1")) {
      const data = await fetchData("/api/cache?include_cache=1",signal);
      for (const item of data.cache.result.all_assignments || []) {
        if (Number(item.course_id) !== course || item.semester_key !== semester) continue;
        if (kind === "grades") {
          if (item.grade_text) body.append(node("p",item.title+"　"+item.grade_text));
          continue;
        }
        const task = localAssignment(item.url,semester);
        if (task) activity(body,{...item,module:task.split("#assignment-")[1]},"assignment");
        else fileRow(body,item);
      }
      return;
    }
    const data = await desk(kind,signal);
    for (const item of data.grades || []) {
      const row = node("article");
      row.append(node("strong",item.title),node("b",item.grade));
      documentBody(row,item);
      body.append(row);
    }
    for (const quiz of data.quizzes || []) if (Number(quiz.course_id) === course) activity(body,quiz,"quiz");
    let section;
    for (const item of data.materials || []) {
      if (item.section && item.section !== section) body.append(node("h3",item.section));
      section = item.section;
      if (item.module && item.type === "網頁") activity(body,item,"page");
      else fileRow(body,item);
    }
  });
}
