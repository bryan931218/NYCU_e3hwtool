import { icon } from "./course-resources.js";

const actions = {
  materials: ["教材", "book"], tasks: ["作業", "quiz"], grades: ["成績", "award"],
  quizzes: ["測驗", "page"], files: ["附件", "folder"], announcements: ["公告", "news"], mail: ["信件", "mail"],
};

export function courseTarget(key, id, semester, base) {
  if (!Object.hasOwn(actions, key) || !/^[1-9]\d{0,9}$/.test(id) || !semester) return null;
  const url = new URL(base);
  url.searchParams.set("semester", semester);
  if (["files", "announcements", "mail"].includes(key)) url.searchParams.set("course", id);
  else url.hash = "course-" + id + "-" + key;
  return url.href;
}

export function courseLinks(id, semester, mobileApi, compact = false) {
  const bar = document.createElement("div");
  bar.className = "course-jumps";
  for (const [key, [name, glyph]] of Object.entries(actions)) {
    if (!mobileApi && ["materials", "quizzes"].includes(key)) continue;
    if (compact && ["quizzes", "mail", "announcements"].includes(key)) continue;
    const dest = ["files", "announcements", "mail"].includes(key) ? key : "tasks";
    const source = document.querySelector('#workspaceNav [data-destination="' + dest + '"]');
    if (!source) continue;
    const target = courseTarget(key, id, semester, source.href);
    if (!target) continue;
    const link = document.createElement("a");
    link.href = target;
    link.append(icon(glyph), name);
    bar.append(link);
  }
  if (!compact && document.getElementById("weeklyPage")) {
    const overview = document.getElementById("courseOverviewLink");
    if (overview) {
      const target = new URL(overview.href);
      target.searchParams.set("semester", semester);
      target.searchParams.set("course", id);
      const link = document.createElement("a");
      link.href = target.href;
      link.append(icon("link"), "課綱");
      bar.append(link);
    }
  }
  return bar;
}
