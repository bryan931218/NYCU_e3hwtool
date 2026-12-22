import { mountDirectory } from "./course-directory.js";
import { courseLinks } from "./course-links.js";
import { icon } from "./course-resources.js";
import { createCourseColorRegistry } from "./workbench/course-colors.js";

const page = document.getElementById("courseOverviewPage");
const directory = page.querySelector("#courseDirectory");
page.querySelector("select")?.addEventListener("change", e => e.target.form.requestSubmit());
const colors = createCourseColorRegistry();
colors.ensure([...directory.children].map(card => "e3:" + card.dataset.directoryId));
for (const card of directory.children) {
  const id = card.dataset.directoryId;
  card.style.setProperty("--accent", colors.colorFor("e3:" + id));
  card.querySelector(".directory-title").prepend(icon("book"));
  card.append(courseLinks(id, page.dataset.semester, page.dataset.mobileApi === "1"));
}
mountDirectory(page, directory);
