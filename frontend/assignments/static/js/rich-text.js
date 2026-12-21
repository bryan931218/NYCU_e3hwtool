import { localAssignment } from "./desk-find.js";

const tags = new Set(("p div br hr strong b em i u s del mark code pre kbd sub sup blockquote " +
  "ul ol li table caption thead tbody tfoot tr th td h1 h2 h3 h4 h5 h6 a span").split(" "));
const styles = new Set(["font-weight", "font-style", "text-decoration", "text-align", "white-space"]);
const color = /^(?:#[a-f0-9]{3}(?:[a-f0-9]{3})?|[a-z]{3,24}|rgba?\([0-9%,. ]{5,48}\))$/i;

function applyStyle(el, props) {
  for (const [key, value] of Object.entries(props)) {
    if (styles.has(key) && /^[a-z0-9 -]{1,28}$/.test(value)) el.style.setProperty(key, value);
    if ((key === "color" || key === "background-color") && color.test(value) && CSS.supports("color", value)) {
      el.style.setProperty(key === "color" ? "--text-ink" : "--text-paper", value);
      el.classList.add(key === "color" ? "has-ink" : "has-paper");
    }
  }
  if (el.tagName === "OL") {
    if (Number.isInteger(props.start)) el.start = props.start;
    if (["1", "a", "A", "i", "I"].includes(props.type)) el.type = props.type;
  }
  if (el.tagName === "TD" || el.tagName === "TH") {
    if (Number.isInteger(props.colspan)) el.colSpan = props.colspan;
    if (Number.isInteger(props.rowspan)) el.rowSpan = props.rowspan;
  }
}

// Only the current response's reviewed links can be opened, including in-site file previews.
function applyLink(el, link, semester) {
  if (!link) return;
  const task = localAssignment(link.url, semester);
  if (task) el.href = task;
  else if (link.preview) {
    el.href = "#preview";
    el.dataset.filePreview = link.preview;
    el.setAttribute("aria-haspopup", "dialog");
  } else if (/^https:\/\//i.test(link.url)) {
    el.href = link.url;
    el.target = "_blank";
    el.rel = "noopener noreferrer";
  }
}

export function formattedText(nodes, links = [], semester = "") {
  if (!Array.isArray(nodes) || !nodes.length) return null;
  const container = document.createElement("div");
  container.className = "course-rich-text";
  const append = (parent, items) => {
    for (const item of items) {
      if (typeof item === "string") { parent.append(item); continue; }
      const [tag, props, children] = item;
      if (!tags.has(tag)) continue;
      const el = document.createElement(tag);
      applyStyle(el, props);
      if (tag === "a") applyLink(el, links.find(entry => entry.url === props.url), semester);
      append(el, children);
      parent.append(el);
    }
  };
  append(container, nodes);
  return container.textContent.trim() ? container : null;
}
