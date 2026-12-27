function showVersion() {
  const menu = document.querySelector(".release-title nav");
  const links = [...menu.querySelectorAll("a")];
  const target = links.find(link => link.hash === location.hash) || links[0];
  for (const link of links) {
    if (link === target) link.setAttribute("aria-current", "location");
    else link.removeAttribute("aria-current");
  }
}
showVersion();
window.addEventListener("hashchange",showVersion);

const viewer = document.getElementById("releaseViewer");
const image = viewer.querySelector("img");
const back = document.getElementById("releaseBack");
const forward = document.getElementById("releaseForward");
let slides = [], index = 0;

function showSlide(next) {
  if (next < 0 || next >= slides.length) return;
  index = next;
  const slide = slides[index];
  image.classList.remove("zoom");
  image.src = slide.href;
  image.alt = slide.querySelector("img").alt;
  image.parentElement.scrollTo(0,0);
  document.getElementById("releaseCaption").textContent = image.alt;
  document.getElementById("releasePage").textContent = (index + 1) + " / " + slides.length;
  back.disabled = index === 0;
  forward.disabled = index === slides.length - 1;
}
document.querySelectorAll(".release-gallery").forEach(gallery => {
  const links = [...gallery.querySelectorAll(".release-shot")];
  links.forEach((link, i) => link.addEventListener("click", event => {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || !viewer.showModal) return;
    event.preventDefault();
    slides = links;
    showSlide(i);
    viewer.showModal();
  }));
});
image.onclick = () => image.classList.toggle("zoom");
back.onclick = () => showSlide(index - 1);
forward.onclick = () => showSlide(index + 1);
viewer.addEventListener("keydown", event => {
  if (!["ArrowLeft","ArrowRight"].includes(event.key)) return;
  event.preventDefault();
  showSlide(index + (event.key === "ArrowRight" ? 1 : -1));
});
viewer.addEventListener("close", () => image.removeAttribute("src"));
