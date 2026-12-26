const viewer = document.getElementById("releaseViewer");
const image = viewer.querySelector("img");
document.querySelectorAll(".release-shot").forEach(link => {
  link.addEventListener("click", event => {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || !viewer.showModal) return;
    event.preventDefault();
    image.src = link.href;
    image.alt = link.querySelector("img").alt;
    document.getElementById("releaseCaption").textContent = image.alt;
    viewer.showModal();
  });
});
viewer.addEventListener("close", () => image.removeAttribute("src"));
