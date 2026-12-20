import * as feedback from "./feedback.js";
import * as cache from "./cache.js";
import * as filterState from "./filter-state.js";
import * as courseFilter from "./course-filter.js";
import * as courseColors from "./course-colors.js";
import * as search from "./search.js";
import * as localAssignments from "./local-assignments.js";
import * as customTodoNotifications from "./custom-todo-notifications.js";
import * as filters from "./filters.js";
import * as calendar from "./calendar.js";
import * as deadlineCalendar from "./deadline-calendar.js";
import * as overview from "./overview.js";
import * as interactions from "./interactions.js";
import * as cacheEvents from "./cache-events.js";
import * as calendarEvents from "./calendar-events.js";
import * as startup from "./startup.js";
import * as announcements from "./announcements.js";
import * as profile from "./profile.js";
import * as usageEvents from "./usage-events.js";
import * as courseMessages from "./course-messages.js";

const config = JSON.parse(
  document.getElementById("workbench-config").textContent,
);
const context = { config };
const features = [
  feedback,
  cache,
  filterState,
  courseFilter,
  courseColors,
  localAssignments,
  customTodoNotifications,
  filters,
  calendar,
  deadlineCalendar,
  overview,
  interactions,
  search,
  cacheEvents,
  calendarEvents,
  startup,
  announcements,
  profile,
  usageEvents,
  courseMessages,
];

// Register callbacks before initializing state and wiring DOM listeners.
features.forEach((feature) => feature.register(context));
features.forEach((feature) => feature.initialize(context));

// Keep the optional school-login flow out of the normal workbench startup.
if (document.getElementById("serverSsoPanel")) {
  import("./server-sso.js").then((feature) => feature.initialize(context));
}

if (document.getElementById("courseInsightHome")) {
  const load = () => import("../course-insights.js").then(({ initHomeInsights }) => initHomeInsights(context)).catch(() => {});
  if ("requestIdleCallback" in window) window.requestIdleCallback(load, { timeout: 2000 });
  else window.setTimeout(load, 500);
}

// Load the small guide after the workbench is usable, without delaying data or controls.
if (document.getElementById("workbenchTour")) {
  const loadGuide = () => import("./onboarding.js").then((feature) => feature.initialize(context)).catch(() => {});
  if ("requestIdleCallback" in window) window.requestIdleCallback(loadGuide, { timeout: 1500 });
  else window.setTimeout(loadGuide, 300);
}
