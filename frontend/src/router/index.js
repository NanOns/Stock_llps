import { createRouter, createWebHistory } from "vue-router";
import LimitUpBoard from "../views/LimitUpBoard.vue";
import OperationsCenter from "../views/OperationsCenter.vue";
import OverviewDashboard from "../views/OverviewDashboard.vue";
import SectorsBoard from "../views/SectorsBoard.vue";
import StocksWorkspace from "../views/StocksWorkspace.vue";

export function resolveLegacyHashRoute(hash) {
  const raw = String(hash || "").replace(/^#\/?/, "");
  if (!raw) return null;
  const [path, qs] = raw.split("?");
  const params = new URLSearchParams(qs || "");
  const query = {};
  for (const [k, v] of params.entries()) {
    query[k] = v;
  }
  if (path === "overview") return { path: "/overview", query };
  if (path === "sectors") return { path: "/sectors", query };
  if (path === "limit-up") return { path: "/limit-up", query };
  if (path === "initialize" || path === "daily" || path === "diagnostics") {
    return { path: `/operations/${path}`, query };
  }
  if (path === "stocks") return { path: "/stocks", query };
  return null;
}

const routes = [
  { path: "/", redirect: "/stocks" },
  { path: "/stocks", name: "stocks", component: StocksWorkspace },
  { path: "/sectors", name: "sectors", component: SectorsBoard },
  { path: "/limit-up", name: "limit-up", component: LimitUpBoard },
  { path: "/overview", name: "overview", component: OverviewDashboard },
  {
    path: "/operations/:tab(daily|initialize|diagnostics)?",
    name: "operations",
    component: OperationsCenter,
  },
  { path: "/:pathMatch(.*)*", redirect: "/stocks" },
];

export const router = createRouter({
  history: createWebHistory(),
  routes,
});

export default router;
