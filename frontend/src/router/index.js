import { createRouter, createWebHistory } from "vue-router";
import FactorLabWorkspace from "../views/FactorLabWorkspace.vue";
import LimitUpBoard from "../views/LimitUpBoard.vue";
import OperationsCenter from "../views/OperationsCenter.vue";
import OverviewDashboard from "../views/OverviewDashboard.vue";
import SectorsBoard from "../views/SectorsBoard.vue";
import StocksWorkspace from "../views/StocksWorkspace.vue";
import WatchPoolView from "../views/WatchPoolView.vue";

const routes = [
  { path: "/", redirect: "/stocks" },
  { path: "/stocks", name: "stocks", component: StocksWorkspace },
  { path: "/focus", name: "focus", component: WatchPoolView },
  { path: "/sectors", name: "sectors", component: SectorsBoard },
  { path: "/limit-up", name: "limit-up", component: LimitUpBoard },
  { path: "/overview", name: "overview", component: OverviewDashboard },
  { path: "/factors", name: "factors", component: FactorLabWorkspace },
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
