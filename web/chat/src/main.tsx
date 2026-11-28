import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { ConfigProvider } from "@lobehub/ui";
import * as motion from "motion/react-m";
import "@fontsource-variable/dm-sans/wght.css";
import "@lobehub/ui/global.css";
import "@lobehub/ui/theme.css";
import "@lobehub/ui/css/Button.css";
import "./styles.css";
import { Workspace } from "./workspace";

document.documentElement.dataset.theme = "dark";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <ConfigProvider motion={motion} locale="zh-CN" enableCustomFonts={false}>
      <Workspace />
    </ConfigProvider>
  </StrictMode>,
);
