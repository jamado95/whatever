import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { applyTheme, readTheme } from "@/app/theme";
import "./index.css";

applyTheme(document.documentElement, readTheme(localStorage));

const root = document.getElementById("root");
if (!root) throw new Error("no #root element");

createRoot(root).render(
  <StrictMode>
    <main className="p-6">whatever</main>
  </StrictMode>,
);
