import React from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter } from "react-router-dom";

import App from "./App";
import { routerBasename } from "./lib/base-path";
import { BeaconProvider } from "./lib/beacon-context";
import { AppQueryProvider } from "./lib/query-provider";
import { ThemeProvider } from "./lib/theme";
import "./index.css";
import "./themes.css";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <ThemeProvider>
      <BrowserRouter basename={routerBasename()}>
        <BeaconProvider>
          <AppQueryProvider>
            <App />
          </AppQueryProvider>
        </BeaconProvider>
      </BrowserRouter>
    </ThemeProvider>
  </React.StrictMode>,
);
