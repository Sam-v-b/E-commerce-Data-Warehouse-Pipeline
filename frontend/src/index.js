/**
 * index.js — CRA entry point.
 *
 * Mounts the React application into the #root element defined in
 * public/index.html using the React 18 createRoot API.
 */

import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";

const container = document.getElementById("root");
const root = ReactDOM.createRoot(container);

root.render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
