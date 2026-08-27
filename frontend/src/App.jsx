/**
 * App.jsx
 *
 * Root application component. Kept intentionally thin — all dashboard
 * logic, data fetching, and rendering lives in DataWarehouseDashboard.
 * This wrapper is the natural place to add app-level concerns later
 * (routing, auth context, error boundaries) without touching the
 * dashboard itself.
 */

import DataWarehouseDashboard from "./components/DataWarehouseDashboard";

export default function App() {
  return <DataWarehouseDashboard />;
}
