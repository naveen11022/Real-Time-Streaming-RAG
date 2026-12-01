import React, { useCallback, useState } from "react";
import { Layout, type NavKey } from "./components/Layout";
import { usePolling } from "./hooks/usePolling";
import { AnalyticsPage } from "./pages/AnalyticsPage";
import { ChatPage } from "./pages/ChatPage";
import { DocumentsPage } from "./pages/DocumentsPage";
import { EventsPage } from "./pages/EventsPage";
import { OverviewPage } from "./pages/OverviewPage";
import { TemporalExplorerPage } from "./pages/TemporalExplorerPage";
import { apiClient } from "./services/api";

export const App: React.FC = () => {
  const [page, setPage] = useState<NavKey>("overview");
  const fetchMetrics = useCallback(() => apiClient.getMetrics(), []);
  const metrics = usePolling(fetchMetrics, 8000);

  return (
    <Layout
      activePage={page}
      onSelect={setPage}
      kbStatus={metrics.data?.knowledge_base_status}
    >
      {page === "overview" && <OverviewPage />}
      {page === "documents" && <DocumentsPage />}
      {page === "events" && <EventsPage />}
      {page === "chat" && <ChatPage />}
      {page === "temporal" && <TemporalExplorerPage />}
      {page === "analytics" && <AnalyticsPage />}
    </Layout>
  );
};

export default App;
