import { Suspense, useMemo } from "react";
import {
  ThemeProvider,
  CssBaseline,
  Box,
  useMediaQuery,
} from "@mui/material";
import { Routes, Route, HashRouter, useLocation } from "react-router-dom";
import "@fontsource/roboto/300.css";
import "@fontsource/roboto/400.css";
import "@fontsource/roboto/500.css";
import "@fontsource/roboto/700.css";
import "./i18n";
import { createAppTheme } from "./theme";
import AddDrive from "./pages/AddDrive";
import Popup from "./pages/popup";
import Settings from "./pages/settings";

function LoadingFallback() {
  return (
    <Box
      sx={{
        display: "flex",
        justifyContent: "center",
        alignItems: "center",
        height:"80vh"
      }}
    >
    </Box>
  );
}

// The app can send the open window to another route ("Reauthorize" on a
// drive): each request starts over, with nothing left of the previous one.
function DriveWindow({ mode }: { mode?: "add" | "reauthorize" }) {
  const { pathname, search } = useLocation();
  return <AddDrive key={pathname + search} mode={mode} />;
}

function App() {
  const prefersDarkMode = useMediaQuery("(prefers-color-scheme: dark)");
  const theme = useMemo(
    () => createAppTheme(prefersDarkMode ? "dark" : "light"),
    [prefersDarkMode]
  );

  return (
    <Suspense fallback={<LoadingFallback />}>
      <ThemeProvider theme={theme}>
        <CssBaseline enableColorScheme />
        <HashRouter>
          <Routes>
            <Route path="/add-drive" element={<DriveWindow />} />
            <Route path="/reauthorize/:driveId/:siteUrl/:driveName" element={<DriveWindow mode="reauthorize" />} />
            <Route path="/popup" element={<Popup />} />
            <Route path="/settings" element={<Settings />} />
          </Routes>
        </HashRouter>
      </ThemeProvider>
    </Suspense>
  );
}

export default App;
