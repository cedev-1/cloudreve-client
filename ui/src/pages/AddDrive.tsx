import { Alert, Box, Button, Chip, CircularProgress, Collapse, Container, FormControlLabel, IconButton, InputAdornment, Snackbar, Switch, ToggleButton, ToggleButtonGroup, Tooltip, Typography } from "@mui/material";
import CloseIcon from "@mui/icons-material/Close";
import InfoOutlinedIcon from "@mui/icons-material/InfoOutlined";
import { openUrl } from "@tauri-apps/plugin-opener";
import { open as openDialog } from "@tauri-apps/plugin-dialog";
import { platform } from "@tauri-apps/plugin-os";
import { invoke } from '@tauri-apps/api/core';
import confetti from "canvas-confetti";
import { useCallback, useEffect, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { useParams } from "react-router-dom";
import defaultLogo from "../assets/cloudreve.svg";
import { FilledTextField } from "../common/StyledComponent";
import { fetchSiteIcon, isValidUrl } from "../utils/manifest";
import { generatePKCEPair, randomCryptoString } from "../utils/pkce";
import {
  exchangeTokens,
  isValidationError,
  validateSiteVersion,
  type TokenResponse,
} from "../utils/siteValidation";
import { listen } from '@tauri-apps/api/event';
import { CALLBACK_PATH, CLIENT_ID, SCOPES } from "../utils/constants";

type PageState = "url_input" | "waiting" | "final_setup" | "setting_up" | "success";

// Must match `DriveMode`'s serde snake_case wire format exactly
// (crates/cloudreve-sync/src/drive/mounts.rs).
type DriveModeChoice = "full_mirror" | "on_demand";

interface OAuthCallbackData {
  code: string;
  state: string;
  name: string;
  path: string;
  user_id?: string;
}

// Store PKCE data for use after OAuth redirect
export interface PKCESession {
  codeVerifier: string;
  codeChallenge: string;
  siteUrl: string;
  siteVersion: string;
  siteIcon?: string;
  state?: string;
  callbackData?: OAuthCallbackData;
}

interface AddDriveProps {
  mode?: "add" | "reauthorize";
}

function parseDeeplinkUrl(url: string): OAuthCallbackData | null {
  try {
    // Handle custom protocol: cloudreve://callback/desktop?code=xxx&state=xxx
    const urlObj = new URL(url);
    const code = urlObj.searchParams.get("code");
    const state = urlObj.searchParams.get("state");
    const name = urlObj.searchParams.get("name") || "";
    const path = urlObj.searchParams.get("path") || "";
    const user_id = urlObj.searchParams.get("user_id") || "";
    if (code && state) {
      return { code, state, name, path, user_id };
    }
    return null;
  } catch {
    return null;
  }
}

function buildAuthorizeUrl(siteUrl: string, codeChallenge: string, state: string): string {
  const url = new URL("/session/authorize", siteUrl);
  const params = {
    response_type: "code",
    client_id: CLIENT_ID,
    scope: SCOPES,
    redirect_uri: CALLBACK_PATH,
    code_challenge: codeChallenge,
    code_challenge_method: "S256",
    state: state,
  };
  // Use encodeURIComponent to encode spaces as %20 instead of +
  url.search = Object.entries(params)
    .map(([key, value]) => `${encodeURIComponent(key)}=${encodeURIComponent(value)}`)
    .join("&");
  return url.toString();
}

export default function AddDrive({ mode = "add" }: AddDriveProps) {
  const { t } = useTranslation();
  const { driveId, siteUrl: encodedSiteUrl, driveName: driveNameQuery } = useParams<{ driveId?: string; siteUrl?: string, driveName: string }>();
  const isReauthorize = mode === "reauthorize" && driveId && encodedSiteUrl;
  const decodedSiteUrl = encodedSiteUrl ? decodeURIComponent(encodedSiteUrl) : "";

  const [siteUrl, setSiteUrl] = useState(isReauthorize ? decodedSiteUrl : "");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [snackbarOpen, setSnackbarOpen] = useState(false);
  const [logo, setLogo] = useState(defaultLogo);
  const [authorizeUrl, setAuthorizeUrl] = useState<string | null>(null);
  const [modeDetailsOpen, setModeDetailsOpen] = useState(false);
  const os = platform();
  const tokensRef = useRef<TokenResponse | null>(null);
  // The backend's plain-language reason a drive could not be added (shown
  // on the final step, which the user can retry from).
  const [finishError, setFinishError] = useState("");
  const [pageState, setPageState] = useState<PageState>(isReauthorize ? "url_input" : "url_input");
  const [localPath, setLocalPath] = useState("");
  const [folderNotEmpty, setFolderNotEmpty] = useState(false);
  const [driveMode, setDriveMode] = useState<DriveModeChoice>("full_mirror");
  // An on-demand drive is mounted over its folder and would hide what is in
  // it; a mirror drive merges the files already there with the server's.
  const folderRefused = driveMode === "on_demand" && folderNotEmpty;
  // Mirror drives only: send local deletes and renames to the server. On
  // by default for a new drive; changeable later in Settings › Drives.
  const [propagateDeletes, setPropagateDeletes] = useState(true);
  const [driveName, setDriveName] = useState(driveNameQuery ? decodeURIComponent(driveNameQuery) : "");
  const lastFetchedUrl = useRef<string>("");
  const currentIconUrl = useRef<string | undefined>(undefined);
  const pkceSessionRef = useRef<PKCESession | null>(null);
  const hasInitialized = useRef(false);

  // Listen for deeplink events from OAuth callback
  useEffect(() => {
    // The promise, not its result: a page left before it settled would keep
    // listening, and call the sign-in of the page after it a mismatch.
    const unlisten = listen<string>('deeplink', (event) => {
      console.log("Received deeplink event:", event.payload);

      const callbackData = parseDeeplinkUrl(event.payload);
      if (!callbackData) {
        console.error("Failed to parse deeplink URL:", event.payload);
        return;
      }

      // Verify state matches current session
      if (!pkceSessionRef.current || callbackData.state !== pkceSessionRef.current.state) {
        console.error("State mismatch or no active session", pkceSessionRef.current, callbackData);
        setError(t("addDrive.errors.stateMismatch"));
        setSnackbarOpen(true);
        return;
      }

      // Store the auth code in the session
      pkceSessionRef.current.callbackData = callbackData;

      // Transition to final setup page
      if (callbackData.name) setDriveName(callbackData.name);
      setPageState("final_setup");
    });

    return () => {
      unlisten.then((fn) => fn());
    };
  }, [t]);

  // Fetch site icon when URL changes and is valid
  const handleUrlBlur = () => {
    const trimmedUrl = siteUrl.trim();
    if (!isValidUrl(trimmedUrl) || trimmedUrl === lastFetchedUrl.current) {
      return;
    }

    lastFetchedUrl.current = trimmedUrl;

    fetchSiteIcon(trimmedUrl)
      .then((iconUrl) => {
        if (iconUrl) {
          // Preload the image to ensure it loads successfully
          const img = new Image();
          img.onload = () => {
            setLogo(iconUrl);
            currentIconUrl.current = iconUrl;
          };
          img.onerror = () => {
            console.error("Failed to load site icon:", iconUrl);
            currentIconUrl.current = undefined;
          };
          img.src = iconUrl;
        }
      })
      .catch((err) => {
        console.error("Failed to fetch manifest:", err);
        currentIconUrl.current = undefined;
      });
  };

  // Reset logo when URL is cleared or becomes invalid
  const handleSiteUrlChange = (value: string) => {
    setSiteUrl(value);
    if (!value.trim() || !isValidUrl(value.trim())) {
      setLogo(defaultLogo);
      lastFetchedUrl.current = "";
      currentIconUrl.current = undefined;
    }
  };

  // Shared authorization logic
  const startAuthorization = useCallback(async (urlToAuthorize: string) => {
    setLoading(true);
    setSnackbarOpen(false);

    try {
      // Validate site version first
      const version = await validateSiteVersion(urlToAuthorize);
      console.log("Site version:", version);

      // Generate PKCE pair
      const { codeVerifier, codeChallenge } = await generatePKCEPair();
      // Add "reauthorize:" prefix to state when in reauthorize mode
      const stateValue = isReauthorize
        ? `reauthorize:${randomCryptoString(32)}`
        : randomCryptoString(32);

      // Store PKCE session data for use after OAuth redirect
      pkceSessionRef.current = {
        codeVerifier,
        codeChallenge,
        siteUrl: urlToAuthorize.trim(),
        siteVersion: version,
        siteIcon: currentIconUrl.current,
        state: stateValue,
      };

      // Build and open the authorization URL
      const authUrl = buildAuthorizeUrl(urlToAuthorize.trim(), codeChallenge, stateValue);
      setAuthorizeUrl(authUrl);
      setPageState("waiting");
      await openUrl(authUrl);
    } catch (error) {
      if (isValidationError(error)) {
        setError(t(`addDrive.errors.${error.type}`, error.params));
      } else {
        const message = error instanceof Error ? error.message : String(error);
        setError(t("addDrive.errors.connectionFailed", { message }));
      }
      setSnackbarOpen(true);
    } finally {
      setLoading(false);
    }
  }, [t, isReauthorize]);

  // Auto-start authorization flow when in reauthorize mode
  useEffect(() => {
    if (isReauthorize && !hasInitialized.current) {
      hasInitialized.current = true;
      // Fetch site icon for the reauthorize URL
      fetchSiteIcon(decodedSiteUrl)
        .then((iconUrl) => {
          if (iconUrl) {
            const img = new Image();
            img.onload = () => {
              setLogo(iconUrl);
              currentIconUrl.current = iconUrl;
            };
            img.src = iconUrl;
          }
        })
        .catch((err) => {
          console.error("Failed to fetch manifest:", err);
        });

      // Auto-start the authorization flow
      startAuthorization(decodedSiteUrl);
    }
  }, [isReauthorize, decodedSiteUrl, startAuthorization]);

  // Trigger confetti effect when entering success state
  useEffect(() => {
    if (pageState === "success") {
      confetti({
        particleCount: 100,
        spread: 70,
        origin: { y: 0.6 },
      });
    }
  }, [pageState]);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await startAuthorization(siteUrl);
  };

  const handleOpenAuthorizeUrl = async () => {
    if (authorizeUrl) {
      await openUrl(authorizeUrl);
    }
  };

  const handleBack = () => {
    setAuthorizeUrl(null);
    setPageState("url_input");
    setLocalPath("");
    setFolderNotEmpty(false);
    setDriveMode("full_mirror");
    tokensRef.current = null;
    setFinishError("");
    pkceSessionRef.current = null;
  };

  const handleCloseSnackbar = () => {
    setSnackbarOpen(false);
  };

  const checkDirEmpty = async (path: string) => {
    try {
      const empty = await invoke<boolean>('is_dir_empty', { path });
      setFolderNotEmpty(!empty);
    } catch {
      setFolderNotEmpty(false);
    }
  };

  const handleBrowseFolder = async () => {
    const selected = await openDialog({
      directory: true,
      multiple: false,
      title: t("addDrive.selectFolder"),
    });
    if (selected) {
      setLocalPath(selected);
      await checkDirEmpty(selected);
    }
  };

  const handleFinish = async (e: React.FormEvent) => {
    e.preventDefault();
    setFinishError("");
    setPageState("setting_up");

    // The authorization code is single-use: keep the tokens, so a failed
    // add (e.g. on-demand mode needing FUSE) can be retried from this same
    // step after fixing the cause, without signing in again.
    let tokens: TokenResponse;
    try {
      tokens = tokensRef.current ?? await exchangeTokens(
        pkceSessionRef.current!.siteUrl,
        pkceSessionRef.current!.callbackData!.code,
        pkceSessionRef.current!.codeVerifier
      );
      tokensRef.current = tokens;
    } catch (error) {
      if (isValidationError(error)) {
        setError(t(`addDrive.errors.${error.type}`, error.params));
      } else {
        const message = error instanceof Error ? error.message : String(error);
        setError(t("addDrive.errors.connectionFailed", { message }));
      }
      setPageState("final_setup");
      setSnackbarOpen(true);
      return;
    }

    // Clean the site URL to only include origin (no path or trailing slash)
    const cleanSiteUrl = new URL(pkceSessionRef.current!.siteUrl).origin;

    try {
      await invoke('add_drive', {
        config: {
          site_url: cleanSiteUrl,
          access_token: tokens.access_token,
          refresh_token: tokens.refresh_token,
          access_token_expires: tokens.expires_in,
          refresh_token_expires: tokens.refresh_token_expires_in,
          drive_name: driveName,
          local_path: localPath,
          remote_path: pkceSessionRef.current!.callbackData!.path,
          user_id: pkceSessionRef.current!.callbackData!.user_id || "",
          drive_id: isReauthorize ? driveId : undefined,
          mode: driveMode,
          propagate_deletes: driveMode === "full_mirror" && propagateDeletes,
        }
      });
      // Success - switch to success state
      setPageState("success");
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      setFinishError(message);
      setPageState("final_setup");
    }
  }

  const handleOpenDriveAndClose = async () => {
    await invoke("open_folder_and_close_window", { path: localPath, label: "add-drive" });
  }

  return (
    <Container maxWidth="sm" sx={{ bgcolor: "background.paper", minHeight: "100vh", position: "relative" }}>
      <IconButton
        onClick={() => invoke("close_window", { label: "add-drive" })}
        sx={{
          position: "absolute",
          top: 8,
          right: 8,
          zIndex: 10,
          color: "text.secondary",
        }}
        size="small"
      >
        <CloseIcon fontSize="small" />
      </IconButton>
      <Box
        sx={{
          minHeight: "100vh",
          display: "flex",
          flexDirection: "column",
          justifyContent: "center",
          alignItems: "center",
          py: 4,
        }}
      >
        <Box
          sx={{
            p: 4,
            py: 2,
            width: "100%",
            display: "flex",
            flexDirection: "column",
            alignItems: "center",
            gap: 1,
            borderRadius: 3,
          }}
        >
          {pageState !== "setting_up" && pageState !== "success" && <Box
            component="img"
            src={logo}
            alt="Cloudreve"
            sx={{
              width: 120,
              height: "auto",
              mb: 2,
            }}
          />}

          {pageState === "success" ? (
            // Success state - all done!
            <>
              <Typography
                variant="h1"
                sx={{ fontSize: 64, mt: 2 }}
              >
                🎉
              </Typography>
              <Typography
                sx={{ mt: 2, fontWeight: 500, textAlign: "center" }}
                variant="h5"
                component="h1"
              >
                {isReauthorize ? t("addDrive.reauthorizeSuccessTitle") : t("addDrive.successTitle")}
              </Typography>

              <Box
                sx={{
                  width: "100%",
                  display: "flex",
                  flexDirection: "column",
                  gap: 2,
                  mt: 2,
                }}
              >
                {isReauthorize ? (
                  <Button
                    variant="contained"
                    size="large"
                    fullWidth
                    onClick={() => invoke("close_window", { label: "add-drive" })}
                  >
                    {t("addDrive.close")}
                  </Button>
                ) : (
                  <Button
                    variant="contained"
                    size="large"
                    fullWidth
                    onClick={handleOpenDriveAndClose}
                  >
                    {t("addDrive.openDrive", { name: driveName })}
                  </Button>
                )}
              </Box>
            </>
          ) : pageState === "setting_up" ? (
            // Setting up state - loading indicator
            <>
              <CircularProgress size={48} sx={{ mt: 2 }} />
              <Typography
                sx={{ mt: 2, fontWeight: 500, textAlign: "center" }}
                variant="h6"
                component="h1"
              >
                {t("addDrive.settingUp")}
              </Typography>
            </>
          ) : pageState === "final_setup" ? (
            // Final setup state - local path input (hidden in reauthorize mode)
            <>
              <Typography
                sx={{ mt: 2, fontWeight: 500 }}
                variant="h5"
                component="h1"
              >
                {isReauthorize ? t("addDrive.reauthorizeTitle") : t("addDrive.finalSetupTitle")}
              </Typography>

              <Typography
                variant="body2"
                color="text.secondary"
                sx={{ textAlign: "center" }}
              >
                {isReauthorize ? t("addDrive.reauthorizeDescription") : t("addDrive.finalSetupDescription")}
              </Typography>

              <Box
                component="form"
                onSubmit={handleFinish}
                sx={{
                  width: "100%",
                  display: "flex",
                  flexDirection: "column",
                  gap: 2,
                  mt: 2,
                }}
              >
                <FilledTextField
                  disabled={mode === "reauthorize"}
                  fullWidth
                  autoComplete="off"
                  label={t("addDrive.localDriveName")}
                  value={driveName}
                  onChange={(e) => setDriveName(e.target.value)}
                  variant="filled"
                  required
                />

                {!isReauthorize && (
                  <>
                    <Box sx={{ width: "100%" }}>
                      <Typography variant="body2" color="text.secondary" sx={{ mb: 1 }}>
                        {t("addDrive.modeChoice.title")}
                      </Typography>
                      <ToggleButtonGroup
                        value={driveMode}
                        exclusive
                        fullWidth
                        size="small"
                        onChange={(_, value: DriveModeChoice | null) => value && setDriveMode(value)}
                      >
                        <ToggleButton value="full_mirror">
                          {t("addDrive.modeChoice.mirror")}
                        </ToggleButton>
                        <ToggleButton value="on_demand">
                          {t("addDrive.modeChoice.onDemand")}{" "}
                          <Chip
                            component="span"
                            label={t("addDrive.modeChoice.beta")}
                            size="small"
                            color="warning"
                            variant="outlined"
                            sx={{ ml: 0.75, height: 18, fontSize: 10, cursor: "inherit" }}
                          />
                        </ToggleButton>
                      </ToggleButtonGroup>
                      <Box sx={{ mt: 0.75, display: "flex", alignItems: "flex-start", gap: 0.5 }}>
                        <Typography variant="caption" color="text.secondary" sx={{ flex: 1 }}>
                          {driveMode === "on_demand"
                            ? t("addDrive.modeChoice.onDemandHint")
                            : t("addDrive.modeChoice.mirrorHint")}
                        </Typography>
                        <Tooltip title={t("addDrive.modeChoice.learnMore")}>
                          <IconButton
                            size="small"
                            aria-label={t("addDrive.modeChoice.learnMore")}
                            aria-expanded={modeDetailsOpen}
                            onClick={() => setModeDetailsOpen((open) => !open)}
                            sx={{ p: 0.25, mt: -0.25 }}
                          >
                            <InfoOutlinedIcon
                              fontSize="small"
                              color={modeDetailsOpen ? "primary" : "action"}
                            />
                          </IconButton>
                        </Tooltip>
                      </Box>
                      {driveMode === "full_mirror" && (
                        <Box sx={{ mt: 1 }}>
                          <FormControlLabel
                            control={
                              <Switch
                                size="small"
                                checked={propagateDeletes}
                                onChange={(e) => setPropagateDeletes(e.target.checked)}
                              />
                            }
                            label={
                              <Typography variant="body2">
                                {t("addDrive.modeChoice.propagateDeletes")}
                              </Typography>
                            }
                          />
                          <Typography variant="caption" color="text.secondary" component="div">
                            {t("addDrive.modeChoice.propagateDeletesHint")}
                          </Typography>
                        </Box>
                      )}
                      {driveMode === "on_demand" && (
                        <Typography
                          variant="caption"
                          color="warning.main"
                          sx={{ mt: 0.5, display: "block" }}
                        >
                          {t("addDrive.modeChoice.betaWarning")}
                        </Typography>
                      )}
                      <Collapse in={modeDetailsOpen}>
                        <Typography
                          variant="caption"
                          color="text.secondary"
                          sx={{ mt: 0.5, display: "block" }}
                        >
                          {driveMode === "on_demand"
                            ? t("addDrive.modeChoice.onDemandDetails")
                            : t("addDrive.modeChoice.mirrorDetails")}
                        </Typography>
                        {driveMode === "full_mirror" && (
                          <Typography
                            variant="caption"
                            color="text.secondary"
                            sx={{ mt: 0.5, display: "block" }}
                          >
                            {t("addDrive.modeChoice.propagateDeletesDetails")}
                          </Typography>
                        )}
                        {driveMode === "on_demand" && (os === "macos" || os === "linux") && (
                          <Typography
                            variant="caption"
                            color="text.secondary"
                            sx={{ mt: 0.5, display: "block" }}
                          >
                            {os === "macos"
                              ? t("addDrive.modeChoice.macNote")
                              : t("addDrive.modeChoice.linuxNote")}
                          </Typography>
                        )}
                        <Typography
                          variant="caption"
                          color="text.secondary"
                          sx={{ mt: 0.5, display: "block", fontStyle: "italic" }}
                        >
                          {t("addDrive.modeChoice.fixedNote")}
                        </Typography>
                      </Collapse>
                    </Box>

                    <FilledTextField
                      fullWidth
                      autoComplete="off"
                      label={t("addDrive.localPath")}
                      placeholder={t("addDrive.localPathPlaceholder")}
                      value={localPath}
                      onChange={(e) => {
                        setLocalPath(e.target.value);
                        setFolderNotEmpty(false);
                      }}
                      onBlur={() => localPath && checkDirEmpty(localPath)}
                      variant="filled"
                      required
                      slotProps={{
                        input: {
                          endAdornment: (
                            <InputAdornment position="end">
                              <Button
                                onClick={handleBrowseFolder}
                                size="small"
                              >
                                {t("addDrive.browse")}
                              </Button>
                            </InputAdornment>
                          ),
                        },
                      }}
                    />
                    {folderRefused && (
                      <Alert severity="error" sx={{ mt: -1 }}>
                        {t("addDrive.folderNotEmpty")}
                      </Alert>
                    )}
                    {driveMode === "full_mirror" && folderNotEmpty && (
                      <Alert severity="info" sx={{ mt: -1 }}>
                        {t("addDrive.folderWillMerge")}
                      </Alert>
                    )}
                  </>
                )}

                {finishError && (
                  <Alert severity="error" sx={{ width: "100%" }}>
                    {finishError}
                  </Alert>
                )}

                <Button
                  type="submit"
                  variant="contained"
                  size="large"
                  fullWidth
                  disabled={folderRefused}
                >
                  {isReauthorize ? t("addDrive.reauthorizeConfirm") : t("addDrive.finish")}
                </Button>

                <Button
                  variant="text"
                  size="large"
                  fullWidth
                  onClick={handleBack}
                >
                  {t("addDrive.back")}
                </Button>
              </Box>
            </>
          ) : pageState === "waiting" ? (
            // Waiting for sign-in state
            <>
              <Typography
                sx={{ mt: 2, fontWeight: 500 }}
                variant="h5"
                component="h1"
              >
                {t("addDrive.waitingTitle")}
              </Typography>

              <Typography
                variant="body2"
                color="text.secondary"
                sx={{ textAlign: "center" }}
              >
                {t("addDrive.waitingDescription")}
              </Typography>

              <Box
                sx={{
                  width: "100%",
                  display: "flex",
                  flexDirection: "column",
                  gap: 2,
                  mt: 2,
                }}
              >
                <Button
                  variant="contained"
                  size="large"
                  fullWidth
                  onClick={handleOpenAuthorizeUrl}
                >
                  {t("addDrive.reopenBrowser")}
                </Button>

                <Button
                  variant="text"
                  size="large"
                  fullWidth
                  onClick={handleBack}
                >
                  {t("addDrive.back")}
                </Button>
              </Box>
            </>
          ) : (
            // Initial URL input state
            <>
              <Typography
                sx={{ mt: 2, fontWeight: 500 }}
                variant="h5"
                component="h1"
              >
                {t("addDrive.title")}
              </Typography>

              <Typography
                variant="body2"
                color="text.secondary"
                sx={{ textAlign: "center" }}
              >
                {t("addDrive.description")}
              </Typography>

              <Box
                component="form"
                onSubmit={handleSubmit}
                sx={{
                  width: "100%",
                  display: "flex",
                  flexDirection: "column",
                  gap: 2,
                  mt: 2,
                }}
              >
                <FilledTextField
                  fullWidth
                  autoComplete="off"
                  slotProps={{
                    input: {
                      readOnly: loading,
                    },
                  }}
                  label={t("addDrive.siteUrl")}
                  placeholder={t("addDrive.siteUrlPlaceholder")}
                  value={siteUrl}
                  onChange={(e) => handleSiteUrlChange(e.target.value)}
                  onBlur={handleUrlBlur}
                  variant="filled"
                  type="url"
                  required
                />

                <Button
                  type="submit"
                  variant="contained"
                  size="large"
                  loading={loading}
                  fullWidth
                >
                  {t("addDrive.connect")}
                </Button>
              </Box>
            </>
          )}
        </Box>
      </Box>
      <Snackbar
        open={snackbarOpen}
        autoHideDuration={6000}
        onClose={handleCloseSnackbar}
        message={error}
      />
    </Container>
  );
}
