import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { busySummary, emptySummary, photosDrive, workDrive } from "./fixtures";
import { LANGUAGES, renderApp } from "./render";
import { callsTo, emitEvent, focusWindow, mockCommands } from "./tauri";

// What the user reads, written down per language (not looked up in the
// translation files: a key that stops resolving must fail here).
const S = {
  "en-US": {
    all: "All",
    newDrive: "New Drive",
    mirror: "Download everything",
    onDemand: "Files on demand",
    beta: "Beta",
    conflicts: "Conflicts",
    syncing: "Syncing",
    recent: "Recent",
    waiting: "Waiting...",
    fiveMinutesAgo: "5 minutes ago",
    modifiedBoth: "Modified on both sides",
    resolve: "Resolve",
    resolveFailed: "Could not resolve this conflict: disk full",
    keepLocal: "Keep local version",
    keepLocalHint: "Overwrites the server file",
    keepRemote: "Keep server version",
    keepBoth: "Keep both",
    conflictsStatus: "1 file(s) need your attention",
    pendingUploads: "3 file(s) waiting to upload",
    noActivity: "No recent activity",
    upToDate: "Your files are up to date.",
    preparing: "Preparing sync...",
    syncingStatus: "Syncing 2 file(s)...",
    offline: "Offline — pending changes will sync when reconnected",
    mountFailed: "\"Work\" is not available",
    uploadProblem: "Changes on \"Work\" are not uploading",
    retry: "Retry",
    pause: "Pause sync",
    resume: "Resume sync",
    paused: "Sync paused",
    somePaused: "Sync paused on 1 drive(s)",
    pauseFailed: "\"Photos\" could not be paused: watcher busy",
    resumeFailed: "\"Photos\" could not be resumed: watcher busy",
    retryFailed: "\"Work\" could not be resumed: Drive not found: drive-work",
    loading: "Loading...",
    statusUnavailable: "Can't check the status of your files. Trying again...",
    driveUnavailable: "1 drive(s) not available",
    signInAgain: "Sign in again to sync 1 drive(s)",
    credentialExpired: "\"Work\" needs you to sign in again. Nothing syncs until then.",
    reauthorize: "Reauthorize",
    uploadsBlocked: "Some changes are not uploading",
  },
  fr: {
    all: "Tous",
    newDrive: "Nouveau disque",
    mirror: "Tout télécharger",
    onDemand: "Fichiers à la demande",
    beta: "Bêta",
    conflicts: "Conflits",
    syncing: "Synchronisation",
    recent: "Récent",
    waiting: "En attente...",
    fiveMinutesAgo: "Il y a 5 minutes",
    modifiedBoth: "Modifié des deux côtés",
    resolve: "Résoudre",
    resolveFailed: "Impossible de résoudre ce conflit : disk full",
    keepLocal: "Garder la version locale",
    keepLocalHint: "Écrase le fichier sur le serveur",
    keepRemote: "Garder la version du serveur",
    keepBoth: "Garder les deux",
    conflictsStatus: "1 fichier(s) nécessitent votre attention",
    pendingUploads: "3 fichier(s) en attente d'envoi",
    noActivity: "Aucune activité récente",
    upToDate: "Vos fichiers sont à jour.",
    preparing: "Préparation de la synchronisation...",
    syncingStatus: "Synchronisation de 2 fichier(s)...",
    offline: "Hors ligne — les modifications seront synchronisées à la reconnexion",
    mountFailed: "« Work » est indisponible",
    uploadProblem: "Les modifications sur « Work » ne sont pas envoyées",
    retry: "Réessayer",
    pause: "Mettre la synchronisation en pause",
    resume: "Reprendre la synchronisation",
    paused: "Synchronisation en pause",
    somePaused: "Synchronisation en pause sur 1 disque(s)",
    pauseFailed: "« Photos » n'a pas pu être mis en pause : watcher busy",
    resumeFailed: "« Photos » n'a pas pu reprendre : watcher busy",
    retryFailed: "« Work » n'a pas pu reprendre : Drive not found: drive-work",
    loading: "Chargement...",
    statusUnavailable: "Impossible de vérifier l'état de vos fichiers. Nouvel essai...",
    driveUnavailable: "1 disque(s) indisponible(s)",
    signInAgain: "Reconnectez-vous pour synchroniser 1 disque(s)",
    credentialExpired: "« Work » demande de vous reconnecter. Rien n'est synchronisé d'ici là.",
    reauthorize: "Réautoriser",
    uploadsBlocked: "Certaines modifications ne sont pas envoyées",
  },
};

describe.each(LANGUAGES)("popup (%s)", (lng) => {
  const s = S[lng];

  it("lists conflicts, transfers and recent files with their state", async () => {
    mockCommands({ get_status_summary: () => busySummary(), resolve_conflict: () => null });
    const { user } = await renderApp("/popup", lng);

    expect(await screen.findByText("beach.jpg")).toBeInTheDocument();
    // Drive chips: one per drive, with its mode (on-demand marked Beta) and
    // pending uploads.
    const chips = screen
      .getAllByRole("button")
      .filter((b) => b.classList.contains("MuiChip-root"))
      .map((b) => b.textContent);
    expect(chips).toEqual([
      s.all,
      photosDrive.name + s.mirror,
      workDrive.name + s.onDemand + s.beta + "3",
      s.newDrive,
    ]);
    expect(screen.getByTitle(s.pendingUploads)).toHaveTextContent("3");

    expect(screen.getByText(s.conflicts)).toBeInTheDocument();
    expect(screen.getByText(s.recent)).toBeInTheDocument();
    // Upload in progress: live byte counts; download not started: waiting.
    expect(screen.getByText("2 MB / 4 MB - 512 KB/s")).toBeInTheDocument();
    expect(screen.getByText("report.pdf")).toBeInTheDocument();
    expect(screen.getByText(s.waiting)).toBeInTheDocument();
    expect(screen.getAllByRole("progressbar")).toHaveLength(2);
    // Finished: relative time and parent folder; failed: the reason.
    expect(screen.getByText("rome.jpg")).toBeInTheDocument();
    expect(screen.getByText(s.fiveMinutesAgo)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Trips" })).toBeInTheDocument();
    expect(screen.getByText("File is larger than the 3072 MB limit")).toBeInTheDocument();
    // Conflicts win the footer.
    expect(screen.getByText(s.conflictsStatus)).toBeInTheDocument();

    expect(screen.getByText("budget.xlsx")).toBeInTheDocument();
    expect(screen.getByText(s.modifiedBoth)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.resolve }));
    const menu = await screen.findByRole("menu");
    expect(within(menu).getByText(s.keepLocal)).toBeInTheDocument();
    expect(within(menu).getByText(s.keepLocalHint)).toBeInTheDocument();
    expect(within(menu).getByText(s.keepRemote)).toBeInTheDocument();
    await user.click(within(menu).getByText(s.keepBoth));
    await waitFor(() =>
      expect(callsTo("resolve_conflict")).toEqual([
        {
          driveId: photosDrive.id,
          localPath: "/Users/alice/Photos/Budget/budget.xlsx",
          resolution: "keep_both",
        },
      ])
    );
  });

  it("shows the transfer count when there is no conflict", async () => {
    mockCommands({ get_status_summary: () => ({ ...busySummary(), conflicts: [] }) });
    await renderApp("/popup", lng);
    expect(await screen.findByText(s.syncingStatus)).toBeInTheDocument();
    // "Syncing" heads the transfer list too.
    expect(screen.getAllByText(s.syncing).length).toBeGreaterThan(0);
  });

  it("says the files are up to date when nothing happens", async () => {
    mockCommands({ get_status_summary: () => emptySummary() });
    await renderApp("/popup", lng);
    expect(await screen.findByText(s.noActivity)).toBeInTheDocument();
    expect(screen.getByText(s.upToDate)).toBeInTheDocument();
  });

  it("says the first sync is being prepared", async () => {
    mockCommands({ get_status_summary: () => emptySummary({ has_ever_synced: false }) });
    await renderApp("/popup", lng);
    expect(await screen.findByText(s.preparing)).toBeInTheDocument();
  });

  it("explains a drive that could not be mounted, with a Retry, and stuck uploads", async () => {
    mockCommands({
      get_status_summary: () =>
        emptySummary({
          mount_errors: { [workDrive.id]: "The folder is in use by another program." },
          upload_problems: { [workDrive.id]: "Your storage is full." },
        }),
      resume_sync: () => null,
    });
    const { user } = await renderApp("/popup", lng);

    const mountAlert = (await screen.findByText(s.mountFailed)).closest("[role=alert]") as HTMLElement;
    expect(within(mountAlert).getByText("The folder is in use by another program.")).toBeInTheDocument();
    const uploadAlert = screen.getByText(s.uploadProblem).closest("[role=alert]") as HTMLElement;
    expect(within(uploadAlert).getByText("Your storage is full.")).toBeInTheDocument();

    await user.click(within(mountAlert).getByRole("button", { name: s.retry }));
    await waitFor(() => expect(callsTo("resume_sync")).toEqual([{ driveId: workDrive.id }]));
  });

  it("does not miss a change signalled while it is still loading", async () => {
    let release!: () => void;
    const firstAnswer = new Promise<void>((resolve) => (release = resolve));
    let answers = 0;
    mockCommands({
      get_status_summary: async () => {
        answers += 1;
        if (answers === 1) {
          await firstAnswer;
          return emptySummary();
        }
        return emptySummary({ has_ever_synced: false });
      },
    });
    await renderApp("/popup", lng);
    await waitFor(() => expect(callsTo("get_status_summary")).toHaveLength(1));
    emitEvent("SummaryChanged", null);
    emitEvent("SummaryChanged", null);
    // Coalesced: no second request while the first is in flight...
    expect(callsTo("get_status_summary")).toHaveLength(1);
    release();
    // ...then exactly one more, whose answer is what stays on screen.
    expect(await screen.findByText(s.preparing)).toBeInTheDocument();
    expect(callsTo("get_status_summary")).toHaveLength(2);
  });

  it("says when the connection is lost", async () => {
    mockCommands({ get_status_summary: () => emptySummary() });
    await renderApp("/popup", lng);
    await screen.findByText(s.upToDate);
    emitEvent("ConnectionStatusChanged", { type: "ConnectionStatusChanged", data: { connected: false } });
    expect(await screen.findByText(s.offline)).toBeInTheDocument();
  });

  it("pauses every drive, then offers to resume", async () => {
    let paused: string[] = [];
    mockCommands({
      get_status_summary: () => emptySummary({ paused_drives: paused }),
      pause_sync: (args) => {
        paused = [...paused, args!.driveId as string];
        return null;
      },
    });
    const { user } = await renderApp("/popup", lng);
    await user.click(await screen.findByTitle(s.pause));
    expect(callsTo("pause_sync")).toEqual([{ driveId: photosDrive.id }, { driveId: workDrive.id }]);
    expect(await screen.findByText(s.paused)).toBeInTheDocument();
    expect(screen.getByTitle(s.resume)).toBeInTheDocument();
  });

  // With "fast popup launch" (the default) closing the popup only hides it:
  // the same page comes back later, over whatever it last showed.
  it("asks again each time it is shown", async () => {
    let waiting = 0;
    mockCommands({
      get_status_summary: () => emptySummary({ pending_uploads: { [workDrive.id]: waiting } }),
    });
    await renderApp("/popup", lng);
    await screen.findByText(s.noActivity);
    expect(screen.queryByTitle(s.pendingUploads)).not.toBeInTheDocument();

    waiting = 3;
    act(() => focusWindow(true));
    expect(await screen.findByTitle(s.pendingUploads)).toBeInTheDocument();

    // Some window managers show a window without focusing it.
    waiting = 0;
    act(() => void document.dispatchEvent(new Event("visibilitychange")));
    await waitFor(() => expect(screen.queryByTitle(s.pendingUploads)).not.toBeInTheDocument());
  });

  it.each([
    ["files waiting to upload", { pending_uploads: { [workDrive.id]: 3 } }, "pendingUploads"],
    [
      "uploads that keep failing",
      { pending_uploads: { [workDrive.id]: 3 }, upload_problems: { [workDrive.id]: "Your storage is full." } },
      "uploadsBlocked",
    ],
    ["a drive that is not mounted", { mount_errors: { [workDrive.id]: "The folder is in use." } }, "driveUnavailable"],
    ["an expired sign-in", { expired_drives: [workDrive.id] }, "signInAgain"],
    ["an unreachable server", { online: false }, "offline"],
    ["a paused drive among others", { paused_drives: [workDrive.id] }, "somePaused"],
  ] as const)("does not say up to date over %s", async (_what, state, expected) => {
    mockCommands({ get_status_summary: () => emptySummary(state) });
    await renderApp("/popup", lng);
    expect(await screen.findByText(s[expected])).toBeInTheDocument();
    expect(screen.queryByText(s.upToDate)).not.toBeInTheDocument();
  });

  it("speaks only of the selected drive", async () => {
    mockCommands({ get_status_summary: () => emptySummary({ pending_uploads: { [workDrive.id]: 3 } }) });
    const { user } = await renderApp("/popup", lng);
    await screen.findByText(s.pendingUploads);
    await user.click(screen.getByText(photosDrive.name));
    expect(await screen.findByText(s.upToDate)).toBeInTheDocument();
    await user.click(screen.getByText(workDrive.name));
    expect(await screen.findByText(s.pendingUploads)).toBeInTheDocument();
  });

  it("offers to sign in again to a drive whose sign-in expired", async () => {
    mockCommands({
      get_status_summary: () => emptySummary({ expired_drives: [workDrive.id] }),
      show_reauthorize_window: () => null,
    });
    const { user } = await renderApp("/popup", lng);
    const alert = (await screen.findByText(s.credentialExpired)).closest("[role=alert]") as HTMLElement;
    await user.click(within(alert).getByRole("button", { name: s.reauthorize }));
    expect(callsTo("show_reauthorize_window")).toEqual([
      { driveId: workDrive.id, siteUrl: workDrive.instance_url, driveName: workDrive.name },
    ]);
  });

  // The app answers with an error until its drives are loaded.
  it("does not say up to date when it cannot know, and recovers by itself", async () => {
    let ready = false;
    mockCommands({
      get_status_summary: () => {
        if (!ready) throw "App not yet initialized";
        return emptySummary();
      },
    });
    await renderApp("/popup", lng);
    expect(await screen.findByText(s.statusUnavailable)).toBeInTheDocument();
    expect(screen.queryByText(s.upToDate)).not.toBeInTheDocument();
    ready = true;
    expect(await screen.findByText(s.upToDate, {}, { timeout: 6000 })).toBeInTheDocument();
    expect(screen.queryByText(s.statusUnavailable)).not.toBeInTheDocument();
  });

  it("does not say up to date before the first answer", async () => {
    mockCommands({ get_status_summary: () => new Promise(() => {}) });
    await renderApp("/popup", lng);
    expect((await screen.findAllByText(s.loading)).length).toBeGreaterThan(0);
    expect(screen.queryByText(s.upToDate)).not.toBeInTheDocument();
  });

  it("pauses or resumes the other drives when one fails, and says which", async () => {
    let paused: string[] = [];
    const flip = (next: () => string[]) => (args: Record<string, unknown> | undefined) => {
      if (args!.driveId === photosDrive.id) throw "watcher busy";
      paused = next();
      return null;
    };
    mockCommands({
      get_status_summary: () => emptySummary({ paused_drives: paused }),
      pause_sync: flip(() => [workDrive.id]),
      resume_sync: flip(() => []),
    });
    const { user } = await renderApp("/popup", lng);
    await user.click(await screen.findByTitle(s.pause));
    expect(await screen.findByText(s.pauseFailed)).toBeInTheDocument();
    expect(await screen.findByText(s.somePaused)).toBeInTheDocument();
    expect(callsTo("pause_sync")).toEqual([{ driveId: photosDrive.id }, { driveId: workDrive.id }]);

    paused = [photosDrive.id, workDrive.id];
    act(() => focusWindow(true));
    await user.click(await screen.findByTitle(s.resume));
    expect(await screen.findByText(s.resumeFailed)).toBeInTheDocument();
    expect(screen.queryByText(s.pauseFailed)).not.toBeInTheDocument();
    expect(callsTo("resume_sync")).toEqual([{ driveId: photosDrive.id }, { driveId: workDrive.id }]);
  });

  it("says why a Retry failed, once", async () => {
    let error = "Drive not found: drive-work";
    const reason = "The folder is in use by another program.";
    mockCommands({
      get_status_summary: () => emptySummary({ mount_errors: { [workDrive.id]: reason } }),
      resume_sync: () => {
        throw error;
      },
    });
    const { user } = await renderApp("/popup", lng);
    const retry = await screen.findByRole("button", { name: s.retry });
    await user.click(retry);
    expect(await screen.findByText(s.retryFailed)).toBeInTheDocument();

    // Usually the reason already on screen: not repeated.
    error = reason;
    await user.click(retry);
    await waitFor(() => expect(screen.queryByText(s.retryFailed)).not.toBeInTheDocument());
    expect(callsTo("resume_sync")).toHaveLength(2);
    expect(screen.getAllByText(reason, { exact: false })).toHaveLength(1);
  });

  it("says why a conflict could not be resolved, and lets the user try again", async () => {
    let fail = true;
    mockCommands({
      get_status_summary: () => (fail ? busySummary() : { ...busySummary(), conflicts: [] }),
      resolve_conflict: () => {
        if (fail) throw "disk full";
        return null;
      },
    });
    const { user } = await renderApp("/popup", lng);
    const keepBoth = async () => {
      await user.click(await screen.findByRole("button", { name: s.resolve }));
      await user.click(within(await screen.findByRole("menu")).getByText(s.keepBoth));
    };
    await keepBoth();
    expect(await screen.findByText(s.resolveFailed)).toBeInTheDocument();
    expect(screen.getByText("budget.xlsx")).toBeInTheDocument();

    fail = false;
    await waitFor(() => expect(screen.queryByRole("menu")).not.toBeInTheDocument());
    await keepBoth();
    await waitFor(() => expect(screen.queryByText("budget.xlsx")).not.toBeInTheDocument());
    expect(screen.queryByText(s.resolveFailed)).not.toBeInTheDocument();
    expect(callsTo("resolve_conflict")).toHaveLength(2);
  });
});
