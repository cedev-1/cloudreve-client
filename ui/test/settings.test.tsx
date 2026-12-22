import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  expiredDriveInfo,
  generalSettings,
  MOUNT_ERROR,
  mirrorDriveInfo,
  onDemandDriveInfo,
  userProfile,
} from "./fixtures";
import { LANGUAGES, renderApp } from "./render";
import { callsTo, dialog, focusWindow, mockCommands, opener, os, updater } from "./tauri";

const S = {
  "en-US": {
    drives: "Drives",
    general: "General",
    profile: "Profile",
    about: "About",
    active: "Active",
    paused: "Paused",
    mountFailed: "Not available",
    credentialExpired: "Credential Expired",
    mirrorLine: "Download everything · All files are kept on this computer",
    onDemandLine: "Files on demand · Files download when you open them",
    beta: "Beta",
    storage: "Storage",
    retry: "Retry",
    reauthorize: "Reauthorize",
    ignorePatterns: "Ignore Patterns",
    deleteDrive: "Delete",
    newDrive: "New Drive",
    finderSidebar: "Show in Finder sidebar",
    fileManagerSidebar: "Show in file manager sidebar",
    propagate: "Delete and rename in the cloud too",
    propagateDescription:
      "Deleting or renaming a file in this folder does the same in your cloud (deleted files go to the cloud's trash). When off, your cloud keeps everything you delete here.",
    loadFailed: "Your drives could not be loaded: App not yet initialized",
    noDrives: "No drives configured. Add a drive to get started.",
    deleteOnDemandUnsynced:
      "\"Work\" has 3 file(s) with changes that are not uploaded yet. If you remove the drive now, these changes will be lost. Remove it anyway?",
    deleteMirror: "Are you sure you want to delete \"Photos\"?",
    deleteOnDemand:
      "Remove \"Work\" from this computer? Your files stay in the cloud; the folder on this computer will be empty.",
    removing: "Removing... Changes being uploaded get a few seconds to finish.",
    deleteFailed: "\"Work\" could not be removed: database is locked",
    retryFailed: "\"Work\" could not be resumed: Drive not found: drive-work",
    driveSettingsTitle: "Drive Settings",
    builtIn: "Always ignored, whatever you configure:",
    maxFileSize: "Max file size (MB)",
    save: "Save",
    cancel: "Cancel",
    invalidPatterns: "Invalid patterns: unclosed character class in \"[abc\"",
    launch: "Launch",
    autoStart: "Launch at startup",
    fastPopupLaunch: "Fast popup launch",
    updates: "Updates",
    language: "Language",
    languageAuto: "System Default",
    notifications: "Notifications",
    network: "Network",
    logging: "Logging",
    openFolder: "Open folder",
    logToFile: "Write logs to file",
    memberSince: "Member since",
    group: "Group",
    openSite: "Open site",
    profileNoDrive: "No drives configured. Add a drive to view your profile.",
    checkForUpdates: "Check for updates",
    upToDate: "You're up to date!",
    updateFailed: "Update check failed",
    restartNow: "Restart now",
    later: "Later",
    preview: "Preview",
    reportIssue: "Report Issue",
  },
  fr: {
    drives: "Disques",
    general: "Général",
    profile: "Profil",
    about: "À propos",
    active: "Actif",
    paused: "En pause",
    mountFailed: "Indisponible",
    credentialExpired: "Identifiants expirés",
    mirrorLine: "Tout télécharger · Tous les fichiers sont gardés sur cet ordinateur",
    onDemandLine: "Fichiers à la demande · Les fichiers se téléchargent à l'ouverture",
    beta: "Bêta",
    storage: "Stockage",
    retry: "Réessayer",
    reauthorize: "Réautoriser",
    ignorePatterns: "Filtres d'exclusion",
    deleteDrive: "Supprimer",
    newDrive: "Nouveau disque",
    finderSidebar: "Afficher dans la barre latérale du Finder",
    fileManagerSidebar: "Afficher dans la barre latérale du gestionnaire de fichiers",
    propagate: "Supprimer et renommer aussi dans le cloud",
    propagateDescription:
      "Supprimer ou renommer un fichier dans ce dossier fait de même dans votre cloud (les fichiers supprimés vont dans la corbeille du cloud). Désactivé, votre cloud garde tout ce que vous supprimez ici.",
    loadFailed: "Impossible de charger vos disques : App not yet initialized",
    noDrives: "Aucun disque configuré. Ajoutez un disque pour commencer.",
    deleteOnDemandUnsynced:
      "« Work » a 3 fichier(s) dont les modifications ne sont pas encore envoyées. Si vous retirez le disque maintenant, ces modifications seront perdues. Le retirer quand même ?",
    deleteMirror: "Êtes-vous sûr de vouloir supprimer « Photos » ?",
    deleteOnDemand:
      "Retirer « Work » de cet ordinateur ? Vos fichiers restent dans le cloud ; le dossier sur cet ordinateur sera vide.",
    removing: "Suppression... Les envois en cours ont quelques secondes pour se terminer.",
    deleteFailed: "« Work » n'a pas pu être supprimé : database is locked",
    retryFailed: "« Work » n'a pas pu reprendre : Drive not found: drive-work",
    driveSettingsTitle: "Paramètres du drive",
    builtIn: "Toujours ignorés, quels que soient vos réglages :",
    maxFileSize: "Taille max du fichier (Mo)",
    save: "Enregistrer",
    cancel: "Annuler",
    invalidPatterns: "Motifs invalides : unclosed character class in \"[abc\"",
    launch: "Lancement",
    autoStart: "Lancer au démarrage",
    fastPopupLaunch: "Lancement rapide de la fenêtre popup",
    updates: "Mises à jour",
    language: "Langue",
    languageAuto: "Par défaut du système",
    notifications: "Notifications",
    network: "Réseau",
    logging: "Journalisation",
    openFolder: "Ouvrir le dossier",
    logToFile: "Écrire les journaux dans un fichier",
    memberSince: "Membre depuis",
    group: "Groupe",
    openSite: "Ouvrir le site",
    profileNoDrive: "Aucun disque configuré. Ajoutez un disque pour voir votre profil.",
    checkForUpdates: "Vérifier les mises à jour",
    upToDate: "Vous êtes à jour !",
    updateFailed: "Échec de la vérification",
    restartNow: "Redémarrer",
    later: "Plus tard",
    preview: "Aperçu",
    reportIssue: "Signaler un problème",
  },
};

/** The card of one drive, found by its name. */
function card(name: string) {
  return screen.getByText(name, { selector: "p" }).closest(".MuiCard-root") as HTMLElement;
}

describe.each(LANGUAGES)("settings (%s)", (lng) => {
  const s = S[lng];

  function drivesCommands(sidebar: Record<string, boolean>, extra = {}) {
    mockCommands({
      get_drives_info: () => [mirrorDriveInfo, onDemandDriveInfo, expiredDriveInfo],
      get_drive_sidebar: (args) => sidebar[args!.driveId as string],
      // Photos was added with the switch on, Archive predates it.
      get_drive_propagate_deletes: (args) => args!.driveId === mirrorDriveInfo.id,
      ...extra,
    });
  }

  it("shows each drive with its mode, state and actions", async () => {
    drivesCommands(
      { [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: false, [expiredDriveInfo.id]: true },
      { resume_sync: () => null, show_reauthorize_window: () => null }
    );
    const { user } = await renderApp("/settings", lng);

    // Sidebar of the settings window.
    for (const label of [s.drives, s.general, s.profile, s.about]) {
      expect(screen.getByRole("button", { name: label })).toBeInTheDocument();
    }

    await screen.findByText("Photos", { selector: "p" });
    const photos = card("Photos");
    expect(within(photos).getByText(s.active)).toBeInTheDocument();
    expect(within(photos).getByText(s.mirrorLine)).toBeInTheDocument();
    expect(within(photos).queryByText(s.beta)).not.toBeInTheDocument();
    expect(within(photos).getByText(s.storage)).toBeInTheDocument();
    expect(within(photos).getByText("2.0 GB / 10.0 GB (20.0%)")).toBeInTheDocument();
    expect(within(photos).getByRole("progressbar")).toHaveAttribute("aria-valuenow", "20");
    expect(within(photos).getByRole("button", { name: "https://cloud.example.com" })).toBeInTheDocument();
    expect(within(photos).getByRole("button", { name: s.ignorePatterns })).toBeInTheDocument();
    expect(within(photos).getByRole("button", { name: s.deleteDrive })).toBeInTheDocument();
    expect(within(photos).queryByRole("button", { name: s.reauthorize })).not.toBeInTheDocument();

    // On-demand drive that could not be mounted: the reason and a Retry; no
    // ignore patterns (there is nothing to filter: nothing is downloaded).
    const work = card("Work");
    expect(within(work).getByText(s.mountFailed)).toBeInTheDocument();
    expect(within(work).getByText(s.onDemandLine)).toBeInTheDocument();
    expect(within(work).getByText(s.beta)).toBeInTheDocument();
    const alert = within(work).getByRole("alert");
    expect(alert).toHaveTextContent(MOUNT_ERROR);
    expect(within(work).queryByRole("button", { name: s.ignorePatterns })).not.toBeInTheDocument();
    await user.click(within(alert).getByRole("button", { name: s.retry }));
    await waitFor(() => expect(callsTo("resume_sync")).toEqual([{ driveId: onDemandDriveInfo.id }]));

    const archive = card("Archive");
    expect(within(archive).getByText(s.credentialExpired)).toBeInTheDocument();
    await user.click(within(archive).getByRole("button", { name: s.reauthorize }));
    expect(callsTo("show_reauthorize_window")).toEqual([
      { driveId: expiredDriveInfo.id, siteUrl: "https://old.example.org", driveName: "Archive" },
    ]);

    expect(screen.getByRole("button", { name: s.newDrive })).toBeInTheDocument();
  });

  it("switches a drive in or out of the Finder sidebar, and says why it failed", async () => {
    let fail = false;
    drivesCommands(
      { [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: false, [expiredDriveInfo.id]: true },
      {
        set_drive_sidebar: () => {
          if (fail) throw "Could not update the Finder sidebar: permission denied.";
          return null;
        },
      }
    );
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Photos", { selector: "p" });

    const photosSwitch = within(card("Photos")).getByRole("switch", { name: s.finderSidebar });
    const workSwitch = within(card("Work")).getByRole("switch", { name: s.finderSidebar });
    await waitFor(() => expect(workSwitch).not.toBeChecked());
    expect(photosSwitch).toBeChecked();

    await user.click(workSwitch);
    expect(workSwitch).toBeChecked();
    expect(callsTo("set_drive_sidebar")).toEqual([{ driveId: onDemandDriveInfo.id, enabled: true }]);

    fail = true;
    await user.click(photosSwitch);
    expect(await within(card("Photos")).findByText("Could not update the Finder sidebar: permission denied.")).toBeInTheDocument();
    expect(photosSwitch).toBeChecked();
  });

  it("switches whether a mirror drive deletes and renames in the cloud", async () => {
    let fail = false;
    drivesCommands(
      { [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: true, [expiredDriveInfo.id]: true },
      {
        set_drive_propagate_deletes: () => {
          if (fail) throw "Drive not found: drive-photos";
          return null;
        },
      }
    );
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Photos", { selector: "p" });

    const photos = within(card("Photos")).getByRole("switch", { name: s.propagate });
    const archive = within(card("Archive")).getByRole("switch", { name: s.propagate });
    await waitFor(() => expect(photos).toBeChecked());
    expect(archive).not.toBeChecked();
    expect(within(card("Photos")).getByText(s.propagateDescription)).toBeInTheDocument();
    // Files on demand always deletes and renames in the cloud: no switch.
    expect(within(card("Work")).queryByRole("switch", { name: s.propagate })).not.toBeInTheDocument();

    await user.click(archive);
    expect(archive).toBeChecked();
    expect(callsTo("set_drive_propagate_deletes")).toEqual([{ driveId: expiredDriveInfo.id, enabled: true }]);

    fail = true;
    await user.click(photos);
    expect(await within(card("Photos")).findByText("Drive not found: drive-photos")).toBeInTheDocument();
    expect(photos).toBeChecked();
  });

  it("names the file manager sidebar on Linux", async () => {
    os.platform = "linux";
    drivesCommands({ [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: true, [expiredDriveInfo.id]: true });
    await renderApp("/settings", lng);
    await screen.findByText("Photos", { selector: "p" });
    expect(screen.getAllByRole("switch", { name: s.fileManagerSidebar })).toHaveLength(3);
  });

  it("edits the ignore patterns and size limit of a mirror drive", async () => {
    let reject = true;
    drivesCommands(
      { [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: true, [expiredDriveInfo.id]: true },
      {
        get_ignore_patterns: () => ["*.log", "node_modules"],
        get_drive_max_file_size: () => 3072,
        get_default_ignore_patterns: () => [".DS_Store", "~$*", "*.tmp"],
        set_ignore_patterns: () => {
          if (reject) throw "unclosed character class in \"[abc\"";
          return null;
        },
        set_drive_max_file_size: () => null,
      }
    );
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Photos", { selector: "p" });
    await user.click(within(card("Photos")).getByRole("button", { name: s.ignorePatterns }));

    const dlg = await screen.findByRole("dialog");
    expect(within(dlg).getByText(s.driveSettingsTitle)).toBeInTheDocument();
    const patterns = within(dlg).getAllByRole("textbox")[0];
    expect(patterns).toHaveValue("*.log\nnode_modules");
    expect(await within(dlg).findByText(s.builtIn)).toBeInTheDocument();
    expect(within(dlg).getByText(".DS_Store")).toBeInTheDocument();
    const size = within(dlg).getByRole("spinbutton", { name: s.maxFileSize });
    expect(size).toHaveValue(3072);
    expect(size).toHaveAttribute("min", "0");

    await user.type(patterns, "{Enter}[[abc");
    await user.clear(size);
    await user.type(size, "500");
    await user.click(within(dlg).getByRole("button", { name: s.save }));
    expect(await within(dlg).findByText(s.invalidPatterns)).toBeInTheDocument();

    reject = false;
    await user.click(within(dlg).getByRole("button", { name: s.save }));
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
    expect(callsTo("set_ignore_patterns").at(-1)).toEqual({
      driveId: mirrorDriveInfo.id,
      patterns: ["*.log", "node_modules", "[abc"],
    });
    expect(callsTo("set_drive_max_file_size")).toEqual([{ driveId: mirrorDriveInfo.id, maxMb: 500 }]);
  });

  it("warns before removing an on-demand drive with changes not uploaded", async () => {
    drivesCommands(
      { [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: true, [expiredDriveInfo.id]: true },
      { remove_drive: () => null }
    );
    dialog.ask.mockResolvedValueOnce(false).mockResolvedValueOnce(true);
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Photos", { selector: "p" });

    await user.click(within(card("Photos")).getByRole("button", { name: s.deleteDrive }));
    await waitFor(() => expect(dialog.ask).toHaveBeenCalledTimes(1));
    expect(dialog.ask).toHaveBeenLastCalledWith(s.deleteMirror, { title: s.deleteDrive, kind: "warning" });
    expect(callsTo("remove_drive")).toEqual([]);

    await user.click(within(card("Work")).getByRole("button", { name: s.deleteDrive }));
    await waitFor(() => expect(dialog.ask).toHaveBeenCalledTimes(2));
    expect(dialog.ask).toHaveBeenLastCalledWith(s.deleteOnDemandUnsynced, { title: s.deleteDrive, kind: "warning" });
    await waitFor(() => expect(callsTo("remove_drive")).toEqual([{ driveId: onDemandDriveInfo.id, force: true }]));
  });

  // The window can stay open for hours: the count it was opened with says
  // nothing about what is waiting now.
  it("counts the changes not uploaded when the drive is removed, not when the window opened", async () => {
    let unsynced = 0;
    mockCommands({
      get_drives_info: () => [{ ...onDemandDriveInfo, unsynced_files: unsynced }],
      get_drive_sidebar: () => true,
    });
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Work", { selector: "p" });
    unsynced = 3;
    await user.click(within(card("Work")).getByRole("button", { name: s.deleteDrive }));
    await waitFor(() => expect(dialog.ask).toHaveBeenCalled());
    expect(dialog.ask).toHaveBeenLastCalledWith(s.deleteOnDemandUnsynced, { title: s.deleteDrive, kind: "warning" });
  });

  it("asks again when a file changed while the user was answering", async () => {
    mockCommands({
      get_drives_info: () => [{ ...onDemandDriveInfo, unsynced_files: 0 }],
      get_drive_sidebar: () => true,
      remove_drive: (args) => {
        if (!args!.force) throw { kind: "unsynced_changes", count: 3 };
        return null;
      },
    });
    dialog.ask.mockResolvedValueOnce(true).mockResolvedValueOnce(false);
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Work", { selector: "p" });
    const remove = within(card("Work")).getByRole("button", { name: s.deleteDrive });
    await user.click(remove);
    await waitFor(() => expect(dialog.ask).toHaveBeenCalledTimes(2));
    expect(dialog.ask.mock.calls.map(([message]) => message)).toEqual([s.deleteOnDemand, s.deleteOnDemandUnsynced]);
    // Refused: nothing is forced.
    await waitFor(() => expect(remove).toBeEnabled());
    expect(callsTo("remove_drive")).toEqual([{ driveId: onDemandDriveInfo.id, force: false }]);

    dialog.ask.mockResolvedValue(true);
    await user.click(remove);
    await waitFor(() => expect(callsTo("remove_drive").at(-1)).toEqual({ driveId: onDemandDriveInfo.id, force: true }));
  });

  it("shows that a removal is under way, then why it failed", async () => {
    let fail!: (error: unknown) => void;
    mockCommands({
      get_drives_info: () => [{ ...onDemandDriveInfo, unsynced_files: 0 }],
      get_drive_sidebar: () => true,
      remove_drive: () => new Promise((_, reject) => (fail = reject)),
    });
    dialog.ask.mockResolvedValueOnce(true);
    const { user } = await renderApp("/settings", lng);
    await screen.findByText("Work", { selector: "p" });
    const remove = within(card("Work")).getByRole("button", { name: s.deleteDrive });
    await user.click(remove);
    expect(await within(card("Work")).findByText(s.removing)).toBeInTheDocument();
    expect(remove).toBeDisabled();

    await act(async () => fail({ kind: "failed", message: "database is locked" }));
    expect(await screen.findByText(s.deleteFailed)).toBeInTheDocument();
    expect(screen.queryByText(s.removing)).not.toBeInTheDocument();
    expect(remove).toBeEnabled();
  });

  it("updates the drives when the window gets the focus back", async () => {
    let status = "credential_expired";
    mockCommands({
      get_drives_info: () => [{ ...expiredDriveInfo, status }],
      get_drive_sidebar: () => true,
      get_drive_propagate_deletes: () => false,
    });
    await renderApp("/settings", lng);
    expect(await screen.findByText(s.credentialExpired)).toBeInTheDocument();
    status = "active";
    act(() => focusWindow(true));
    expect(await screen.findByText(s.active)).toBeInTheDocument();
  });

  it("says that a drive is paused", async () => {
    mockCommands({
      get_drives_info: () => [{ ...mirrorDriveInfo, status: "paused", paused: true }],
      get_drive_sidebar: () => true,
      get_drive_propagate_deletes: () => false,
    });
    await renderApp("/settings", lng);
    expect(await screen.findByText(s.paused)).toBeInTheDocument();
  });

  it("says why a Retry failed, once", async () => {
    let error = "Drive not found: drive-work";
    drivesCommands(
      { [mirrorDriveInfo.id]: true, [onDemandDriveInfo.id]: true, [expiredDriveInfo.id]: true },
      {
        resume_sync: () => {
          throw error;
        },
      }
    );
    const { user } = await renderApp("/settings", lng);
    const retry = await screen.findByRole("button", { name: s.retry });
    await user.click(retry);
    expect(await screen.findByText(s.retryFailed)).toBeInTheDocument();

    // Usually the reason already on the card: not repeated.
    error = MOUNT_ERROR;
    await user.click(retry);
    await waitFor(() => expect(screen.queryByText(s.retryFailed)).not.toBeInTheDocument());
    await waitFor(() => expect(retry).toBeEnabled());
    expect(callsTo("resume_sync")).toHaveLength(2);
    expect(screen.getAllByText(MOUNT_ERROR, { exact: false })).toHaveLength(1);
  });

  it("says that the drives could not be loaded, not that there are none", async () => {
    let fail = true;
    mockCommands({
      get_drives_info: () => {
        if (fail) throw "App not yet initialized";
        return [mirrorDriveInfo];
      },
      get_drive_sidebar: () => true,
      get_drive_propagate_deletes: () => true,
    });
    const { user } = await renderApp("/settings", lng);
    const alert = (await screen.findByText(s.loadFailed)).closest("[role=alert]") as HTMLElement;
    expect(screen.queryByText(s.noDrives)).not.toBeInTheDocument();

    fail = false;
    await user.click(within(alert).getByRole("button", { name: s.retry }));
    expect(await screen.findByText("Photos", { selector: "p" })).toBeInTheDocument();
    expect(screen.queryByText(s.loadFailed)).not.toBeInTheDocument();

    // A later failure keeps the drives already known on screen.
    fail = true;
    act(() => focusWindow(true));
    expect(await screen.findByText(s.loadFailed)).toBeInTheDocument();
    expect(screen.getByText("Photos", { selector: "p" })).toBeInTheDocument();
  });

  it("invites to add a drive when there is none", async () => {
    mockCommands({ get_drives_info: () => [], show_add_drive_window: () => null });
    const { user } = await renderApp("/settings", lng);
    expect(await screen.findByText(s.noDrives)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.newDrive }));
    expect(callsTo("show_add_drive_window")).toEqual([undefined]);
  });

  it("shows the general settings and saves a change", async () => {
    mockCommands({
      get_drives_info: () => [],
      get_auto_start_enabled: () => true,
      get_general_settings: () => generalSettings,
      set_auto_start: (args) => args!.enabled,
      set_heartbeat_interval: () => null,
      set_log_retention_days: () => null,
    });
    const { user } = await renderApp("/settings", lng);
    await user.click(screen.getByRole("button", { name: s.general }));

    for (const group of [s.launch, s.updates, s.notifications, s.network, s.logging]) {
      expect(await screen.findByText(group)).toBeInTheDocument();
    }
    expect(screen.getAllByText(s.language).length).toBeGreaterThan(0);
    expect(screen.getByText(generalSettings.log_dir)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: s.openFolder })).toBeInTheDocument();
    const heartbeat = screen.getByRole("spinbutton");
    expect(heartbeat).toHaveValue(15);
    expect(heartbeat).toHaveAttribute("min", "10");
    expect(heartbeat).toHaveAttribute("max", "120");
    // The app clamps the interval to 10-120 s (AppConfig::set_heartbeat_interval_secs):
    // a 7 shows and saves as 10, not a value the app would not keep.
    fireEvent.change(heartbeat, { target: { value: "7" } });
    await waitFor(() => expect(heartbeat).toHaveValue(10));
    expect(callsTo("set_heartbeat_interval")).toEqual([{ secs: 10 }]);
    // Language "auto" (null in the config), log level, days of logs kept.
    const selects = screen.getAllByRole("combobox");
    expect(selects.map((el) => el.textContent)).toEqual([s.languageAuto, "Info", "7"]);

    await user.click(selects[0]);
    const listbox = await screen.findByRole("listbox");
    for (const name of ["English", "Français", "Deutsch", "简体中文", "日本語"]) {
      expect(within(listbox).getByRole("option", { name })).toBeInTheDocument();
    }
    await user.keyboard("{Escape}");

    await user.click(selects[2]);
    await user.click(await screen.findByRole("option", { name: "14" }));
    await waitFor(() => expect(callsTo("set_log_retention_days")).toEqual([{ days: 14 }]));

    const autoStart = screen.getByText(s.autoStart).parentElement!.parentElement!;
    const toggle = within(autoStart).getByRole("switch");
    await waitFor(() => expect(toggle).toBeEnabled());
    expect(toggle).toBeChecked();
    await user.click(toggle);
    await waitFor(() => expect(toggle).not.toBeChecked());
    expect(callsTo("set_auto_start")).toEqual([{ enabled: false }]);
  });

  it("shows the account of the first drive", async () => {
    mockCommands({ get_drives_info: () => [], get_user_profile: () => userProfile });
    const { user } = await renderApp("/settings", lng);
    await user.click(screen.getByRole("button", { name: s.profile }));

    expect(await screen.findByText("Alice")).toBeInTheDocument();
    expect(screen.getByText("alice@example.com")).toBeInTheDocument();
    expect(screen.getByText(s.active)).toBeInTheDocument();
    expect(screen.getByText(s.group)).toBeInTheDocument();
    expect(screen.getByText("Family")).toBeInTheDocument();
    expect(screen.getByText(s.memberSince)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.openSite }));
    expect(opener.openUrl).toHaveBeenCalledWith("https://cloud.example.com/profile/u1");
  });

  it("explains an empty profile", async () => {
    mockCommands({ get_drives_info: () => [], get_user_profile: () => null });
    const { user } = await renderApp("/settings", lng);
    await user.click(screen.getByRole("button", { name: s.profile }));
    expect(await screen.findByText(s.profileNoDrive)).toBeInTheDocument();
  });

  it("leaves updates and autostart to the package manager in a package-managed build", async () => {
    mockCommands({
      get_drives_info: () => [],
      get_auto_start_enabled: () => false,
      get_general_settings: () => ({ ...generalSettings, package_managed: true }),
    });
    const { user } = await renderApp("/settings", lng);
    await user.click(screen.getByRole("button", { name: s.general }));

    // The rest of the page is there, the launch group keeps its other toggle.
    for (const group of [s.launch, s.notifications, s.network, s.logging]) {
      expect(await screen.findByText(group)).toBeInTheDocument();
    }
    expect(screen.getByText(s.fastPopupLaunch)).toBeInTheDocument();
    // Both show while the settings load, then go.
    await waitFor(() => expect(screen.queryByText(s.autoStart)).not.toBeInTheDocument());
    expect(screen.queryByText(s.updates)).not.toBeInTheDocument();

    const asked = callsTo("get_general_settings").length;
    await user.click(screen.getByRole("button", { name: s.about }));
    expect(await screen.findByText("v0.3.0")).toBeInTheDocument();
    // The button is hidden until the settings answer: wait for that answer,
    // or its absence would prove nothing.
    await waitFor(() => expect(callsTo("get_general_settings").length).toBeGreaterThan(asked));
    await act(async () => {});
    expect(screen.queryByRole("button", { name: s.checkForUpdates })).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: s.reportIssue })).toBeInTheDocument();
    expect(updater.check).not.toHaveBeenCalled();
  });

  it("checks for updates: up to date, failure, then an update to install", async () => {
    mockCommands({ get_drives_info: () => [], get_general_settings: () => generalSettings });
    const { user } = await renderApp("/settings", lng);
    await user.click(screen.getByRole("button", { name: s.about }));

    expect(await screen.findByText("v0.3.0")).toBeInTheDocument();
    expect(screen.queryByText(s.preview)).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: s.reportIssue })).toHaveAttribute(
      "href",
      "https://github.com/cedev-1/cloudreve-client/issues"
    );
    const check = await screen.findByRole("button", { name: s.checkForUpdates });

    updater.check.mockResolvedValueOnce(null);
    await user.click(check);
    expect(await screen.findByText(s.upToDate)).toBeInTheDocument();

    updater.check.mockRejectedValueOnce(new Error("network unreachable"));
    await user.click(check);
    expect(await screen.findByText(s.updateFailed)).toBeInTheDocument();

    updater.check.mockResolvedValueOnce({
      available: true,
      version: "0.4.0",
      downloadAndInstall: async (onEvent: (e: unknown) => void) => {
        onEvent({ event: "Started", data: { contentLength: 1000 } });
        onEvent({ event: "Progress", data: { chunkLength: 1000 } });
        onEvent({ event: "Finished" });
      },
    });
    await user.click(check);
    expect(await screen.findByRole("button", { name: s.restartNow })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: s.later })).toBeInTheDocument();
  });
});
