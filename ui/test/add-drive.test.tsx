import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { LANGUAGES, renderApp, type Lang } from "./render";
import { callsTo, dialog, emitEvent, mockCommands, mockHttp, opener, os } from "./tauri";

const SITE = "https://cloud.example.com";

const S = {
  "en-US": {
    title: "Add Drive",
    description: "Enter your Cloudreve site URL to connect",
    siteUrl: "Site URL",
    connect: "Connect",
    waitingTitle: "Sign in to continue",
    reopen: "Open Browser Again",
    back: "Back",
    finalTitle: "Final Setup",
    name: "Mount Name",
    modeTitle: "How should your files be kept on this computer?",
    mirror: "Download everything",
    onDemand: "Files on demand",
    beta: "Beta",
    betaWarning: "Beta: may have bugs. Keep a backup of important files.",
    mirrorHint: "Every file is copied to this computer and kept in sync.",
    onDemandHint: "Your files show up in the folder right away but use no disk space until you open them.",
    learnMore: "Learn more",
    onDemandDetails:
      "Opening a file for the first time needs an internet connection; files you opened recently stay available.",
    macNote:
      "The first time, macOS may ask whether Cloudreve can access files on a network volume: click Allow.",
    linuxNote: "Needs FUSE (the \"fuse3\" package, already installed on most Linux systems).",
    fixedNote: "This choice can't be changed later. To switch, remove the drive and add it again.",
    propagate: "Delete and rename in the cloud too",
    propagateHint: "Deleting or renaming a file here does the same in your cloud. Deleted files go to the cloud's trash.",
    propagateDetails:
      "When off, files you delete here stay in your cloud, and a renamed file is uploaded again under its new name. Deleting many files at once is never sent: you get a notification instead. You can change this later in the drive's settings.",
    localPath: "Local Path",
    browse: "Browse",
    notEmpty: "The selected folder is not empty. Please choose an empty folder.",
    willMerge: "This folder is not empty: its files will be merged with your cloud and uploaded to it.",
    finish: "Finish",
    success: "You're all set!",
    openDrive: "Open My Cloud",
    tooOld: "Server version 4.0.0 is below minimum required 4.12.0",
    reauthTitle: "Confirm Reauthorization",
    reauthConfirm: "Confirm",
    reauthSuccess: "Reauthorization Complete!",
    close: "Close",
  },
  fr: {
    title: "Ajouter un disque",
    description: "Entrez l'URL de votre site Cloudreve pour vous connecter",
    siteUrl: "URL du site",
    connect: "Connecter",
    waitingTitle: "Connectez-vous pour continuer",
    reopen: "Rouvrir le navigateur",
    back: "Retour",
    finalTitle: "Configuration finale",
    name: "Nom du montage",
    modeTitle: "Comment garder vos fichiers sur cet ordinateur ?",
    mirror: "Tout télécharger",
    onDemand: "Fichiers à la demande",
    beta: "Bêta",
    betaWarning: "Bêta : peut contenir des bugs. Gardez une sauvegarde de vos fichiers importants.",
    mirrorHint: "Chaque fichier est copié sur cet ordinateur et tenu à jour.",
    onDemandHint:
      "Vos fichiers apparaissent tout de suite dans le dossier mais n'occupent aucun espace disque tant que vous ne les ouvrez pas.",
    learnMore: "En savoir plus",
    onDemandDetails:
      "Ouvrir un fichier pour la première fois demande une connexion internet ; les fichiers ouverts récemment restent disponibles.",
    macNote:
      "La première fois, macOS peut demander si Cloudreve peut accéder aux fichiers d'un volume réseau : cliquez sur Autoriser.",
    linuxNote: "Nécessite FUSE (le paquet « fuse3 », déjà installé sur la plupart des systèmes Linux).",
    fixedNote: "Ce choix ne peut pas être modifié ensuite. Pour changer, supprimez le disque puis ajoutez-le à nouveau.",
    propagate: "Supprimer et renommer aussi dans le cloud",
    propagateHint:
      "Supprimer ou renommer un fichier ici fait de même dans votre cloud. Les fichiers supprimés vont dans la corbeille du cloud.",
    propagateDetails:
      "Désactivé, les fichiers supprimés ici restent dans votre cloud, et un fichier renommé est envoyé à nouveau sous son nouveau nom. Une suppression de nombreux fichiers d'un coup n'est jamais envoyée : vous recevez une notification à la place. Modifiable plus tard dans les réglages du disque.",
    localPath: "Chemin local",
    browse: "Parcourir",
    notEmpty: "Le dossier sélectionné n'est pas vide. Veuillez choisir un dossier vide.",
    willMerge: "Ce dossier n'est pas vide : ses fichiers seront fusionnés avec votre cloud et y seront envoyés.",
    finish: "Terminer",
    success: "Terminé !",
    openDrive: "Ouvrir My Cloud",
    tooOld: "La version du serveur 4.0.0 est inférieure au minimum requis 4.12.0",
    reauthTitle: "Confirmer la réautorisation",
    reauthConfirm: "Confirmer",
    reauthSuccess: "Réautorisation terminée !",
    close: "Fermer",
  },
};

const json = (body: unknown, status = 200) => () =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

function cloudreveServer(version = "4.13.2-pro") {
  mockHttp({
    [`${SITE}/api/v4/site/ping`]: json({ code: 0, data: version, msg: "" }),
    [`${SITE}/manifest.json`]: json({ icons: [] }),
    [`${SITE}/api/v4/session/oauth/token`]: json({
      access_token: "at",
      refresh_token: "rt",
      token_type: "Bearer",
      expires_in: 3600,
      refresh_token_expires_in: 1209600,
    }),
  });
}

/** The browser sign-in comes back through the cloudreve:// deep link,
 *  carrying the `state` the app put in the authorize URL. */
async function signInInBrowser() {
  await waitFor(() => expect(opener.openUrl).toHaveBeenCalled());
  const authorizeUrl = new URL(opener.openUrl.mock.calls.at(-1)![0]);
  expect(authorizeUrl.origin + authorizeUrl.pathname).toBe(`${SITE}/session/authorize`);
  const state = authorizeUrl.searchParams.get("state")!;
  emitEvent(
    "deeplink",
    `cloudreve://callback/desktop?code=c0de&state=${encodeURIComponent(state)}&name=My%20Cloud&path=cloudreve%3A%2F%2Fmy&user_id=u1`
  );
}

/** What the webview does when the app navigates it to another `#` route. */
function goTo(route: string) {
  act(() => {
    window.location.hash = `#${route}`;
    window.dispatchEvent(new PopStateEvent("popstate"));
  });
}

async function reachFinalStep(lng: Lang) {
  const s = S[lng];
  const r = await renderApp("/add-drive", lng);
  expect(await screen.findByText(s.title)).toBeInTheDocument();
  expect(screen.getByText(s.description)).toBeInTheDocument();
  await r.user.type(screen.getByLabelText(s.siteUrl, { exact: false }), SITE);
  await r.user.click(screen.getByRole("button", { name: s.connect }));
  expect(await screen.findByText(s.waitingTitle)).toBeInTheDocument();
  expect(screen.getByRole("button", { name: s.reopen })).toBeInTheDocument();
  await signInInBrowser();
  expect(await screen.findByText(s.finalTitle)).toBeInTheDocument();
  return r;
}

describe.each(LANGUAGES)("add drive (%s)", (lng) => {
  const s = S[lng];

  it("adds an on-demand drive from the site URL to the success screen", async () => {
    cloudreveServer();
    mockCommands({
      is_dir_empty: () => true,
      add_drive: () => null,
      open_folder_and_close_window: () => null,
    });
    dialog.open.mockResolvedValueOnce("/Users/alice/My Cloud");
    const { user } = await reachFinalStep(lng);

    expect(screen.getByLabelText(s.name, { exact: false })).toHaveValue("My Cloud");
    expect(screen.getByText(s.modeTitle)).toBeInTheDocument();
    const mirror = screen.getByRole("button", { name: s.mirror });
    const onDemand = screen.getByRole("button", { name: `${s.onDemand} ${s.beta}` });
    expect(mirror).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByText(s.mirrorHint)).toBeInTheDocument();
    // Only on-demand is marked Beta, and its warning shows once it is picked.
    expect(within(mirror).queryByText(s.beta)).not.toBeInTheDocument();
    expect(screen.queryByText(s.betaWarning)).not.toBeInTheDocument();

    await user.click(onDemand);
    expect(onDemand).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByText(s.onDemandHint)).toBeInTheDocument();
    expect(screen.getByText(s.betaWarning)).toBeInTheDocument();

    // (i): the details stay folded until asked for.
    const info = screen.getByRole("button", { name: s.learnMore });
    expect(info).toHaveAttribute("aria-expanded", "false");
    await user.click(info);
    expect(info).toHaveAttribute("aria-expanded", "true");
    const details = screen.getByText(s.onDemandDetails).closest(".MuiCollapse-root")!;
    await waitFor(() => expect(details).toHaveClass("MuiCollapse-entered"));
    expect(within(details as HTMLElement).getByText(s.macNote)).toBeInTheDocument();
    expect(within(details as HTMLElement).getByText(s.fixedNote)).toBeInTheDocument();
    await user.click(info);
    await waitFor(() => expect(details).toHaveClass("MuiCollapse-hidden"));

    await user.click(screen.getByRole("button", { name: s.browse }));
    expect(screen.getByLabelText(s.localPath, { exact: false })).toHaveValue("/Users/alice/My Cloud");
    await user.click(screen.getByRole("button", { name: s.finish }));

    expect(await screen.findByText(s.success)).toBeInTheDocument();
    expect(callsTo("add_drive")).toEqual([
      {
        config: {
          site_url: SITE,
          access_token: "at",
          refresh_token: "rt",
          access_token_expires: 3600,
          refresh_token_expires: 1209600,
          drive_name: "My Cloud",
          local_path: "/Users/alice/My Cloud",
          remote_path: "cloudreve://my",
          user_id: "u1",
          drive_id: undefined,
          mode: "on_demand",
          propagate_deletes: false,
        },
      },
    ]);
    await user.click(screen.getByRole("button", { name: s.openDrive }));
    expect(callsTo("open_folder_and_close_window")).toEqual([
      { path: "/Users/alice/My Cloud", label: "add-drive" },
    ]);
  });

  it("adds a mirror drive that deletes and renames in the cloud unless switched off", async () => {
    cloudreveServer();
    mockCommands({ is_dir_empty: () => true, add_drive: () => null });
    dialog.open.mockResolvedValueOnce("/Users/alice/Mirror");
    const { user } = await reachFinalStep(lng);

    // Download everything is the default mode: the switch shows, on.
    const propagate = screen.getByRole("switch", { name: s.propagate });
    expect(propagate).toBeChecked();
    expect(screen.getByText(s.propagateHint)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.learnMore }));
    const details = screen.getByText(s.propagateDetails).closest(".MuiCollapse-root")!;
    await waitFor(() => expect(details).toHaveClass("MuiCollapse-entered"));

    // Files on demand has no such choice.
    await user.click(screen.getByRole("button", { name: `${s.onDemand} ${s.beta}` }));
    expect(screen.queryByRole("switch", { name: s.propagate })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.mirror }));

    await user.click(screen.getByRole("switch", { name: s.propagate }));
    expect(screen.getByRole("switch", { name: s.propagate })).not.toBeChecked();
    await user.click(screen.getByRole("button", { name: s.browse }));
    expect(screen.queryByText(s.willMerge)).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.finish }));

    expect(await screen.findByText(s.success)).toBeInTheDocument();
    expect(callsTo("add_drive")[0]).toMatchObject({
      config: { local_path: "/Users/alice/Mirror", mode: "full_mirror", propagate_deletes: false },
    });
  });

  it("allows a non-empty mirror folder but refuses it in on-demand mode", async () => {
    cloudreveServer();
    mockCommands({ is_dir_empty: () => false, add_drive: () => null });
    dialog.open.mockResolvedValueOnce("/Users/alice/Documents");
    const { user } = await reachFinalStep(lng);
    const mirror = screen.getByRole("button", { name: s.mirror });
    const onDemand = screen.getByRole("button", { name: `${s.onDemand} ${s.beta}` });
    const finish = screen.getByRole("button", { name: s.finish });

    await user.click(onDemand);
    await user.click(screen.getByRole("button", { name: s.browse }));
    expect(await screen.findByText(s.notEmpty)).toBeInTheDocument();
    expect(screen.queryByText(s.willMerge)).not.toBeInTheDocument();
    expect(finish).toBeDisabled();

    await user.click(mirror);
    expect(screen.queryByText(s.notEmpty)).not.toBeInTheDocument();
    // Not refused, but not silent: these files end up in the cloud.
    expect(screen.getByText(s.willMerge)).toBeInTheDocument();
    expect(finish).toBeEnabled();
    await user.click(onDemand);
    expect(screen.getByText(s.notEmpty)).toBeInTheDocument();
    expect(finish).toBeDisabled();
    await user.click(mirror);
    await user.click(finish);
    expect(await screen.findByText(s.success)).toBeInTheDocument();
    expect(callsTo("add_drive")[0]).toMatchObject({
      config: { local_path: "/Users/alice/Documents", mode: "full_mirror" },
    });
  });

  it("keeps the user on the last step with the reason when adding fails", async () => {
    cloudreveServer();
    const reason = "Files on demand needs FUSE: install the fuse3 package, then try again.";
    mockCommands({
      is_dir_empty: () => true,
      add_drive: () => {
        throw reason;
      },
    });
    dialog.open.mockResolvedValueOnce("/home/alice/Cloud");
    os.platform = "linux";
    const { user } = await reachFinalStep(lng);
    await user.click(screen.getByRole("button", { name: `${s.onDemand} ${s.beta}` }));
    await user.click(screen.getByRole("button", { name: s.learnMore }));
    expect(screen.getByText(s.linuxNote)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.browse }));
    await user.click(screen.getByRole("button", { name: s.finish }));

    expect(await screen.findByRole("alert")).toHaveTextContent(reason);
    expect(screen.getByText(s.finalTitle)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: s.finish })).toBeEnabled();
    expect(screen.getByRole("button", { name: s.back })).toBeInTheDocument();
  });

  it("says when the server is too old", async () => {
    cloudreveServer("4.0.0");
    const { user } = await renderApp("/add-drive", lng);
    await user.type(await screen.findByLabelText(s.siteUrl, { exact: false }), SITE);
    await user.click(screen.getByRole("button", { name: s.connect }));
    expect(await screen.findByText(s.tooOld)).toBeInTheDocument();
    expect(opener.openUrl).not.toHaveBeenCalled();
  });

  it("reauthorizes an existing drive without asking for a folder or a mode", async () => {
    cloudreveServer();
    mockCommands({ add_drive: () => null, close_window: () => null });
    const { user } = await renderApp(
      `/reauthorize/drive-old/${encodeURIComponent(SITE)}/${encodeURIComponent("Old Photos")}`,
      lng
    );
    // Starts the browser sign-in by itself.
    expect(await screen.findByText(s.waitingTitle)).toBeInTheDocument();
    await signInInBrowser();

    expect(await screen.findByText(s.reauthTitle)).toBeInTheDocument();
    expect(screen.queryByText(s.modeTitle)).not.toBeInTheDocument();
    expect(screen.queryByLabelText(s.localPath, { exact: false })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.reauthConfirm }));

    expect(await screen.findByText(s.reauthSuccess)).toBeInTheDocument();
    expect(callsTo("add_drive")[0]).toMatchObject({
      config: { drive_id: "drive-old", site_url: SITE, local_path: "", mode: "full_mirror" },
    });
    await user.click(screen.getByRole("button", { name: s.close }));
    expect(callsTo("close_window")).toEqual([{ label: "add-drive" }]);
  });

  // One window serves both: the app sends it to the reauthorize page (see
  // `show_drive_window_internal`), whatever it was showing.
  it("switches to signing in again from an add-drive window left open", async () => {
    cloudreveServer();
    mockCommands({ add_drive: () => null });
    const { user } = await renderApp("/add-drive", lng);
    await user.type(await screen.findByLabelText(s.siteUrl, { exact: false }), "https://half-typed.example");

    goTo(`/reauthorize/drive-old/${encodeURIComponent(SITE)}/${encodeURIComponent("Old Photos")}?lng=${lng}&n=1`);
    expect(await screen.findByText(s.waitingTitle)).toBeInTheDocument();
    await signInInBrowser();
    expect(await screen.findByText(s.reauthTitle)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: s.reauthConfirm }));
    expect(await screen.findByText(s.reauthSuccess)).toBeInTheDocument();
    expect(callsTo("add_drive")[0]).toMatchObject({ config: { drive_id: "drive-old", site_url: SITE } });

    // Left on its last screen, then asked for another drive, then for the
    // same one again: each starts over.
    for (const [drive, n] of [["drive-new", 2], ["drive-new", 3]] as const) {
      const opened = opener.openUrl.mock.calls.length;
      goTo(`/reauthorize/${drive}/${encodeURIComponent(SITE)}/Work?lng=${lng}&n=${n}`);
      expect(await screen.findByText(s.waitingTitle)).toBeInTheDocument();
      expect(screen.queryByText(s.reauthSuccess)).not.toBeInTheDocument();
      await waitFor(() => expect(opener.openUrl.mock.calls.length).toBe(opened + 1));
      await signInInBrowser();
      expect(await screen.findByText(s.reauthTitle)).toBeInTheDocument();
    }
  });
});
