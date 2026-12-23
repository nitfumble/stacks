# STACKS

STACKS turns your Spotify playlists into an organised DJ library on Windows:

1. **Downloads** the songs from Soulseek (or YouTube, if you choose that)
2. **Listens** to every track and measures how it sounds
3. **Groups** tracks that sound alike, on a map you can explore and build sets from
4. **Tags** them for you in Rekordbox (optional)

Everything runs on your own PC, in your browser.

## Download

Get `STACKS-Setup-<version>.exe` from the [Releases page](https://github.com/nitfumble/stacks/releases)
and run it. The release notes list the file's SHA256 if you want to check the download.

Windows SmartScreen may say *"Windows protected your PC"* because the installer is not
code-signed: click **More info › Run anyway**, then accept the permission prompt (UAC).

## What you need

- **Windows 10 version 2004 (build 19041) or newer, or Windows 11, on a 64-bit (x64) PC.**
  STACKS runs inside WSL 2, which needs that.
- **Hardware virtualization switched on** (Intel VT-x / AMD-V in the BIOS/UEFI; on by
  default on most PCs).
- **Up to about 10 GB free on drive C:**, plus room for your music wherever you keep it.
- **An internet connection** during the whole install (it downloads WSL, Python, the
  analysis models and slskd, about 390 MB of them from this page's `v1.0-assets` release).
- **A Spotify Premium account**, and **a Soulseek account** (any username and password:
  Soulseek creates the account the first time you log in).

## Installing

1. Run the installer. It installs WSL and Python if they're missing and sets everything up.
   The first install takes several minutes.
   - **If WSL wasn't installed yet,** Windows restarts once. Sign in again and setup
     continues by itself. Don't move or delete the installer until its last page.
2. STACKS opens in your browser with a short setup screen:
   - **Music library folder:** where STACKS keeps your tracks, database and playlists
     (suggested: your Windows Music folder).
   - **Spotify:** the screen shows how to make your own free Spotify app in about 3 minutes
     (see below).
   - **Soulseek:** your username and password.
   - **Downloads:** which file types to get (for example FLAC first, then MP3), and what to do
     with songs that aren't on Soulseek: keep them on a **Backlog** to try again later, or get
     them from YouTube.
   - **Rekordbox:** optional; switch it on to have tags and playlists synced.
3. A short **getting-started tour** shows where everything is. You can start it again any
   time under **Settings › General**.

### Spotify

STACKS reads your playlists through Spotify's Web API, which only allows that through an
app you register yourself:

- Create the app at [developer.spotify.com/dashboard](https://developer.spotify.com/dashboard)
  with the Redirect URI **`http://127.0.0.1:8000/callback`**, exactly like that (Spotify no
  longer accepts `localhost`). Paste the app's Client ID and secret into STACKS.
- **Connect** (Settings › Accounts) logs you in and brings you back to STACKS by itself.
- Spotify ends a login **180 days** after it started. STACKS warns you in the last two weeks;
  click **Connect again** under Settings › Accounts.

### Soulseek

STACKS runs its own copy of **slskd**, a Soulseek program. Its web page (Run Pipeline ›
**Open web UI**) asks for a login: your Soulseek username and password. If you already run
slskd yourself, close it before you use STACKS.

Many Soulseek users give people who share nothing a low priority. **Settings › Sharing**
chooses what you share (your music library and any other music folders), how many people
can download from you at once and an upload speed limit. Other users see only a shared
folder's name, never its full path.

## Updating

When a new version is out, STACKS shows an **Update available** badge at the top of its
window. Click it, then **Download & install**. Your settings, accounts and music library are
kept. You can also run a newer installer over your existing install by hand (close STACKS
first). Switch the update check off under Settings › General › Updates.

## Uninstalling

Use **Uninstall STACKS** in the Start Menu (or Windows Settings › Apps). It asks whether to
also remove your settings and saved logins. Your music library folder is never touched. WSL
and STACKS' Python environments inside it stay; delete `~/.local/share/stacks-venvs` in WSL
to reclaim their space.

## Problems?

- **Setup failed:** the installer offers to open its log, `C:\ProgramData\STACKS\setup.log`
  (also in the Start Menu under STACKS › *STACKS setup log*).
- **Something in STACKS went wrong:** click **Report bug** at the bottom left of STACKS. It
  copies the recent logs to your clipboard and opens a new issue here. Check the logs for
  anything private before you paste them.

## Licence

STACKS is free to use under the MIT licence ([LICENSE](LICENSE)). It is a Python program:
its code is installed with it, in `C:\Program Files\STACKS`.

STACKS downloads and installs other software, each under its own licence: slskd (AGPL-3.0),
the Essentia analysis models (CC BY-NC-SA 4.0, **non-commercial use only**), and Python and
Ubuntu packages. [NOTICE.md](NOTICE.md) lists each one.

You are responsible for using Spotify, Soulseek and YouTube downloads in line with their terms
and the copyright law where you live.
