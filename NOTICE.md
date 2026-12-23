# Third-party software

STACKS itself is MIT-licensed ([LICENSE](LICENSE)). That licence covers the STACKS source
code only. The installer bundles none of the software below: it downloads or installs each
part on your PC during setup, and each stays under its own licence.

## Downloaded by the installer

| Component | Licence | Used for |
|---|---|---|
| [slskd](https://github.com/slskd/slskd) 0.25.1 | AGPL-3.0 | The Soulseek client STACKS starts and talks to. Run unmodified; its licence is in `slskd\LICENSE`. |
| [Essentia](https://essentia.upf.edu/models.html) models (Music Technology Group, Universitat Pompeu Fabra) | CC BY-NC-SA 4.0: attribution, **non-commercial use only** | The sound analysis in the Embed stage. |

## Installed from PyPI

Into STACKS's own Python environments in WSL, at the versions pinned in `constraints.txt`
(in the STACKS program folder). The licences below come from each package's metadata.

| Package | Licence |
|---|---|
| essentia-tensorflow | AGPL-3.0-only |
| mutagen | GPL-2.0-or-later |
| fastapi, pydantic, spotipy, pyrekordbox, rapidfuzz | MIT |
| uvicorn, starlette, numpy, pandas, scikit-learn, scipy, numba | BSD-3-Clause (numpy also includes 0BSD, MIT, Zlib and CC0-1.0 parts) |
| umap-learn, hdbscan, pynndescent | BSD |
| matplotlib | Matplotlib licence (PSF-based) |
| requests | Apache-2.0 |
| sqlcipher3-wheels | zlib/libpng |
| yt-dlp | Unlicense |

These packages pull in further dependencies of their own, each under its own licence.

## Installed from Ubuntu (apt, inside WSL)

| Package | Licence | Used for |
|---|---|---|
| ffmpeg | GPL-2.0-or-later (Ubuntu builds it with `--enable-gpl`); its parts are LGPL-2.1+ | Audio conversion and waveforms |
| libchromaprint-tools (`fpcalc`) | LGPL-2.1+ | Audio fingerprints |
| nodejs | MIT (Expat), plus parts under other licences | The JavaScript runtime yt-dlp uses for YouTube |
| python3.11 | PSF License | Runs STACKS |

## Your responsibility

Use Spotify, Soulseek and YouTube downloads in line with their terms and with the
copyright law where you live.
