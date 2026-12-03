# Inkbound updates

The desktop app (first installed as Chaos Anchor, then Doodle Duels) downloads new versions of the game from here automatically.
Since version 236 the app opens a game picker: **Doodle Duels** or **Inkbound**. Both games are packed into index.html (built by combo/build.py). Online play runs on the server in `server/`, which also serves the game in any browser.
Files: `version.json` (latest version number and fingerprint) and `index.html` (the whole game in one file).
