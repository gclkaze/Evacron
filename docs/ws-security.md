# evacron WebSocket security (BL-357)

- Bind: 127.0.0.1 only. `ws_server_host` may be empty, `127.0.0.1` or `localhost`; anything else makes start-up fail.
  Any other listener evacron opens (job.trigger streams) must use the same loopback rule.
- Origin: a connection that carries ANY `Origin` header is refused (403). Browsers always send one; native clients
  such as evamon send none. There is no allowlist; a future web UI will add its origin when it exists.
  The `Host` header must also be loopback (DNS-rebinding guard).
- Token: created on first start at `<user config dir>/evacron/ws.token` (`%AppData%` on Windows, `~/.config` on
  Linux), 256 random bits as hex, owner-only (0600; on Windows an ACL for the current user only). Never rewritten,
  never logged (only the file path is). Delete the file to rotate it.
- How a client connects: `Authorization: Bearer <contents of ws.token>` on the WebSocket upgrade request, no
  `Origin` header (evamon's wsclient already sends the bearer header and no Origin). Missing or wrong token: 401.
- Child environment: children get only these variables from the parent. Common: PATH, HOME, USERPROFILE, TEMP,
  TMP, TMPDIR, LANG, LC_ALL, TZ. Windows adds PATHEXT, SystemRoot, SystemDrive, windir, ComSpec, HOMEDRIVE,
  HOMEPATH, APPDATA, LOCALAPPDATA, ProgramData (case-insensitive). Unix adds USER, LOGNAME, SHELL.
- Job ids may not be empty or contain `/`, `\`, `:`, `..` or NUL (they become log directory names).
