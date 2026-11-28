# Replacing Neolink with go2rtc (Baichuan source)

go2rtc of this fork talks the Reolink Baichuan protocol itself (`bc://` source), so it can take the place of a
[Neolink](https://github.com/QuantumEntangledAndy/neolink) container: it serves the camera streams over RTSP and, with the
`livehls` module, as plain live HLS (fMP4, no audio) for players that cannot do RTSP. There is no second hop from Neolink to go2rtc.

| file | purpose |
|---|---|
| `go2rtc.yaml` | two example cameras, `main` and `sub` each, RTSP on 8554, livehls on 8580 |
| `.env.example` | camera users, passwords, UIDs and the pinned image version |
| `docker-compose.yml` | the container with a health check |
| `unraid-go2rtc.xml` | the same as an Unraid Docker template |

## Prepare, then cut over

Do the preparation first, the container swap last. Neolink and go2rtc both default to host port 8554, so they cannot run side by
side on the same host port; keep Neolink stopped, not deleted.

1. **Pick an image tag that contains the `livehls` module** (a release of this fork newer than the ones without it, see the release
   notes). An older image still starts and passes the health check, but nothing listens on 8580. After the first start the log must
   show the livehls listener, check `docker compose logs go2rtc`.
2. **Prepare the config (once):** copy `go2rtc.yaml` to `config/go2rtc.yaml` (`mkdir -p config && cp go2rtc.yaml config/`;
   Unraid: to the appdata folder), then edit the copy: the cameras, and `livehls.allow` set to the CIDR of the clients that may
   fetch HLS. Do not repeat this copy later, it would overwrite your edits. (The Unraid section below has a no-clobber `cp -n` that
   only copies when the file is absent: an alternative for a fresh Unraid install that skips this step, safe to rerun.)
3. **Prepare the variables:** `cp .env.example .env`, fill in users, passwords and UIDs, set `GO2RTC_VERSION` to the tag from
   step 1. Special characters in passwords must be URL-encoded (`@` becomes `%40`), see `.env.example`. `.env` is git-ignored.
4. **Stop Neolink** (`docker stop <neolink>`), keep the container and its config.
5. **Start go2rtc:**

   ```sh
   docker compose up -d
   docker compose logs -f go2rtc
   ```

The container refuses to start unless `/config/go2rtc.yaml` is a readable, non-empty **regular file**: a missing file, an empty
file, a directory of that name and an unreadable file all end in `/config/go2rtc.yaml must be a readable, non-empty regular file`
and an exit. That is deliberate: go2rtc without a config would start with its defaults, including an admin API open on all
interfaces.

### Unraid

1. Copy `unraid-go2rtc.xml` to `/boot/config/plugins/dockerMan/templates-user/my-go2rtc-reolink.xml` on the server (the flash
   drive, for example over SMB at `\\<server>\flash\config\plugins\dockerMan\templates-user\`). The `my-` prefix is the name Unraid's
   Docker manager itself uses for a saved user template; with another name two files of the same container name can exist and an
   update may pick the original placeholder one. If `my-go2rtc-reolink.xml` already exists it holds your edited settings: **do not
   overwrite it**, keep it (and just update the tag in the container's edit page).
2. Create the appdata folder and put the config there before the first start:
   `mkdir -p /mnt/user/appdata/go2rtc-reolink && cp -n go2rtc.yaml /mnt/user/appdata/go2rtc-reolink/` (`-n` copies only if the file is
   absent: an existing `go2rtc.yaml` holds your camera settings and the HLS allowlist, never overwrite it).
3. Stop the Neolink container (Docker tab), keep it.
4. Docker tab → **Add Container** → **Template** dropdown → pick **go2rtc-reolink** under *User templates* (the file is `my-go2rtc-reolink.xml`, Unraid shows the name without the `my-` prefix).
5. Replace the tag in **Repository** (`ghcr.io/privatecoder/go2rtc:1.9.15-baichuan.N`) with the release from step 1 above, enter the
   camera users, passwords (masked fields) and UIDs, check the appdata path and the two ports, then **Apply**.

The template runs the same guarded command as the Compose file (`Post Arguments`), so an empty appdata folder (or a directory or
unreadable file named `go2rtc.yaml`) makes the container exit with `/config/go2rtc.yaml must be a readable, non-empty regular file`
instead of starting an open admin API.

## Migrating from Neolink

RTSP paths change as follows (default port 8554 in both):

| Neolink | go2rtc |
|---|---|
| `rtsp://host:8554/<cam>/mainStream` | `rtsp://host:8554/<cam>/main` |
| `rtsp://host:8554/<cam>/subStream` | `rtsp://host:8554/<cam>/sub` |

Neolink-style aliases (`<cam>`, `<cam>/mainStream`, ...) resolving to the same stream are planned but not available yet, so change
the URLs in your clients (Frigate, Home Assistant, ...) when you switch. Neolink's `[[cameras]]` entries map to go2rtc `streams:` keys:
one `"<cam>/main"` and one `"<cam>/sub"` per camera, the source is `bc://user:password@<UID or IP>?stream=main|sub`.

## Adding a camera

1. Add its variables to `.env` (`NEWCAM_USER`, `NEWCAM_PASSWORD`, `NEWCAM_UID`) and, for Unraid, as Variables in the template.
2. Add `"newcam/main"` and `"newcam/sub"` to `streams:` in `config/go2rtc.yaml` (UID form, or the commented by-IP form).
3. Optionally add a `livehls.streams` alias.
4. Restart: `docker compose up -d --force-recreate` (changed `.env` values need a recreate, not only a restart).

## Live HLS

Each alias in `livehls.streams` is served at `http://<host>:8580/<alias>.m3u8` (for the example `http://<host>:8580/frontdoor.m3u8`),
with a 1 second target (`target` accepts a whole number of seconds from 1 to 10; fractions are rejected), HEVC as `hvc1` and H.264 as `avc1`.
**Scope:** a stream used for live HLS must have exactly one configured source, a `bc://` URL; anything else (RTSP, several sources,
templates) disables the whole livehls module at startup and the log names the alias and the reason, never the URL. Other readers
(RTSP, WebRTC, Frigate) of that `bc://` stream keep working. Only configured aliases exist, unknown paths answer 404. Use `allow` to
restrict who may fetch it, there is no login on this port. Without `warm: true` the camera is connected on the first request and
released `idle` after the last one. The module is off when the `livehls` block or its `listen` is missing.

### Changing a stream that live HLS uses

While the livehls module runs, every stream named in `livehls.streams` is **fixed**: the API refuses (HTTP 409, "stream is
protected") a changed or replaced source (`PUT`/`PATCH` of the stream or of any other name that links to it), deleting it,
adding a link to it from another name, an incoming publisher (WHIP, RTSP/RTMP/HTTP push, ffmpeg API) and a `play` destination. Reading it
(RTSP, WebRTC, Frigate, the HLS viewers) and every other stream work as usual. This is deliberate: swapping the source of a stream
that is being read could open a second connection to the camera, which the one-connection rule forbids.

To change such a stream (new URL, another camera, another alias):

1. Edit `go2rtc.yaml` (the stream under `streams:` and/or the alias under `livehls.streams`).
2. Restart the container after the old one exited: `docker compose up -d --force-recreate` (Unraid: **Apply**). Clients reconnect on
   their own, the HLS players retry on the 503 they get while the camera connects.

Streams that are not listed under `livehls.streams` can still be changed at runtime.

## One connection per stream

Every stream key is **one** connection to the camera while it is watched; RTSP clients, HLS viewers and the `warm` window all share
it, a second viewer never opens a second connection. `main` and `sub` are different streams, so a client reading both uses two. This is
what keeps cameras with few simultaneous connections happy. Do not define the same camera under several keys unless you want several
connections.

## Networking

- **Bridge** (the default in the examples) is enough for UID sources (P2P hole punch or Reolink relay, outgoing UDP) and for IP sources
  (TCP port 9000). Only 8554 and 8580 are published.
- **Host or macvlan** networking is needed for `discovery=local` by LAN **broadcast**, because the broadcast has to reach the cameras.
  With `discovery=local&addr=<camera IP>` go2rtc sends to that one address, so a bridge network works as long as UDP to that address is
  routable from the container.
- **RTSP (8554) has no login** in this example and is published on all host interfaces: it assumes a trusted LAN. The `livehls.allow`
  list protects port 8580 only. If other networks can reach the host, restrict 8554 with the firewall or publish it on a specific
  address (`192.168.1.10:8554:8554`), or set `rtsp: username` / `password` in `go2rtc.yaml` (clients then need the credentials).
- The admin API/WebUI is on `127.0.0.1:1984` inside the container on purpose, see the next section to expose it.

See [internal/bc/README.md](../../internal/bc/README.md) for all `bc://` parameters.

## Exposing the admin API (optional)

Only do this on a trusted network and always with credentials.

The credentials travel as environment variables and are pasted, quoted, into the YAML text before it is parsed. So they must
round-trip safely: the **user** may contain only letters, digits and `-` `_` `.`; the **password** only letters, digits and
`-` `_` `.` `~` `!` `#` `+` `=` `,` `/` `@`. Never use a double quote, a backslash, `$`, braces, whitespace or non-ASCII
characters (they would end the quoted string or be re-interpreted, which can leave an empty or missing credential and with it
no authentication).

1. **Set real values** (non-empty, the password long and random):
   - Compose: `API_USER=...` and `API_PASSWORD=...` in `.env`.
   - Unraid: fill the two Variables *API user* and *API password* (the password field is masked) in the container's edit page and
     click **Apply** before publishing anything.

   An unset variable would stay the literal text `${API_PASSWORD}` in the config, and an empty username switches authentication off.
2. In `config/go2rtc.yaml` (Unraid: the appdata copy) **replace** the whole `api:` block (do not add a second `listen:` to it, that
   is a duplicate-key error and the API would keep its open default) with:

   ```yaml
   api:
     listen: ":1984"
     username: "${API_USER}"
     password: "${API_PASSWORD}"
   ```

3. Publish the port: add `"1984:1984"` to `ports:` in `docker-compose.yml` (Unraid: add a port 1984 to the container), then
   `docker compose up -d --force-recreate` (Unraid: **Apply**).
4. **Verify from another machine that both hold** (export the values first, `export API_USER=... API_PASSWORD=...`):

   ```sh
   curl -s -o /dev/null -w '%{http_code}\n' http://<host>:1984/api                                # anonymous: must print 401
   curl -s -o /dev/null -w '%{http_code}\n' -u "$API_USER:$API_PASSWORD" http://<host>:1984/api   # credentials: must print 200
   ```

   If either check fails, **withdraw the port immediately** (remove `1984:1984` and recreate; Unraid: remove the port and Apply),
   then check the variables and the block from step 2. A `200` for the anonymous request means authentication is off; a `401` for the
   correct credentials usually means a character outside the allowed set changed them. The health check keeps working either way: it
   connects from loopback inside the container.

## Health check

The compose file and the Unraid template run `curl -fsS http://127.0.0.1:1984/api` inside the container every 30 seconds
(`docker compose ps` shows `healthy`). It checks that go2rtc runs, not that each camera is reachable: look at
`docker compose logs go2rtc` or, from inside the container, `curl -s http://127.0.0.1:1984/api/streams`.

## Rollback

Stop go2rtc (`docker compose stop`) and start the old Neolink container again, then switch the client URLs back. Keep the Neolink
container and its config stopped, not deleted, until you are sure.
