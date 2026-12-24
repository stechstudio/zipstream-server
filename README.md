# zipstream-server

The hand-off server for [laravel-zipstream](https://github.com/stechstudio/laravel-zipstream). Your Laravel app decides what goes in a zip, then hands the download to this server, and the PHP worker is free in milliseconds. The server streams the zip straight from S3, URLs or local disk, using about half the CPU PHP does, and under 1 MB of memory per download.

```php
return Zip::create('photos.zip', $files)->handoff();
```

If the server isn't running, the package streams the zip with PHP as before.

## How it works

1. Laravel signs the zip's file list and POSTs it to the server over a Unix socket.
2. The server replies with a one-time download ID.
3. Laravel returns an empty response with `X-Accel-Redirect: /_zipstream/<id>`.
4. nginx hands the request to the server, which streams the zip.
5. When the download ends, the server POSTs a signed callback, and the package fires `ZipHandoffComplete`.

### Cache and save

`cache()` and `saveTo()` work with `handoff()` too. The list then names a target: a local path, or a presigned S3 `PUT` URL that Laravel signs, so the server never holds cloud credentials.

- **Cache:** the server writes a copy while the visitor downloads. If the visitor leaves, it keeps building the zip into the cache alone. The callback says how the cache went.
- **Save:** the server writes the zip and replies once the file is there. If the app hangs up first, the save is cancelled and nothing is left behind.

A local target is written to `<path>.part-<id>` and renamed when complete, so a half-written zip never sits at the path. S3 only creates the object when the whole upload succeeds.

## From Laravel

Let the package install and run the server. Each app gets its own server, set up from the app's own config:

```sh
php artisan zipstream:install   # download, verify, and print the nginx block
php artisan zipstream:serve     # the daemon command, for Ploi, Forge, supervisor or systemd
```

The package's [README](https://github.com/stechstudio/laravel-zipstream#hand-off-the-zip) has the full steps, including deploys and upgrades. [`deploy/zipstream.service`](deploy/zipstream.service) is a systemd unit for `zipstream:serve`.

## Reloads and restarts

The server runs as a parent process that holds the socket (or, in service mode, the TCP port), and a worker that serves it. A parent restarted while old workers still hold the port waits up to 5 seconds for it. The parent starts a new worker when `config.json` changes, when the binary it was started from changes (it follows a symlink such as `bin/current`), or on `SIGHUP`. Once the new worker is ready, the old one stops taking downloads and finishes the ones it is streaming, for up to 30 minutes. If the new worker fails to start, the old one keeps serving. A reload applies a new `socket_mode` to the socket. A new `socket` path can't be applied in place, so the parent stops and leaves the restart to the supervisor.

Only one parent can hold a socket: a second one on the same config exits with an error. If the socket file is removed or replaced, the parent stops too.

On `SIGTERM` the parent tells its workers to finish up and exits at once, so a restart never waits on downloads, and none are cut off. Under systemd this needs `KillMode=process`; otherwise systemd kills the workers too.

`GET /health` over the socket reports the build, when the worker started, the hash of its config, and the downloads in progress. Older workers still finishing downloads no longer answer it, so each one writes its count to `<socket>.draining.<pid>` and holds a lock on that file until it exits. A file nobody holds a lock on is stale, and the next parent removes it.

## Manual install

Without the Laravel package's commands, one server can serve every app on a box.

**1. Install the binary** from the [latest release](../../releases):

```sh
curl -fsSL https://github.com/stechstudio/zipstream-server/releases/latest/download/zipstream-local-linux-amd64.gz \
  | gunzip | sudo install -m 755 /dev/stdin /usr/local/bin/zipstream-local
```

Check it against `checksums.txt` on the release page.

**2. Write `/etc/zipstream/config.json`**, with one entry per app:

```json
{
  "socket": "/run/zipstream/zipstream.sock",
  "socket_mode": "0660",
  "pending_dir": "/var/lib/zipstream/pending",
  "apps": [
    {
      "key": "my-app",
      "secret": "a long random string",
      "allowed_roots": ["/home/forge/my-app.com/storage/app"]
    }
  ]
}
```

- `key` and `secret` must match the app's `ZIPSTREAM_HANDOFF_KEY` and `ZIPSTREAM_HANDOFF_SECRET`. Make the secret with `openssl rand -hex 32`, use a different one per app, and set it in the app's `.env`: without it, the app derives its own from `APP_KEY`.
- `allowed_roots` lists the folders the server may read local files from, for that app only. S3 and URL files don't need it.
- `pending_dir` keeps download IDs on disk, so an ID made just before a reload still works after it. Without it, IDs live in memory.
- Make the file readable only by the server's user: `chmod 600`.

**3. Run it with systemd.** Start from [`deploy/zipstream.service`](deploy/zipstream.service), and replace its `WorkingDirectory` and `ExecStart` lines with:

```ini
ExecStart=/usr/local/bin/zipstream-local -config /etc/zipstream/config.json
RuntimeDirectory=zipstream
```

Set `User` and `Group` so PHP-FPM's user can reach the socket, for example `forge` with group `www-data` and socket mode `0660`. Keep `KillMode=process`.

**4. Add the nginx block** from [`deploy/nginx.conf`](deploy/nginx.conf) to each site's `server { }` block, then reload nginx:

```nginx
location /_zipstream/ {
    internal;
    proxy_pass http://unix:/run/zipstream/zipstream.sock:/zips/;
    proxy_buffering off;
    proxy_read_timeout 1h;
}
```

Without this block, customers get empty downloads. `internal` stops anyone from requesting the location directly.

**5. Check the whole path** from the app, with `ZIPSTREAM_HANDOFF_SOCKET=/run/zipstream/zipstream.sock` in its `.env`:

```sh
php artisan zipstream:handoff-check
```

## Service mode

For apps that can't change their nginx config, such as apps on Laravel Cloud. The server runs on its own box, and the app redirects the visitor to it instead of using `X-Accel-Redirect`. One service serves many apps, each with its own key and secret.

Set `listen` in place of `socket` and the server is in service mode. In service mode it:

- refuses local files and local cache or save targets, with `bad_path`. It reads only URLs (presigned S3 links from the app) and inline data, and writes only to presigned `PUT` URLs. It holds no cloud credentials.
- refuses to connect to private addresses: loopback, private networks, link-local (including `169.254.169.254`, EC2's metadata service), carrier-grade NAT, multicast and unspecified addresses. The check runs on the address actually dialled, so a DNS name or a redirect that leads there is refused too. A size lookup that hits one is refused with `blocked_address`. Proxy settings in the environment are ignored, since a proxy would get around the check.
- answers `GET /health` with only the protocol versions and the build, since it's public.

`allow_private_addresses: true` turns the address check off. It's for tests and local development only, and the server logs a warning when it's on.

### Install on a Ploi-managed box

1. **Create a server in Ploi** with no IAM instance role. In EC2, require IMDSv2 with a hop limit of 1. The address check already blocks the metadata service; this is a second lock.
2. **Install the binary.** Download `zipstream-local-linux-amd64.gz` (or `-arm64`) and `checksums.txt` from the [latest release](https://github.com/stechstudio/zipstream-server/releases/latest), check the checksum, unzip it to `/opt/zipstream/zipstream-local`, and make it executable.
3. **Add a user and folders:**
   ```sh
   useradd --system --no-create-home --shell /usr/sbin/nologin zipstream
   mkdir -p /etc/zipstream /var/lib/zipstream/pending
   chown -R zipstream: /var/lib/zipstream
   ```
4. **Write `/etc/zipstream/config.json`** from [`deploy/config-service.example.json`](deploy/config-service.example.json). Give each app a key and its own long random secret (`openssl rand -hex 32`), and put the same pair in that app's `ZIPSTREAM_HANDOFF_KEY` and `ZIPSTREAM_HANDOFF_SECRET`. Set `pending_dir`, so a reload keeps download IDs handed out just before it. Make the file readable by `zipstream` only.
5. **Run it** with [`deploy/zipstream-service.service`](deploy/zipstream-service.service) under systemd (`systemctl reload zipstream-service` reloads it), or as a Ploi daemon running `/opt/zipstream/zipstream-local -config /etc/zipstream/config.json` as `zipstream`, with `kill -HUP` on the parent to reload.
6. **Add a Ploi site** for the service's domain, such as `zips.example.com`, turn on Let's Encrypt, and replace its `location /` with [`deploy/nginx-service.conf`](deploy/nginx-service.conf).
7. **Point each app at it** (`ZIPSTREAM_HANDOFF_DRIVER=service`, `ZIPSTREAM_HANDOFF_URL=https://zips.example.com`) and run `php artisan zipstream:handoff-check` from the app.

To cut an app off, delete its entry from `config.json`; the server reloads on its own.

Every byte goes from S3 to the service to the visitor, so the box pays for the outgoing traffic. Size its bandwidth for your downloads, not its CPU.

## Limits

- Files are stored, never compressed.
- A presigned S3 URL dies when the credentials that signed it expire. With EC2 instance-role credentials that can be under an hour. A download still running then fails on the next file.
- A source that sends nothing for 30 seconds fails the zip, and so does one that gives no answer in 30 seconds on each of three tries. The visitor gets a cut-off download, and the callback reports the error.
- Inline data (`addRaw`) is capped at 8 MB per zip. In service mode, nginx's `client_max_body_size` has to fit the whole list; inline data grows by a third on the way.
- An unused download ID expires after 60 seconds, and an ID works once.
- A zip saved or cached to S3 is capped at 5 GB, the most one S3 `PUT` takes. PHP has the same limit. A save over it is refused with `target_too_large`; a cache over it is skipped and the download goes ahead.
- A cache moves at the visitor's pace. S3 drops an upload that gets no data for about 20 seconds, so a visitor who pauses a big download fails an S3 cache. The download is unaffected, and the next one tries again.

## Develop

```sh
go test ./...          # add -short to skip the 5 GB Zip64 test
go build -o bin/zipstream-local ./cmd/zipstream-local
```

The protocol is in the package's design doc. `internal/` holds the shared core, and `cmd/zipstream-local` runs both modes: a Unix socket for the same box, or `listen` for service mode.
