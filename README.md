# zipstream-server

The hand-off server for [laravel-zipstream](https://github.com/stechstudio/laravel-zipstream). Your Laravel app decides what goes in a zip, then hands the download to this server, and the PHP worker is free in milliseconds. The server streams the zip straight from S3, URLs or local disk, using about a third of the CPU PHP does, and under 1 MB of memory per download.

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

The package's [README](https://github.com/stechstudio/laravel-zipstream#hand-off-downloads-to-zipstream-server) has the full steps, including deploys and upgrades. [`deploy/zipstream.service`](deploy/zipstream.service) is a systemd unit for `zipstream:serve`.

## Reloads and restarts

The server runs as a parent process that holds the socket, and a worker that serves it. The parent starts a new worker when `config.json` changes, when the binary it was started from changes (it follows a symlink such as `bin/current`), or on `SIGHUP`. Once the new worker is ready, the old one stops taking downloads and finishes the ones it is streaming, for up to 30 minutes. If the new worker fails to start, the old one keeps serving. A reload applies a new `socket_mode` to the socket. A new `socket` path can't be applied in place, so the parent stops and leaves the restart to the supervisor.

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

## Limits

- Files are stored, never compressed.
- A presigned S3 URL dies when the credentials that signed it expire. With EC2 instance-role credentials that can be under an hour. A download still running then fails on the next file.
- Inline data (`addRaw`) is capped at 1 MB per zip.
- An unused download ID expires after 60 seconds, and an ID works once.
- A zip saved or cached to S3 is capped at 5 GB, the most one S3 `PUT` takes. PHP has the same limit. A save over it is refused with `target_too_large`; a cache over it is skipped and the download goes ahead.
- A cache moves at the visitor's pace. S3 drops an upload that gets no data for about 20 seconds, so a visitor who pauses a big download fails an S3 cache. The download is unaffected, and the next one tries again.

## Develop

```sh
go test ./...          # add -short to skip the 5 GB Zip64 test
go build -o bin/zipstream-local ./cmd/zipstream-local
```

The protocol is in the package's design doc. `internal/` holds the shared core, and `cmd/zipstream-local` is the same-box entry point. A separate-service entry point can sit beside it later.
