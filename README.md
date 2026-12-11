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

## Install

One server runs per box and serves every Laravel app on it.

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
  "apps": [
    {
      "key": "my-app",
      "secret": "a long random string",
      "allowed_roots": ["/home/forge/my-app.com/storage/app"]
    }
  ]
}
```

- `key` and `secret` must match the app's `ZIPSTREAM_HANDOFF_KEY` and `ZIPSTREAM_HANDOFF_SECRET`. Make the secret with `openssl rand -hex 32`, and use a different one per app.
- `allowed_roots` lists the folders the server may read local files from, for that app only. S3 and URL files don't need it.
- Make the file readable only by the server's user: `chmod 600`.

**3. Run it with systemd** using [`deploy/zipstream.service`](deploy/zipstream.service):

```sh
sudo cp deploy/zipstream.service /etc/systemd/system/
sudo systemctl enable --now zipstream
```

Set `User` and `Group` so PHP-FPM's user can reach the socket. The unit runs as `forge` with group `www-data`, and the socket is mode `0660`. A restart lets downloads in flight finish for up to 30 minutes.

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

**5. Check the whole path** from the app:

```sh
php artisan zipstream:handoff-check
```

## Limits

- Files are stored, never compressed.
- A presigned S3 URL dies when the credentials that signed it expire. With EC2 instance-role credentials that can be under an hour. A download still running then fails on the next file.
- Inline data (`addRaw`) is capped at 1 MB per zip.
- An unused download ID expires after 60 seconds, and an ID works once.

## Develop

```sh
go test ./...          # add -short to skip the 5 GB Zip64 test
go build -o bin/zipstream-local ./cmd/zipstream-local
```

The protocol is in the package's design doc. `internal/` holds the shared core, and `cmd/zipstream-local` is the same-box entry point. A separate-service entry point can sit beside it later.
