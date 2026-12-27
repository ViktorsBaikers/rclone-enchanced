---
title: "TelDrive"
description: "Rclone docs for TelDrive"
versionIntroduced: "v1.69"
---

# TelDrive

TelDrive is a self-hosted file storage solution that uses Telegram
channels as the underlying storage backend. Files are split into chunks,
optionally encrypted, and uploaded as messages in a designated Telegram
channel or group. The TelDrive API server indexes and manages the file
metadata, providing a file-system-like interface over Telegram's storage.

Paths are specified as `remote:path`.

To use TelDrive, you need:

- A running TelDrive server (self-hosted)
- An API key for authentication, made in the web interface of the server

Use the newest rclone and TelDrive server together, and upgrade both at the
same time. Uploads need a server that checks every part before it stores the
file; with an older server they fail instead of storing unchecked data.

## Files and folders

Names are case-sensitive, as on Linux: `Photo.jpg` and `photo.jpg` are two
different files in the same directory.

Modification times are stored with a precision of one second, and MIME types
are stored too. Moving and renaming files and directories, and copying files
from one place in TelDrive to another, happens on the server without a
download. If the server is interrupted during such a copy, it can take up to
90 seconds until it accepts that copy again. Run the command again after that.

`rclone about` shows the space in use. TelDrive has no quota, so there is no
total and no free space.

A mount gets changes that are made elsewhere, for example in the web
interface, from the server as they happen.

When TelDrive does not answer, for example while it is updated, the listing of
a folder waits for it for about 2 minutes, longer if hundreds of folders wait,
and then gives an error. Plex takes a folder with an error for an empty one and
deletes its items. Looking up a file in a folder that has to be listed again,
for example to open it, waits for 1 to 2 minutes. A change of a file or folder
in TelDrive itself, such as to rename or delete it, does not wait. rclone does
not start a mount without TelDrive. A command that starts meanwhile ends after
`--low-level-retries` tries; `--retries` does not repeat the start.
A 404 that TelDrive did not send counts as no answer too: a proxy before it can
give one while TelDrive restarts. The log has one line when TelDrive cannot be
reached and one when it answers again.

### Trash

Deleting a file or directory moves it to the TelDrive trash. Use
`rclone cleanup remote:` to permanently purge all top-level trashed entries
under the configured remote root. Individual entries can be managed by ID:

```console
rclone backend trash-list remote:
rclone backend restore remote: FILE_ID
rclone backend purge remote: FILE_ID
```

## Uploads

A file larger than `--teldrive-chunk-size` is sent in several parts, up to
`--teldrive-upload-concurrency` of them at the same time.

### Interrupted uploads

The server keeps the parts of an interrupted upload for 7 days, unless its
`uploads.session-ttl` says otherwise. If you run the same command again, or if a
mount starts again, rclone goes on with that upload when the path, the size,
the modification time, the MIME type and the encryption setting are the same.

Before it uses a stored part again, rclone reads that part of the source and
compares its checksum. Equal parts are not sent again. If a part differs, the
source has changed: rclone ends the old upload, and the next retry sends the
whole file. A file that is not complete never appears in TelDrive.

If the server no longer has the upload, the file is sent again from the start.

### Moving files

`rclone move` deletes a source file only after the server has confirmed the
file with its size and checksum. For a local source rclone also makes sure that
the file has not changed since its bytes were read. If it cannot tell, it
reads the file once more and compares. A file that changed meanwhile is not
deleted, and the command returns an error.

Another program can still change the file in the moment between this check and
the deletion. Do not write to files while you move them.

### The folder was deleted meanwhile

If somebody deletes the destination folder on the server while a file waits in
the cache of a mount, the file cannot be sent any more. The log then says:

```text
the folder "backup" of this file was deleted on the server: restart rclone, then move the file to another folder of the mount, or write it again
```

The file stays in the cache until you do one of the two.

If the folder was moved away on the server and another folder has its name now,
a file whose upload had begun is held, so that it replaces nothing there. A
mount of crypt over TelDrive does not have this protection.

### Checksums

TelDrive uses its own checksum, `teldrive`: BLAKE3 of every 16 MiB block of the
file, and then BLAKE3 of all these block checksums in order. For an empty file
it is the BLAKE3 checksum of no data. `rclone check` and `--checksum` use it if
the other side can calculate it, as a local disk can.

## Mounting

Use `--vfs-cache-mode writes` or `full` if programs write to the mount. A
changed file is uploaded after it has been closed and not used for
`--vfs-write-back`. Until then its only copy is in the cache directory:

- Changed files, and what is known about their upload, stay in the cache over a
  restart of rclone or of the computer. rclone goes on with them at the next
  start with the same remote and cache directory.
- Do not delete the cache directory to solve a problem with an upload.
- Do not start an older rclone version while files wait in the cache. It does
  not know the record of their uploads.

### Report to the server

A mount or `rclone serve` with a VFS cache tells the TelDrive server what waits
in the cache, so that the web interface can show it: the version of rclone, the
name of the computer, the size and free space of the disk with the cache, and
the files that are not uploaded yet, at most 500 of them, with their path, size,
time until the upload, number of tries, and the reason if a file is held. This
goes only to `api_host`, every 15 seconds while files wait, soon after a change
of the queue, and otherwise each minute. rclone asks a server that does not know
these reports again after an hour. `--disable ReportCacheStatus` turns them off.

Each mount has an ID there, a checksum of the name of the computer and the cache
directory of the mount, which itself is not sent. So after a restart the web
interface goes on with the same entry. If the computer has no name, or a new one
as a container can, each start makes a new entry, and the old one ends after a
short time.

A remote that wraps TelDrive, such as crypt, does not report: the server would
get names that it must not know or cannot find.

### Changes kept in the VFS cache

A changed file stays in the VFS cache until it is uploaded, whatever
`--vfs-cache-max-age`, `--vfs-cache-max-size` and `--vfs-cache-min-free-space`
say. If its metadata can not be read or does not match the data, as after a
power cut, rclone can not tell which parts of the file are good. It then does
not upload the data but renames it, and the mount shows the file from the
remote, if there is one. The same happens to data without metadata if the
remote does not have the file.

Such data is never removed. Each start logs an error with its place:

```text
ERROR : dir/file.txt: vfs cache: data which may hold changes that were not uploaded is kept until you move or delete it: "<cache dir>/vfs/<remote>/dir/file.txt.#vfs-unreadable-meta-1798041194125866319"
```

To get the changes back:

1. Copy the named file out of the cache directory. This works while rclone runs.
2. Compare the copy with the file in the mount. Parts which were never
   downloaded or did not reach the disk read as zeros, and the end can be
   missing.
3. If the copy is the version you want, copy it over the file in the mount.
4. Delete the named file in the cache directory. The message is then gone at
   the next start, and the space no longer counts against the cache size.

Changed and new files are synced to the disk in the background, about a second
after they were written or closed. A power cut costs at most the last second or
so of writes.

## Option notes

- `page_size` accepts 1 to 2000 and defaults to 2000. A value below 1 uses
  100; a value above 2000, the server maximum, is reduced to 2000.
- `hash_enabled = false` only hides the checksums from commands such as
  `rclone check`. Uploads are still checked part by part and as a whole.
- `channel_id` applies to new uploads only. Files that are already stored stay
  in their channel and can be read as before.
- `no_pool` is accepted for compatibility with the upstream TelDrive rclone
  build and has no effect.
- `guarded_upload` is off by default and experimental. With
  `--vfs-write-back` greater than zero, a restart or a rename while a file
  is pending leaves it held until you intervene, see
  [Held files](#held-files-of-guarded-uploads).
- `--max-connections` applies separately to metadata calls, file opens and
  upload parts.

## Configuration

Here is an example of making a remote for TelDrive.

First run:

```console
rclone config
```

This will guide you through an interactive setup process:

```text
No remotes found, make a new one?
n) New remote
d) Delete remote
q) Quit config
n/d/q> n

Enter name for new remote.
name> remote

Option Storage.
Type of storage to configure.
Choose a number from below, or type in your own value.
XX / TelDrive
   \ (teldrive)
Storage> XX

Option api_host.
URL of the TelDrive API server.
Enter a value.
api_host> https://teldrive.example.com

Option api_key.
API key for authentication.
Enter a value.
api_key> YOUR_API_KEY

Configuration complete.
Options:
- type: teldrive
- api_host: https://teldrive.example.com
- api_key: XXXXXXXXXXX
Keep this "remote" remote?
y) Yes this is OK (default)
e) Edit this remote
d) Delete this remote
y/e/d> y
```

<!-- autogenerated options start - DO NOT EDIT - instead edit fs.RegInfo in backend/teldrive/teldrive.go and run make backenddocs to verify --> <!-- markdownlint-disable-line line-length -->
### Standard options

Here are the Standard options specific to teldrive (Tel Drive).

#### --teldrive-api-key

API key for authentication with the TelDrive server.

This is the API token used to authenticate requests. Obtain it from
your TelDrive dashboard or server admin.


Properties:

- Config:      api_key
- Env Var:     RCLONE_TELDRIVE_API_KEY
- Type:        string
- Required:    false

#### --teldrive-api-host

URL of the TelDrive API server.

The base URL for the TelDrive API endpoint (e.g. https://teldrive.example.com).
This is required for all operations.


Properties:

- Config:      api_host
- Env Var:     RCLONE_TELDRIVE_API_HOST
- Type:        string
- Required:    false

#### --teldrive-chunk-size

Upload chunk size.

This is the largest chunk. Files larger than this will be uploaded in
multiple chunks. The chunk size is automatically aligned to the nearest
16 MiB multiple (the BLAKE3 tree hash block size) for optimal hashing
performance.

If more of the streams of --teldrive-upload-concurrency get work with
smaller chunks, of at least 128 MiB, and the upload ends at least 10 %
earlier, it uses those: with 16 streams 2 GiB go in 16 chunks of 128 MiB
instead of 4 of 512 MiB. Several uploads at the same time share the streams.
Files below --multi-thread-cutoff and those of unknown size are sent in
chunks of the full size.

Larger chunk sizes reduce the number of API calls. Uploads of unknown size
use more memory with them: one chunk is buffered per concurrent upload stream.
Minimum: 64 MiB, Maximum: 1984 MiB.


Properties:

- Config:      chunk_size
- Env Var:     RCLONE_TELDRIVE_CHUNK_SIZE
- Type:        SizeSuffix
- Default:     512Mi

#### --teldrive-link-password

Password to set on created public links.

When set, all public links created via the link command will require
this password to access. If not set, links will be publicly accessible.


Properties:

- Config:      link_password
- Env Var:     RCLONE_TELDRIVE_LINK_PASSWORD
- Type:        string
- Required:    false

#### --teldrive-page-size

Number of items to return per page when listing files.

Controls the page size for directory listing API calls. Larger values
reduce the number of API requests needed for directories with many files,
but may increase response time and memory usage for each request.
Values above 2000 (the server maximum) are reduced to 2000.


Properties:

- Config:      page_size
- Env Var:     RCLONE_TELDRIVE_PAGE_SIZE
- Type:        int
- Default:     2000

#### --teldrive-upload-host

Optional alternative URL for upload API calls.

If set, upload chunk requests will be sent to this host instead of
the main api_host. Useful for load-balancing or directing upload
traffic to a different server or CDN endpoint.


Properties:

- Config:      upload_host
- Env Var:     RCLONE_TELDRIVE_UPLOAD_HOST
- Type:        string
- Required:    false

#### --teldrive-encrypt-files

Enable native TelDrive encryption for stored files.

When enabled, files will be encrypted at rest using TelDrive's
built-in encryption before being sent to Telegram. The encryption
keys are managed by the TelDrive server.


Properties:

- Config:      encrypt_files
- Env Var:     RCLONE_TELDRIVE_ENCRYPT_FILES
- Type:        bool
- Default:     false

#### --teldrive-hash-enabled

Advertise BLAKE3 tree hashes for file integrity verification.

Files are split into 16 MiB blocks, each hashed with BLAKE3, then
the block hashes are combined into a final tree hash. This allows
rclone to verify upload integrity and detect modifications.

Disabling this option does not disable current-byte resume comparisons,
verified part acknowledgements, or the required completion manifest.
Uploads require a server supporting the completion manifest protocol.


Properties:

- Config:      hash_enabled
- Env Var:     RCLONE_TELDRIVE_HASH_ENABLED
- Type:        bool
- Default:     true

### Advanced options

Here are the Advanced options specific to teldrive (Tel Drive).

#### --teldrive-upload-concurrency

Number of chunks to upload in parallel per file.

Higher concurrency can speed up large file uploads at the cost of
potential rate-limiting: there is no gain above the number of bots. It also
decides the size of the chunks, see --teldrive-chunk-size. For an upload of
unknown size each concurrent stream also buffers one chunk in memory.


Properties:

- Config:      upload_concurrency
- Env Var:     RCLONE_TELDRIVE_UPLOAD_CONCURRENCY
- Type:        int
- Default:     4

#### --teldrive-channel-id

Telegram channel ID to store uploaded chunks in.

When set, uploads go to this channel instead of the channel currently
selected on the TelDrive server, without changing the selection for
other clients. The channel must already be registered with your
TelDrive account. Uploads fail rather than rolling over to another
channel when this channel is full or unavailable.

Leave at 0 to use the server's selected channel. Requires a TelDrive
server that supports the channelId upload parameter.


Properties:

- Config:      channel_id
- Env Var:     RCLONE_TELDRIVE_CHANNEL_ID
- Type:        int
- Default:     0

#### --teldrive-no-pool

Accepted for compatibility with the upstream TelDrive rclone build.

It has no effect: this build does not use the server-side download
pool switch and never adds d=1 to content requests.


Properties:

- Config:      no_pool
- Env Var:     RCLONE_TELDRIVE_NO_POOL
- Type:        bool
- Default:     false

#### --teldrive-guarded-upload

Use the guarded upload protocol.

When enabled, uploads use the owner-only guarded create, status, part
and complete routes with the server's recovery incarnation and an
immutable destination. The server must support guarded uploads; the
backend refuses rather than falling back to unguarded mutation.

Known limitation: with --vfs-write-back greater than zero, a restart or
a rename while a file is pending leaves it held until an operator
intervenes, and the hold persists across later restarts; not recommended
until fixed.


Properties:

- Config:      guarded_upload
- Env Var:     RCLONE_TELDRIVE_GUARDED_UPLOAD
- Type:        bool
- Default:     false

#### --teldrive-encoding

The encoding for the backend.

See the [encoding section in the overview](/overview/#encoding) for more info.

Properties:

- Config:      encoding
- Env Var:     RCLONE_TELDRIVE_ENCODING
- Type:        Encoding
- Default:     Slash,BackSlash,Del,Ctl,LeftSpace,RightSpace,InvalidUtf8,Dot

#### --teldrive-description

Description of the remote.

Properties:

- Config:      description
- Env Var:     RCLONE_TELDRIVE_DESCRIPTION
- Type:        string
- Required:    false

## Backend commands

Here are the commands specific to the teldrive backend.

Run them with:

```console
rclone backend COMMAND remote:
```

The help below will explain what arguments each command takes.

See the [backend](/commands/rclone_backend/) command for more
info on how to pass options and arguments.

These can be run on a running backend using the rc command
[backend/command](/rc/#backend-command).

### trash-list

List top-level trashed files and directories.

```console
rclone backend trash-list remote: [options] [<arguments>+]
```

Lists top-level trashed entries reachable from the configured remote root.

The result is returned as TelDrive file metadata including each entry ID.

### restore

Restore a trashed file or directory by ID.

```console
rclone backend restore remote: [options] [<arguments>+]
```

Restores one trashed file or directory.

Usage:

    rclone backend restore teldrive: FILE_ID

### purge

Permanently purge a trashed file or directory by ID.

```console
rclone backend purge remote: [options] [<arguments>+]
```

Schedules permanent deletion of one trashed file or directory and its subtree.

Usage:

    rclone backend purge teldrive: FILE_ID

<!-- autogenerated options stop -->

## Held files of guarded uploads

This section matters only if you have set `guarded_upload = true`.

A guarded write that conflicts with a change on the server is held. Its bytes
stay readable from the mount, it is not uploaded, and the mount refuses to
delete, rename or remove it. Usually you solve the conflict at the destination,
and the upload goes on.

If that is not possible, stop rclone and move the whole cache aside:

```console
rclone quarantine --cache-root DIR --target DIR --publication absent
```

`--publication` says whether the server has stored the held files, `absent` or
`committed`. The command compares it with the record in the cache and refuses if
they differ.

The command never deletes anything. It copies the held files and a list of them
to the target directory, compares every copy with the list, and then moves the
cache there in one rename. It first checks that:

- the cache root is a private directory of yours with mode `0700` that holds
  exactly `vfs` and `vfsMeta`;
- no rclone uses the cache root;
- the cache has all the bytes of every held file, and no other file waits for
  its upload;
- the target directory does not exist yet and is on the same file system as the
  cache root.

If one of these is not true, it changes nothing and says why. Afterwards the
target directory holds:

```text
manifest.json          per file: path, reason, upload session, size, SHA-256,
                       and whether the server has stored it
held/<remote path>     a copy of each held file
state/                 the original cache root
```

Take the files you need from `held/`. Delete the target directory yourself when
you no longer need it.

### Files that are held as not complete

If rclone or the machine stops while a program writes a file, the cache has only
a part of it. An upload could replace a good version on the remote, so rclone
holds such a file: the mount shows it, but it is not uploaded. Each start logs an
error, and the stop says how many there are. If the mount runs with `--rc`,
`rclone rc vfs/queue` lists them at any time, with the reason in `held`. The
error is:

```text
ERROR : dir/file.mkv: vfs cache: rclone or the machine stopped before this file was written in full, so it is not uploaded (45Mi, the remote keeps the version before it): copy it again, or if you know that it is complete, copy it to another name and move that over it; deleting it here also deletes the version on the remote
```

A new copy of the file from its source works, but not with `rsync --inplace` or
another program that does not cut the file to nothing first. A complete file that
is moved over it works too. The rest depends on how the file was written:

| Held file | Uploaded by itself once | If you know that it is complete |
|---|---|---|
| New, or cut to nothing and written again, as by `cp` | it is at least 1 MiB longer than when it was found, as after a download that was resumed | way 1 |
| Its size was set first, or it lost data in a power cut: parts are missing | all missing parts are written, as by a torrent client | way 2, as the error names the parts and a path |
| Its program first wrote zeros where the data will be, as `aria2c` can do | at least 1 MiB of the zeros is replaced | way 1 |
| Changed in place, as by `rsync --inplace` or a torrent client over an older file, or a download that goes on with a file which was uploaded already | never: it can be a mix of two files, whatever is added | way 1 |

The log says when a file is uploaded after all, and when a write was not enough.
These leave a file held:

- a new tag, also at its end, or another small change, a new time or a new name;
- the end of a resumed download, if less than 1 MiB of it was left: use way 1;
- a cut, also to nothing, without data written after it;
- a larger size without the data for it. The added part then counts as missing;
- for a file changed in place, all writes until it is cut to nothing, as nothing
  shows which changes are missing.

So two programs can complete a file that was changed in place, and it is still held:

- a download that goes on where it stopped, as with `wget -c`, `curl -C -` or
  `rsync --append`, if the first part of the file had been uploaded already;
- a second `rsync --inplace` from the source.

Use way 1 when the program has ended without an error.

What several programs add to one of the other kinds counts together, also with
restarts of rclone between them. Replaced zeros only count until rclone is started
again. If rclone stops again while a program writes the file, it counts from the
size at that stop. A download that was resumed and then stopped by its own program
counts as completed after 1 MiB, though it is not.

A held file can be complete, for example if its program had not closed it yet.
For the first kind in the table, compare its size with the source, or play its
end. The other kinds have their full size from the start, so compare the
contents with the source, as with `cmp`. The error names missing parts and says
if a program was changing the file in place. If you do not know how it was
written, the size is not enough. If it is not complete, or you are not sure,
copy it again from its source.

Way 1: run in its folder in the mount:

```sh
cp X X.new && mv X.new X
```

Way 2, only if the error names a path in the cache directory: `cp` in the mount
can say "Input/output error" here. A program can leave empty parts in a complete
file, but they can also be what a power cut has cost. After a power cut a
torrent client stops with this error too when it checks the file: let it
download to another folder, and copy that file over this one. Copy the file from
that path to a place outside of the mount, and that copy over the file in the
mount:

```sh
cp '<path in the cache directory>' <other folder>/X && cp <other folder>/X X
```

Never do that with a file for which the error names no path: the cache can have
only a part of it.

Do not delete a held file in the mount to get rid of it: if the remote has a
file with this name, that is deleted too.

Two other kinds of files also wait in the cache. Their errors name the way out:

- the remote has another file with this name: rename this one or delete the
  other one on the remote. rclone looks again every 5 minutes and then uploads
  this one, without a restart. If a program writes this one again, it replaces
  the other one. If the other one has the same size and hash, as when a kill came
  right after the upload, rclone takes this one as uploaded by itself;
- data whose metadata can not be read, see above.

## Limitations

Invalid UTF-8 bytes will be replaced as they can't be used in JSON
strings. Filenames containing certain special characters may be encoded
as configured by the `--teldrive-encoding` option.
