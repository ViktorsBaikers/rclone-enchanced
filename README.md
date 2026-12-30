<!-- markdownlint-disable-next-line first-line-heading no-inline-html -->
[<img src="https://rclone.org/img/logo_on_light__horizontal_color.svg" width="50%" alt="rclone logo">](https://rclone.org/#gh-light-mode-only)
<!-- markdownlint-disable-next-line no-inline-html -->
[<img src="https://rclone.org/img/logo_on_dark__horizontal_color.svg" width="50%" alt="rclone logo">](https://rclone.org/#gh-dark-mode-only)

[Releases](https://github.com/ViktorsBaikers/rclone-enchanced/releases) |
[TelDrive backend](docs/content/teldrive.md) |
[TelDrive server](https://github.com/ViktorsBaikers/teldrive-enchanced) |
[rclone documentation](https://rclone.org/docs/) |
[Contributing](CONTRIBUTING.md)

[![Release](https://img.shields.io/github/v/release/ViktorsBaikers/rclone-enchanced)](https://github.com/ViktorsBaikers/rclone-enchanced/releases/latest)
[![Build](https://github.com/ViktorsBaikers/rclone-enchanced/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/ViktorsBaikers/rclone-enchanced/actions/workflows/release.yml)

# rclone-enchanced

Rclone *("rsync for cloud storage")* is a command-line program to sync files and
directories to and from different cloud storage providers.

This fork adds the backend `teldrive`, which stores files in Telegram through a
[TelDrive server](https://github.com/ViktorsBaikers/teldrive-enchanced). It also
repairs faults in the mount and its cache that could stop playback or damage
files waiting for upload. All other storage providers come from rclone, and the
command is still `rclone`.

It needs teldrive-enchanced 1.0.0 or later. It cannot upload to the original
TelDrive 2.0.20.

- [Compared with the originals](#compared-with-the-originals)
- [Install](#install)
- [Connect to TelDrive](#connect-to-teldrive)
- [Replace an older version](#replace-an-older-version)
- [Known limits](#known-limits)
- [Storage providers](#storage-providers)

## Compared with the originals

We compared this fork with version 1.76.1 of
[tgdrive/rclone](https://github.com/tgdrive/rclone), the original rclone with the
TelDrive backend, on one Linux machine. The fork was tested with builds from 24 to
26 December 2026, the last days before 1.0.0.

| Test | tgdrive 1.76.1 | This fork |
| --- | --- | --- |
| Write a 3.2 GB film into the mount, median of 5 | 1,083 MB/s | 2,186 MB/s |
| Write 5,000 files of 4 KB, median of 5 | 2.91 s | 2.19 s |
| Write 5,000 files of 100 KB, median of 5 | 3.22 s | 2.85 s, but the ranges overlap |
| Rewrite 2,000 small cached files with 8 threads on a busy disk | 1.6 to 2.1 s | 2.8 to 17 s |
| List requests for a walk through 8,376 folders with `--vfs-refresh` | 328 to 987 | 33 |
| Wrong data when it starts on a cache whose rclone 1.76.1 was killed while programs wrote | 17 of 76 runs | 0 of 496 runs |
| Files damaged when others open them while they are written | 20 of 25 | 0 of 25 |
| Upload delay of 30 s, with a restart every 10 s | not sent in 12 starts | sent after 30 s in total |
| Another film starts while 16 lost files are being read | 0 of 6 runs | 6 of 6 runs |
| One reader at full speed over Telegram, 16 bots, median | 65 and 74 MB/s | 157 MB/s with teldrive-enchanced 1.0.1 [^speed] |

The fork did better in eight of the ten tests and tgdrive's version in one. The
100 KB test shows no clear difference. The last two rows also depend on the
server: the first column used TelDrive 2.0.20, the second teldrive-enchanced.

A lost file is one whose message no longer exists in Telegram.

[^speed]: One minute, with rclone-enchanced 1.0.0. Server 1.0.1 sends fewer requests
    through each bot than 1.0.0, so that Telegram refuses none. With server 1.0.0 the
    same read reached 191 MB/s in an earlier test and 118 MB/s on the day of this one.

### Differences in behaviour

| | rclone 1.76.1 | tgdrive 1.76.1 | This fork 1.0.0 |
| --- | --- | --- | --- |
| TelDrive backend | no | yes | yes |
| Uploads to TelDrive 2.0.20 | no | yes | no |
| Uploads to teldrive-enchanced 1.0.0 | no | not tested | yes |
| `.deb` and `.rpm` packages | yes | no | yes |
| `rclone selfupdate` | yes | installs rclone without TelDrive | off |
| File cut off by a crash before its upload | uploaded as it is | uploaded as it is | held and named in the log |
| Changed on the server while a local change waits | overwritten | overwritten | the local file is held |

Version 1.0.0 contains rclone 1.76.1 and the changes on rclone's `master` up to
commit `ef60470c5`.

## Install

On Debian and Ubuntu, download the `.deb` from the
[latest release](https://github.com/ViktorsBaikers/rclone-enchanced/releases/latest)
and install it:

```bash
sudo apt install ./rclone-enchanced-v1.0.0-linux-amd64.deb
```

On Fedora, use the `.rpm`:

```bash
sudo dnf install ./rclone-enchanced-v1.0.0-linux-amd64.rpm
```

Both packages replace the package `rclone`, and system updates will not bring it
back.

For Windows, macOS and other Linux systems, unpack the `.zip` and put `rclone` on
your `PATH`. The macOS build has no `rclone mount`; `rclone nfsmount` is there
instead. Mounting on Windows needs [WinFsp](https://winfsp.dev/).

The Docker image is `ghcr.io/viktorsbaikers/rclone-enchanced:latest`. The tag
`:main` is the unreleased state of the branch.

1.0.0 has been run on Linux amd64. The Windows, macOS and ARM builds have not been
tried yet.

`rclone version --check` tells you when a newer release is out.

## Connect to TelDrive

Create a key in TelDrive under **Settings → API keys**, then:

```bash
rclone config create teldrive teldrive \
  api_host=https://drive.example.com \
  api_key=YOUR_TELDRIVE_API_KEY
rclone lsf teldrive:
```

Mount it with a cache. Set the size to what your disk can spare:

```bash
mkdir -p ~/teldrive
rclone mount teldrive: ~/teldrive \
  --vfs-cache-mode full \
  --vfs-cache-max-size 100G
```

Put backend options such as `chunk_size` in `rclone.conf`. As `--teldrive-*` flags
they give the mount a new, empty cache folder, and files that still wait in the
old one are not sent.

[The backend's page](docs/content/teldrive.md) lists all options.

## Replace an older version

1. Let the old rclone finish its uploads, then stop the mount.
2. Update the TelDrive server to teldrive-enchanced.
3. Install this version and start the mount with the same options. It takes over
   the cache.

While files are held, do not start an older rclone on the same cache: it would
upload them as they are.

## Known limits

- Programs that rewrite many small cached files at once are slower than with
  1.76.1 (see the table).
- A download resumed after its first part was uploaded stays held until you copy
  the file once: `cp X X.new && mv X.new X`. The same happens after a second
  `rsync --inplace`.
- A new file that waits for upload replaces a file of the same name that another
  client uploaded in the meantime, without a message.
- Moving a file to another folder and renaming it takes two requests. If the
  server fails between them for more than about 40 s, the file keeps its old name
  in the new folder.
- Uploads need `uploads.hashing-enabled` on the TelDrive server, which is on by
  default. Without it the server stores no checksums, and rclone refuses parts
  that it cannot check.

## Storage providers

- 1Fichier [:page_facing_up:](https://rclone.org/fichier/)
- Abrha Storage [:page_facing_up:](https://rclone.org/s3/#abrhastorage)
- Akamai Netstorage [:page_facing_up:](https://rclone.org/netstorage/)
- Alibaba Cloud (Aliyun) Object Storage System (OSS) [:page_facing_up:](https://rclone.org/s3/#alibaba-oss)
- Amazon S3 [:page_facing_up:](https://rclone.org/s3/)
- ArvanCloud Object Storage (AOS) [:page_facing_up:](https://rclone.org/s3/#arvan-cloud-object-storage-aos)
- Autonomys Auto Drive [:page_facing_up:](https://rclone.org/s3/#autonomys)
- Bizfly Cloud Simple Storage [:page_facing_up:](https://rclone.org/s3/#bizflycloud)
- Backblaze B2 [:page_facing_up:](https://rclone.org/b2/)
- Box [:page_facing_up:](https://rclone.org/box/)
- Ceph [:page_facing_up:](https://rclone.org/s3/#ceph)
- China Mobile Ecloud Elastic Object Storage (EOS) [:page_facing_up:](https://rclone.org/s3/#china-mobile-ecloud-eos)
- Citrix ShareFile [:page_facing_up:](https://rclone.org/sharefile/)
- Clever Cloud Cellar [:page_facing_up:](https://rclone.org/s3/#clever-cloud-cellar)
- Cloudflare R2 [:page_facing_up:](https://rclone.org/s3/#cloudflare-r2)
- Cloudinary [:page_facing_up:](https://rclone.org/cloudinary/)
- Cubbit DS3 [:page_facing_up:](https://rclone.org/s3/#Cubbit)
- DigitalOcean Spaces [:page_facing_up:](https://rclone.org/s3/#digitalocean-spaces)
- Digi Storage [:page_facing_up:](https://rclone.org/koofr/#digi-storage)
- dosya.dev [:page_facing_up:](https://rclone.org/dosya/)
- Dreamhost [:page_facing_up:](https://rclone.org/s3/#dreamhost)
- Drime [:page_facing_up:](https://rclone.org/s3/#drime)
- Dropbox [:page_facing_up:](https://rclone.org/dropbox/)
- Enterprise File Fabric [:page_facing_up:](https://rclone.org/filefabric/)
- Exaba [:page_facing_up:](https://rclone.org/s3/#exaba)
- Fastly Object Storage [:page_facing_up:](https://rclone.org/s3/#fastly)
- Fastmail Files [:page_facing_up:](https://rclone.org/webdav/#fastmail-files)
- FileLu [:page_facing_up:](https://rclone.org/filelu/)
- Filen [:page_facing_up:](https://rclone.org/filen/)
- Files.com [:page_facing_up:](https://rclone.org/filescom/)
- FlashBlade [:page_facing_up:](https://rclone.org/s3/#pure-storage-flashblade)
- FTP [:page_facing_up:](https://rclone.org/ftp/)
- GoFile [:page_facing_up:](https://rclone.org/gofile/)
- Google Cloud Storage [:page_facing_up:](https://rclone.org/googlecloudstorage/)
- Google Drive [:page_facing_up:](https://rclone.org/drive/)
- Google Photos [:page_facing_up:](https://rclone.org/googlephotos/)
- HDFS (Hadoop Distributed Filesystem) [:page_facing_up:](https://rclone.org/hdfs/)
- Hetzner Object Storage [:page_facing_up:](https://rclone.org/s3/#hetzner)
- Hetzner Storage Box [:page_facing_up:](https://rclone.org/sftp/#hetzner-storage-box)
- HiDrive [:page_facing_up:](https://rclone.org/hidrive/)
- Hippius [:page_facing_up:](https://rclone.org/s3/#hippius)
- Hitachi Content Platform (HCP) [:page_facing_up:](https://rclone.org/s3/#hcp)
- HTTP [:page_facing_up:](https://rclone.org/http/)
- Huawei Cloud Object Storage Service(OBS) [:page_facing_up:](https://rclone.org/s3/#huawei-obs)
- Huawei Drive [:page_facing_up:](https://rclone.org/huaweidrive/)
- iCloud Drive [:page_facing_up:](https://rclone.org/iclouddrive/)
- ImageKit [:page_facing_up:](https://rclone.org/imagekit/)
- Internet Archive [:page_facing_up:](https://rclone.org/internetarchive/)
- Internxt [:page_facing_up:](https://rclone.org/internxt/)
- Jottacloud [:page_facing_up:](https://rclone.org/jottacloud/)
- IBM COS S3 [:page_facing_up:](https://rclone.org/s3/#ibm-cos-s3)
- Impossible Cloud [:page_facing_up:](https://rclone.org/s3/#impossible-cloud)
- Infomaniak Swiss Backup (S3) [:page_facing_up:](https://rclone.org/s3/#infomaniak)
- Infomaniak Swiss Backup (Swift) [:page_facing_up:](https://rclone.org/swift/)
- Intercolo Object Storage [:page_facing_up:](https://rclone.org/s3/#intercolo)
- IONOS Cloud [:page_facing_up:](https://rclone.org/s3/#ionos)
- kDrive [:page_facing_up:](https://rclone.org/kdrive/)
- Koofr [:page_facing_up:](https://rclone.org/koofr/)
- Leviia Next [:page_facing_up:](https://rclone.org/webdav/#leviia-next-and-siimply)
- Leviia Object Storage [:page_facing_up:](https://rclone.org/s3/#leviia)
- Liara Object Storage [:page_facing_up:](https://rclone.org/s3/#liara-object-storage)
- Linkbox [:page_facing_up:](https://rclone.org/linkbox)
- Linode Object Storage [:page_facing_up:](https://rclone.org/s3/#linode)
- Magalu Object Storage [:page_facing_up:](https://rclone.org/s3/#magalu)
- Mail.ru Cloud [:page_facing_up:](https://rclone.org/mailru/)
- Memset Memstore [:page_facing_up:](https://rclone.org/swift/)
- MEGA [:page_facing_up:](https://rclone.org/mega/)
- MEGA S4 Object Storage [:page_facing_up:](https://rclone.org/s3/#mega)
- Memory [:page_facing_up:](https://rclone.org/memory/)
- Microsoft Azure Blob Storage [:page_facing_up:](https://rclone.org/azureblob/)
- Microsoft Azure Files Storage [:page_facing_up:](https://rclone.org/azurefiles/)
- Microsoft OneDrive [:page_facing_up:](https://rclone.org/onedrive/)
- Minio [:page_facing_up:](https://rclone.org/s3/#minio)
- Neon Object Storage [:page_facing_up:](https://rclone.org/s3/#neon)
- Nextcloud [:page_facing_up:](https://rclone.org/webdav/#nextcloud)
- Blomp Cloud Storage [:page_facing_up:](https://rclone.org/swift/)
- OpenDrive [:page_facing_up:](https://rclone.org/opendrive/)
- OpenStack Swift [:page_facing_up:](https://rclone.org/swift/)
- Oracle Cloud Storage [:page_facing_up:](https://rclone.org/swift/)
- Oracle Object Storage [:page_facing_up:](https://rclone.org/oracleobjectstorage/)
- Outscale [:page_facing_up:](https://rclone.org/s3/#outscale)
- OVHcloud Object Storage (Swift) [:page_facing_up:](https://rclone.org/swift/)
- OVHcloud Object Storage (S3-compatible) [:page_facing_up:](https://rclone.org/s3/#ovhcloud)
- ownCloud [:page_facing_up:](https://rclone.org/webdav/#owncloud)
- pCloud [:page_facing_up:](https://rclone.org/pcloud/)
- Petabox [:page_facing_up:](https://rclone.org/s3/#petabox)
- PikPak [:page_facing_up:](https://rclone.org/pikpak/)
- Pixeldrain [:page_facing_up:](https://rclone.org/pixeldrain/)
- premiumize.me [:page_facing_up:](https://rclone.org/premiumizeme/)
- put.io [:page_facing_up:](https://rclone.org/putio/)
- Proton Drive [:page_facing_up:](https://rclone.org/protondrive/)
- QingStor [:page_facing_up:](https://rclone.org/qingstor/)
- Qiniu Cloud Object Storage (Kodo) [:page_facing_up:](https://rclone.org/s3/#qiniu)
- Rabata Cloud Storage [:page_facing_up:](https://rclone.org/s3/#Rabata)
- Quatrix [:page_facing_up:](https://rclone.org/quatrix/)
- Rackspace Cloud Files [:page_facing_up:](https://rclone.org/swift/)
- RackCorp Object Storage [:page_facing_up:](https://rclone.org/s3/#RackCorp)
- RelAix.Storage [:page_facing_up:](https://rclone.org/s3/#relaix)
- rsync.net [:page_facing_up:](https://rclone.org/sftp/#rsync-net)
- Scaleway [:page_facing_up:](https://rclone.org/s3/#scaleway)
- Scality (RING / ARTESCA) [:page_facing_up:](https://rclone.org/s3/#scality)
- Seafile [:page_facing_up:](https://rclone.org/seafile/)
- Seagate Lyve Cloud [:page_facing_up:](https://rclone.org/s3/#lyve)
- SeaweedFS [:page_facing_up:](https://rclone.org/s3/#seaweedfs)
- Selectel Object Storage [:page_facing_up:](https://rclone.org/s3/#selectel)
- Servercore Object Storage [:page_facing_up:](https://rclone.org/s3/#servercore)
- SFTP [:page_facing_up:](https://rclone.org/sftp/)
- Shade [:page_facing_up:](https://rclone.org/shade/)
- Siimply by Leviia [:page_facing_up:](https://rclone.org/webdav/#leviia-next-and-siimply)
- SMB / CIFS [:page_facing_up:](https://rclone.org/smb/)
- Spectra Logic [:page_facing_up:](https://rclone.org/s3/#spectralogic)
- Storj [:page_facing_up:](https://rclone.org/storj/)
- SugarSync [:page_facing_up:](https://rclone.org/sugarsync/)
- TelDrive [:page_facing_up:](https://rclone.org/teldrive/)
- Synology C2 Object Storage [:page_facing_up:](https://rclone.org/s3/#synology-c2)
- Tencent Cloud Object Storage (COS) [:page_facing_up:](https://rclone.org/s3/#tencent-cos)
- Uloz.to [:page_facing_up:](https://rclone.org/ulozto/)
- US3 Object Storage [:page_facing_up:](https://rclone.org/s3/#us3)
- Wasabi [:page_facing_up:](https://rclone.org/s3/#wasabi)
- WebDAV [:page_facing_up:](https://rclone.org/webdav/)
- Yandex Disk [:page_facing_up:](https://rclone.org/yandex/)
- Zadara Object Storage [:page_facing_up:](https://rclone.org/s3/#zadara)
- Zero Services (ZERO-Z3) [:page_facing_up:](https://rclone.org/s3/#zero-z3)
- Zoho WorkDrive [:page_facing_up:](https://rclone.org/zoho/)
- Zata.ai [:page_facing_up:](https://rclone.org/s3/#Zata)
- The local filesystem [:page_facing_up:](https://rclone.org/local/)

Please see [the full list of all storage providers and their features](https://rclone.org/overview/)

### Virtual storage providers

These backends adapt or modify other storage providers

- Alias: rename existing remotes [:page_facing_up:](https://rclone.org/alias/)
- Archive: read archive files [:page_facing_up:](https://rclone.org/archive/)
- Cache: cache remotes (DEPRECATED) [:page_facing_up:](https://rclone.org/cache/)
- Chunker: split large files [:page_facing_up:](https://rclone.org/chunker/)
- Combine: combine multiple remotes into a directory tree [:page_facing_up:](https://rclone.org/combine/)
- Compress: compress files [:page_facing_up:](https://rclone.org/compress/)
- Crypt: encrypt files [:page_facing_up:](https://rclone.org/crypt/)
- Hasher: hash files [:page_facing_up:](https://rclone.org/hasher/)
- Union: join multiple remotes to work together [:page_facing_up:](https://rclone.org/union/)

## Features

- MD5/SHA-1 hashes checked at all times for file integrity
- Timestamps preserved on files
- Partial syncs supported on a whole file basis
- [Copy](https://rclone.org/commands/rclone_copy/) mode to just copy new/changed
  files
- [Sync](https://rclone.org/commands/rclone_sync/) (one way) mode to make a directory
  identical
- [Bisync](https://rclone.org/bisync/) (two way) to keep two directories in sync
  bidirectionally
- [Check](https://rclone.org/commands/rclone_check/) mode to check for file hash
  equality
- Can sync to and from network, e.g. two different cloud accounts
- Optional large file chunking ([Chunker](https://rclone.org/chunker/))
- Optional transparent compression ([Compress](https://rclone.org/compress/))
- Optional encryption ([Crypt](https://rclone.org/crypt/))
- Optional FUSE mount ([rclone mount](https://rclone.org/commands/rclone_mount/))
- Multi-threaded downloads to local disk
- Can [serve](https://rclone.org/commands/rclone_serve/) local or remote files
  over HTTP/WebDAV/FTP/SFTP/DLNA

## Documentation

The [rclone website](https://rclone.org/) covers everything outside the TelDrive
backend: [configuration](https://rclone.org/docs/),
[commands](https://rclone.org/commands/), [storage providers](https://rclone.org/overview/)
and the [FAQ](https://rclone.org/faq/). Its downloads do not contain TelDrive.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) is the guide of the original project. Changes that
have nothing to do with TelDrive are better sent
[there](https://github.com/rclone/rclone), where all users get them.

To publish a version, create a release with a new tag such as `v1.0.1` on `main`.
The tests run, then the files and the image are added.

## License

This is free software under the terms of the MIT license (check the
[COPYING file](/COPYING) included in this package).
