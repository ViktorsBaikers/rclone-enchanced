// Package teldrive provides an interface to the TelDrive storage system.
//
// TelDrive is a self-hosted file storage solution that uses Telegram
// channels as the underlying storage backend. Files are split into chunks,
// optionally encrypted, and uploaded as messages in a designated Telegram
// channel or group. The TelDrive API server indexes and manages the file
// metadata, providing a file-system-like interface over Telegram's storage.
//
// Key features:
//   - Chunked uploads with configurable chunk size (auto-aligned to 16 MiB)
//   - BLAKE3 tree hashing for integrity verification across 16 MiB blocks
//   - Optional client-side encryption via the TelDrive server
//   - SSE-based real-time change notification
//   - Server-side copy, move, and directory operations
//   - Public link sharing with optional password protection
package teldrive

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/list"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/multipart"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/rest"
)

const (
	rootID = "root"

	// maxChunkSize leaves headroom under Telegram's default 4000-part
	// document ceiling (1984 MiB = 3968 parts of 512 KiB).
	maxChunkSize = 1984 * fs.Mebi

	// defaultChunkSize is the default upload chunk size (512 MiB).
	// This equals 32 × 16 MiB blocks, chosen for optimal BLAKE3 tree
	// hashing performance with a good balance of concurrency and memory use.
	defaultChunkSize = 512 * fs.Mebi

	// minChunkSize is the minimum allowed upload chunk size (64 MiB).
	// This equals 4 × 16 MiB blocks — smaller values would waste
	// Telegram message capacity.
	minChunkSize = 64 * fs.Mebi

	// postUploadLookupAttempts bounds re-reads of an acknowledged upload whose
	// parent alias kept changing during the post-upload lookup.
	postUploadLookupAttempts = 3

	// maxPageSize is the server's upper bound for a file listing page.
	maxPageSize = 2000

	// apiKeyHeaderName is the HTTP header used to pass the API key
	apiKeyHeaderName = "X-Api-Key"
)

var telDriveHash hash.Type

func init() {
	fs.Register(&fs.RegInfo{
		Name:        "teldrive",
		Description: "Tel Drive",
		NewFs:       NewFs,
		CommandHelp: commandHelp,
		Options: []fs.Option{{
			Help: `API key for authentication with the TelDrive server.

This is the API token used to authenticate requests. Obtain it from
your TelDrive dashboard or server admin.
`,
			Name:      "api_key",
			Sensitive: true,
		}, {
			Help: `URL of the TelDrive API server.

The base URL for the TelDrive API endpoint (e.g. https://teldrive.example.com).
This is required for all operations.
`,
			Name:      "api_host",
			Sensitive: true,
		}, {
			Help: `Upload chunk size.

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
`,
			Name:    "chunk_size",
			Default: defaultChunkSize,
		}, {
			Name:      "link_password",
			Sensitive: true,
			Help: `Password to set on created public links.

When set, all public links created via the link command will require
this password to access. If not set, links will be publicly accessible.
`,
		}, {
			Help: `Number of items to return per page when listing files.

Controls the page size for directory listing API calls. Larger values
reduce the number of API requests needed for directories with many files,
but may increase response time and memory usage for each request.
Values above 2000 (the server maximum) are reduced to 2000.
`,
			Name:    "page_size",
			Default: maxPageSize,
		}, {
			Name:    "upload_concurrency",
			Default: 4,
			Help: `Number of chunks to upload in parallel per file.

Higher concurrency can speed up large file uploads at the cost of
potential rate-limiting: there is no gain above the number of bots. It also
decides the size of the chunks, see --teldrive-chunk-size. For an upload of
unknown size each concurrent stream also buffers one chunk in memory.
`,
			Advanced: true,
		}, {
			Name:    "channel_id",
			Default: 0,
			Help: `Telegram channel ID to store uploaded chunks in.

When set, uploads go to this channel instead of the channel currently
selected on the TelDrive server, without changing the selection for
other clients. The channel must already be registered with your
TelDrive account. Uploads fail rather than rolling over to another
channel when this channel is full or unavailable.

Leave at 0 to use the server's selected channel. Requires a TelDrive
server that supports the channelId upload parameter.
`,
			Advanced: true,
		}, {
			Help: `Optional alternative URL for upload API calls.

If set, upload chunk requests will be sent to this host instead of
the main api_host. Useful for load-balancing or directing upload
traffic to a different server or CDN endpoint.
`,
			Name:      "upload_host",
			Sensitive: true,
		}, {
			Name:    "no_pool",
			Default: false,
			Help: `Accepted for compatibility with the upstream TelDrive rclone build.

It has no effect: this build does not use the server-side download
pool switch and never adds d=1 to content requests.
`,
			Advanced: true,
		}, {
			Name:    "encrypt_files",
			Default: false,
			Help: `Enable native TelDrive encryption for stored files.

When enabled, files will be encrypted at rest using TelDrive's
built-in encryption before being sent to Telegram. The encryption
keys are managed by the TelDrive server.
`,
		}, {
			Name:    "hash_enabled",
			Default: true,
			Help: `Advertise BLAKE3 tree hashes for file integrity verification.

Files are split into 16 MiB blocks, each hashed with BLAKE3, then
the block hashes are combined into a final tree hash. This allows
rclone to verify upload integrity and detect modifications.

Disabling this option does not disable current-byte resume comparisons,
verified part acknowledgements, or the required completion manifest.
Uploads require a server supporting the completion manifest protocol.
`,
		}, {
			Name:     "guarded_upload",
			Default:  false,
			Advanced: true,
			Help: `Use the guarded upload protocol.

When enabled, uploads use the owner-only guarded create, status, part
and complete routes with the server's recovery incarnation and an
immutable destination. The server must support guarded uploads; the
backend refuses rather than falling back to unguarded mutation.

Known limitation: with --vfs-write-back greater than zero, a restart or
a rename while a file is pending leaves it held until an operator
intervenes, and the hold persists across later restarts; not recommended
until fixed.
`,
		}, {
			Name:     config.ConfigEncoding,
			Help:     config.ConfigEncodingHelp,
			Advanced: true,
			Default:  encoder.Standard | encoder.EncodeBackSlash | encoder.EncodeLeftSpace | encoder.EncodeRightSpace | encoder.EncodeInvalidUtf8,
		}},
	})

	telDriveHash = hash.RegisterHash("teldrive", "TelDriveHash", tdhash.Size, tdhash.New)
}

// Options defines the configuration for this backend.
// These are set via the rclone config file, command-line flags, or
// environment variables prefixed with RCLONE_TELDRIVE_.
type Options struct {
	ApiHost           string               `config:"api_host"`           // URL of the TelDrive API server
	UploadHost        string               `config:"upload_host"`        // Optional alternative host for uploads
	APIKey            string               `config:"api_key"`            // API authentication token
	LinkPassword      string               `config:"link_password"`      // Password for public share links
	ChunkSize         fs.SizeSuffix        `config:"chunk_size"`         // Upload chunk size (auto-aligned to 16 MiB)
	UploadConcurrency int                  `config:"upload_concurrency"` // Parallel upload streams per file
	ChannelID         int64                `config:"channel_id"`         // Storage channel for uploads (0 = server selection)
	EncryptFiles      bool                 `config:"encrypt_files"`      // Enable server-side encryption
	PageSize          int64                `config:"page_size"`          // Directory listing page size
	HashEnabled       bool                 `config:"hash_enabled"`       // Enable BLAKE3 tree hashing
	GuardedUpload     bool                 `config:"guarded_upload"`     // Use the guarded upload protocol
	Enc               encoder.MultiEncoder `config:"encoding"`           // Filename encoding rules
}

// Fs represents a remote TelDrive file system.
// It manages the connection to the TelDrive API, directory cache,
// rate-limiting pacers, and per-remote configuration.
type Fs struct {
	root     string       // Root path on this remote
	name     string       // Name of this remote in the config
	opt      Options      // Backend configuration
	features *fs.Features // Optional feature flags for this backend
	srv      *rest.Client // HTTP client for API calls
	pacer    *fs.Pacer    // Rate limiter for metadata API requests
	sseSrv   *rest.Client // Ordered event stream has its own deadlines
	sseClock sseClock
	userId   int64              // Authenticated user ID from session
	dirCache *dircache.DirCache // Cached directory tree for fast path resolution
	guarded  *guardedIncarnation
	dirMove  *atomic.Pointer[unknownDirMove]           // last DirMove to this remote that failed
	moves    *sync.Map                                 // id of a file whose last Move failed to its *unknownDirMove
	listWait func(context.Context, time.Duration) bool // nil waits on a timer; tests inject

	// Separate pacers, so a slow or throttled metadata call cannot stall
	// reads or part uploads. --max-connections applies to each pacer.
	openPacer *fs.Pacer // Split for each content open: only connections and the rate of repeats are shared
	partPacer *fs.Pacer // Rate limiter for upload part bodies and their origin probe
	partSlots *partSlots
	partSums  *atomic.Int32 // who calculates the checksums of parts: partSumsUnknown, partSumsServer or partSumsClient
	outage    *outage
}

// Object represents an teldrive object
type Object struct {
	fs            *Fs
	remote        string
	id            string
	size          int64
	parentId      string
	name          string
	modTime       time.Time
	mimeType      string
	generation    int64 // authoritative file generation
	guardedResult *api.GuardedFileEntry
	guardedEpoch  uint64 // namespace epoch captured before the completing request

	mu        sync.Mutex // protects what applyFileInfo changes, hash, hashKnown and lost; never held during a request
	hash      string     // BLAKE3 tree hash from server
	hashKnown bool       // the server has said whether there is a hash; "" then means none
	lost      map[int64]lostBlock
}

// lostBlock is a part of a file whose content is gone from Telegram. A request
// for it fails with err, without the server until the given time.
type lostBlock struct {
	id    string
	err   error
	until time.Time
}

// lostBlockTime is long, as the answer of the server is final.
const lostBlockTime = 10 * time.Minute

// clone returns a copy of o with its own mutex.
func (o *Object) clone() *Object {
	c := new(Object)
	c.assign(o)
	return c
}

// assign copies every field of src except the mutex. The two locks are never
// held together.
func (o *Object) assign(src *Object) {
	src.mu.Lock()
	value, known, lost := src.hash, src.hashKnown, maps.Clone(src.lost)
	src.mu.Unlock()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.fs != src.fs { // readers of fs take no lock
		o.fs = src.fs
	}
	o.remote = src.remote
	o.id = src.id
	o.size = src.size
	o.parentId = src.parentId
	o.name = src.name
	o.modTime = src.modTime
	o.mimeType = src.mimeType
	o.generation = src.generation
	o.guardedResult = src.guardedResult
	o.guardedEpoch = src.guardedEpoch
	o.hash, o.hashKnown, o.lost = value, known, lost
}

type apiError struct {
	StatusCode int
	Code       string
	Message    string
	DecodeErr  error
}

func (e *apiError) Error() string {
	if e == nil {
		return "TelDrive API error"
	}
	if e.foreignMissing() {
		return fmt.Sprintf("TelDrive API error %d (%s)", e.StatusCode, foreignCause)
	}
	if e.Code != "" && e.Message != "" {
		return fmt.Sprintf("TelDrive API error %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("TelDrive API error %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("TelDrive API error %d", e.StatusCode)
}

// foreignCause is the likely cause of an answer that foreignMissing reports.
const foreignCause = "not from TelDrive but from a proxy before it, or api_host is wrong"

// foreignMissing reports a 404 or 410 without TelDrive's error.code. A proxy
// can send one while TelDrive restarts, so it does not prove that a file or
// folder is missing.
func (e *apiError) foreignMissing() bool {
	return e.Code == "" && (e.StatusCode == http.StatusNotFound || e.StatusCode == http.StatusGone)
}

// ServerIsAway reports whether TelDrive did not answer: it or a proxy before it
// says that it is not there for now. Some proxies say that with a 404.
func (e *apiError) ServerIsAway() bool {
	switch e.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	case http.StatusNotFound:
		return e.foreignMissing()
	}
	return false
}

func (e *apiError) Unwrap() error {
	if e == nil {
		return nil
	}
	var statusErr error
	switch e.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		statusErr = fs.ErrorPermissionDenied
	case http.StatusNotFound, http.StatusGone:
		if e.Code == "content_unavailable" {
			statusErr = fs.ErrorContentLost // the file itself is still there
		} else if !e.foreignMissing() {
			statusErr = fs.ErrorObjectNotFound
		}
	case http.StatusPreconditionFailed:
		statusErr = fs.ErrorImmutableModified
	}
	if statusErr == nil {
		return e.DecodeErr
	}
	if e.DecodeErr == nil {
		return statusErr
	}
	return errors.Join(statusErr, e.DecodeErr)
}

func errorHandler(resp *http.Response) error {
	envelope := new(api.ErrorEnvelope)
	if err := rest.DecodeJSON(resp, envelope); err != nil {
		apiErr := &apiError{StatusCode: resp.StatusCode, Message: resp.Status, DecodeErr: err}
		return apiErr
	}
	err := &apiError{
		StatusCode: resp.StatusCode,
		Code:       envelope.Error.Code,
		Message:    envelope.Error.Message,
	}
	if err.StatusCode == http.StatusConflict && err.Code == "upload_parent_unavailable" && storesFile(resp.Request) {
		return fserrors.FatalError(err)
	}
	// A guarded mismatch is a typed, non-retryable refusal of this attempt.
	switch err.Code {
	case "upload_recovery_changed":
		return &guardedProtocolError{apiError: err, sentinel: errUploadRecoveryChanged}
	case "upload_destination_changed":
		return &guardedProtocolError{apiError: err, sentinel: errUploadDestinationChanged}
	}
	return err
}

// storesFile reports whether r, the request of an error answer, belongs to an
// upload or a copy: it is neither a new folder nor a move.
func storesFile(r *http.Request) bool {
	return r == nil || !strings.HasSuffix(r.URL.Path, "/folders") && !strings.HasSuffix(r.URL.Path, "/move")
}

// Name of the remote (as passed into NewFs)
func (f *Fs) Name() string {
	return f.name
}

// Root of the remote (as passed into NewFs)
func (f *Fs) Root() string {
	return f.root
}

// String returns a description of the FS
func (f *Fs) String() string {
	return fmt.Sprintf("teldrive root '%s'", f.root)
}

// Precision of the ModTimes in this Fs
func (f *Fs) Precision() time.Duration {
	return time.Second
}

// Hashes returns the supported hash types of the filesystem
// TelDrive uses BLAKE3 tree hashing only (16MB fixed blocks)
func (f *Fs) Hashes() hash.Set {
	if f.opt.HashEnabled {
		return hash.Set(telDriveHash)
	}
	return hash.NewHashSet(hash.None)

}

// Features returns the optional features of this Fs
func (f *Fs) Features() *fs.Features {
	return f.features
}

// retryErrorCodes is a slice of error codes that we will retry
var retryErrorCodes = []int{
	429, // Too Many Requests.
	500, // Internal Server Error
	502, // Bad Gateway
	503, // Service Unavailable
	504, // Gateway Timeout
	509, // Bandwidth Limit Exceeded
}

const retryAfterCap = 30 * time.Second

// What an error can tell of an address: not a password, nor the query, which can
// have a channel id, nor the path of a sign-in page that a proxy redirects to, nor
// a Location or a proxy with its password that can not be parsed.
var (
	printableURL  = regexp.MustCompile(`(?s)^([^/?#]*//)?(?:[^/?#]*@)?([^/?#]*)([^?#]*/api/v1/[^?#]*)?.*`)
	quotedAddress = regexp.MustCompile(`(?s)(Location header|proxy address|--http-proxy from) ".*`)
)

// shouldRetry returns a boolean as to whether this resp and err
// deserve to be retried.  It returns the err as a convenience
func shouldRetry(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if urlErr := (*url.Error)(nil); errors.As(err, &urlErr) {
		urlErr.URL = printableURL.ReplaceAllString(urlErr.URL, "$1$2$3")
		if msg := urlErr.Err.Error(); quotedAddress.MatchString(msg) {
			urlErr.Err = errors.New(quotedAddress.ReplaceAllString(msg, "$1 (hidden)"))
		}
	}
	if fserrors.ContextError(ctx, &err) {
		return false, err
	}
	if resp != nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable) {
		if delay, ok := retryAfter(resp); ok {
			return true, pacer.RetryAfterError(err, delay)
		}
	}
	if apiErr := (*apiError)(nil); errors.As(err, &apiErr) && apiErr.foreignMissing() {
		return true, err
	}
	return fserrors.ShouldRetry(err) || fserrors.ShouldRetryHTTP(resp, retryErrorCodes), err
}

// StillTries reports whether TelDrive works, so that a read which gets no bytes
// may go on waiting for Telegram. err is the last error of the read, or nil: an
// answer of TelDrive ends the wait, except that Telegram does not find the
// place for now.
func (f *Fs) StillTries(ctx context.Context, err error) bool {
	if code := apiErrorCode(err); code != "" && code != "telegram_part_unavailable" {
		return false
	}
	var user api.UserProfile
	_, err = f.srv.CallJSON(ctx, &rest.Opts{Method: http.MethodGet, Path: "/api/v1/me"}, nil, &user)
	return err == nil && user.UserId != 0
}

// outageNotice is how long the server must be away before the log tells of it.
const outageNotice = 3 * time.Second

// outage is a time in which the server answers no listing.
type outage struct {
	mu          sync.Mutex
	since, last time.Time // first and last error, zero while the server answers
	logged      bool
}

// noteOutage logs the begin and the end of an outage, given the error of each
// try to list a folder. Tries and not listings, as with many waiting folders it
// takes minutes until the first listing fails.
func (f *Fs) noteOutage(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	away := fserrors.ShouldRetry(err)
	if status, ok := errors.AsType[*apiError](err); ok {
		away = status.ServerIsAway()
	}
	now, o := time.Now(), f.outage
	o.mu.Lock()
	defer o.mu.Unlock()
	if !away {
		if o.logged {
			fs.Logf(f, "TelDrive answers again, %v after the first error", now.Sub(o.since).Round(time.Second))
		}
		o.since, o.logged = time.Time{}, false
		return
	}
	if o.since.IsZero() || !o.logged && now.Sub(o.last) > time.Minute {
		o.since = now
	}
	o.last = now
	if !o.logged && now.Sub(o.since) >= outageNotice {
		o.logged = true
		fs.Logf(f, "TelDrive cannot be reached, listings of a mount wait for it for about 2 minutes, longer if many folders wait: %s", logCause(err))
	}
}

// deleteOnce sends a request that removes an entry. After an attempt that may
// have reached the server, a missing entry means that the attempt worked.
func (f *Fs) deleteOnce(ctx context.Context, opts *rest.Opts) error {
	unknown := false
	return f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := f.srv.Call(ctx, opts)
		if unknown && errors.Is(err, fs.ErrorObjectNotFound) {
			return false, nil
		}
		unknown = unknown || outcomeUnknown(resp, err)
		return shouldRetry(ctx, resp, err)
	})
}

// outcomeUnknown reports whether a failed request may have been applied.
func outcomeUnknown(resp *http.Response, err error) bool {
	if resp != nil {
		return resp.StatusCode >= http.StatusInternalServerError
	}
	opErr, ok := errors.AsType[*net.OpError](err)
	return err != nil && !(ok && opErr.Op == "dial")
}

// retryAfter parses Retry-After as seconds or an HTTP-date, capped at retryAfterCap.
func retryAfter(resp *http.Response) (time.Duration, bool) {
	if resp == nil {
		return 0, false
	}
	value := resp.Header.Get("Retry-After")
	if seconds, ok := decimal(value); ok {
		return time.Duration(min(seconds, int64(retryAfterCap/time.Second))) * time.Second, true
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(max(time.Until(date), 0), retryAfterCap), true
	}
	return 0, false
}

// alignChunkSize rounds the chunk size to the nearest 16MB multiple
// and clamps it to min/max bounds
func alignChunkSize(cs fs.SizeSuffix) fs.SizeSuffix {
	blockSize := int64(16 * 1024 * 1024) // 16MB
	chunkSizeBytes := min(max(int64(cs), int64(minChunkSize)), int64(maxChunkSize))
	// Round to nearest 16MB multiple
	// Ensure we don't exceed max after rounding
	alignedSize := min(((chunkSizeBytes+blockSize/2)/blockSize)*blockSize, int64(maxChunkSize))

	return fs.SizeSuffix(alignedSize)
}

// namespaceCalculator is the default pacer without its pause between calls that
// succeed: that is a limit of 100 calls a second, which the server does not need.
type namespaceCalculator struct {
	*pacer.Default
	idle time.Duration // pause of the default pacer without failures
}

func newNamespaceCalculator() *namespaceCalculator {
	c := pacer.NewDefault()
	return &namespaceCalculator{Default: c, idle: c.Calculate(pacer.State{})}
}

// Calculate returns the pause before the next call.
func (c *namespaceCalculator) Calculate(state pacer.State) time.Duration {
	state.SleepTime = max(state.SleepTime, c.idle)
	pause := c.Default.Calculate(state)
	if state.ConsecutiveRetries == 0 && pause <= c.idle {
		return 0
	}
	return pause
}

// newClient makes an HTTP client for requests with the API key. A redirect can
// take a request, but not the key, to another host, and never from https to http.
func newClient(ctx context.Context) *http.Client {
	client := fshttp.NewClient(ctx)
	client.CheckRedirect = rest.StripHeadersOnCrossHostRedirectFn(apiKeyHeaderName)
	return client
}

// NewFs makes a new Fs object from the path
//
// The path is of the form remote:path
//
// Remotes are looked up in the config file.  If the remote isn't
// found then NotFoundInConfigFile will be returned.
//
// On Windows avoid single character remote names as they can be mixed
// up with drive letters.
func NewFs(ctx context.Context, name string, root string, config configmap.Mapper) (fs.Fs, error) {
	opt := new(Options)
	err := configstruct.Set(config, opt)
	if err != nil {
		return nil, err
	}

	// Align chunk size to 16MB multiple for optimal BLAKE3 tree hashing
	opt.ChunkSize = alignChunkSize(opt.ChunkSize)
	if opt.PageSize < 1 {
		opt.PageSize = 100
	}
	if opt.PageSize > maxPageSize {
		fs.Logf(nil, "teldrive: page_size %d exceeds the server maximum, using %d", opt.PageSize, maxPageSize)
		opt.PageSize = maxPageSize
	}

	f := &Fs{
		name:      name,
		root:      root,
		opt:       *opt,
		pacer:     fs.NewPacer(ctx, newNamespaceCalculator()),
		openPacer: fs.NewPacer(ctx, pacer.NewDefault()),
		partPacer: fs.NewPacer(ctx, pacer.NewDefault()),
		dirMove:   new(atomic.Pointer[unknownDirMove]),
		moves:     new(sync.Map),
		partSlots: new(partSlots),
		partSums:  new(atomic.Int32),
		outage:    new(outage),
	}

	f.root = strings.Trim(root, "/")

	f.features = (&fs.Features{
		CanHaveEmptyDirectories: true,
		ReadMimeType:            true,
		WriteMimeType:           true,
		// Upload hashes the body in one pass; the seek only measures size and rewinds on retry.
		ChunkWriterDoesntSeek: true,
		UniqueIDs:             true,
	}).Fill(ctx, f)

	f.srv = rest.NewClient(newClient(ctx)).
		SetRoot(strings.Trim(opt.ApiHost, "/")).
		SetErrorHandler(errorHandler)
	if opt.APIKey == "" {
		return nil, errors.New("missing api_key")
	}
	f.srv.SetHeader(apiKeyHeaderName, opt.APIKey)
	sseCtx, sseConfig := fs.AddConfig(ctx)
	sseConfig.Timeout = 0
	sseConfig.Dump = 0
	f.sseSrv = rest.NewClient(newClient(sseCtx)).
		SetRoot(strings.Trim(opt.ApiHost, "/")).
		SetHeader(apiKeyHeaderName, opt.APIKey)

	opts := rest.Opts{
		Method: "GET",
		Path:   "/api/v1/me",
	}

	var (
		session     api.UserProfile
		sessionResp *http.Response
	)

	err = f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		sessionResp, err = f.srv.CallJSON(ctx, &opts, nil, &session)
		return shouldRetry(ctx, sessionResp, err)
	})

	if err != nil {
		if home, parseErr := url.Parse(opt.ApiHost); parseErr == nil && sessionResp != nil && sessionResp.Request != nil && !rest.SameHost(home, sessionResp.Request.URL) {
			to := sessionResp.Request.URL
			return nil, fmt.Errorf("api_host redirects to %s://%s, which does not get the API key; use that address as api_host: %w", to.Scheme, to.Host, err)
		}
		return nil, err
	}
	if session.UserId == 0 {
		return nil, errors.New("invalid session")
	}

	f.userId = session.UserId

	f.dirCache = dircache.NewPinned(f.root, rootID, f)
	err = f.dirCache.FindRoot(ctx, false)
	if err != nil {
		// Assume it is a file
		newRoot, remote := dircache.SplitPath(root)
		tempF := *f
		tempF.dirCache = dircache.NewPinned(newRoot, rootID, &tempF)
		tempF.root = newRoot
		err = tempF.dirCache.FindRoot(ctx, false)
		if errors.Is(err, fs.ErrorDirNotFound) || errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorIsFile) {
			// No root, or a path below a file, so return old f
			return f, nil
		}
		if err != nil {
			return nil, err
		}
		_, err := tempF.NewObject(ctx, remote)
		if err != nil {
			if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorIsDir) {
				// File doesn't exist so return old f
				return f, nil
			}
			return nil, err
		}
		f.features.Fill(ctx, &tempF)
		// XXX: update the old f here instead of returning tempF, since
		// `features` were already filled with functions having *f as a receiver.
		// See https://github.com/rclone/rclone/issues/2182
		f.dirCache = tempF.dirCache
		f.root = tempF.root
		return f, fs.ErrorIsFile

	}
	return f, nil
}

// filePages reads a listing of /api/v1/files page by page.
type filePages struct {
	f          *Fs
	parameters url.Values
	pacer      *pacer.Pacer
	lookup     bool            // the parameters hold a name, which errors must not show
	asked      map[string]bool // the cursors of the pages read so far
}

// next returns the files of the next page and if there are more pages.
//
// An answer that does not say what is in the folder, or never ends, is an
// error: taken for the whole folder, it would make a sync delete the copy.
func (p *filePages) next(ctx context.Context) (files []api.FileInfo, more bool, err error) {
	opts := rest.Opts{Method: http.MethodGet, Path: "/api/v1/files", Parameters: p.parameters}
	var page api.ReadMetadataResponse
	err = p.pacer.CallRetryAfter(ctx, func() (bool, error) {
		page = api.ReadMetadataResponse{}
		resp, err := p.f.srv.CallJSON(ctx, &opts, nil, &page)
		if !p.lookup {
			p.f.noteOutage(ctx, err)
		}
		retry, err := shouldRetry(ctx, resp, err)
		if err != nil && p.lookup {
			err = &lookupError{cause: err}
		}
		return retry, err
	})
	if errors.Is(err, fs.ErrorObjectNotFound) && len(p.asked) > 0 {
		// The folder was there for the first page
		return nil, false, fmt.Errorf("the folder went away while it was listed: %w", dircache.ErrNamespaceChanged)
	}
	if err != nil {
		return nil, false, err
	}
	if page.Files == nil {
		return nil, false, errors.New("the answer to a listing has no items")
	}
	for _, item := range page.Files {
		if item.Id == "" || item.Name == "" {
			return nil, false, errors.New("the answer to a listing has an item without a name or an ID")
		}
	}
	if page.NextCursor == "" {
		return page.Files, false, nil
	}
	if p.asked[page.NextCursor] {
		return nil, false, errors.New("the pages of a listing go round in a circle")
	}
	if p.asked == nil {
		p.asked = map[string]bool{}
	}
	p.asked[page.NextCursor] = true
	p.parameters.Set("cursor", page.NextCursor)
	return page.Files, true, nil
}

// listPages lists the folder directoryID. The caller resolves the path once,
// so every page of a listing comes from the same directory.
func (f *Fs) listPages(directoryID string, limit int64) *filePages {
	parameters := url.Values{"limit": []string{strconv.FormatInt(limit, 10)}}
	setParentParameter(parameters, directoryID)
	return &filePages{f: f, parameters: parameters, pacer: f.pacer.Split(directoryID)}
}

// countUnknown reports the n entries which a listing of dir leaves out as this
// version does not know their kind. The error makes a sync delete nothing.
func (f *Fs) countUnknown(ctx context.Context, dir string, n int) {
	if n > 0 {
		err := fmt.Errorf("the listing is not complete: %d entries are neither a file nor a folder", n)
		fs.Errorf(fs.LogDirName(f, dir), "%v", err)
		_ = fs.CountError(ctx, err)
	}
}

// checkListed fails with ErrNamespaceChanged once dir no longer resolves to
// directoryID, or directoryID changed since the epoch and mark were taken.
func (f *Fs) checkListed(dir, directoryID string, epoch, mark uint64) error {
	if id, ok := f.dirCache.Get(dir); !ok || id != directoryID {
		return dircache.ErrNamespaceChanged
	}
	return f.dirCache.CheckDir(epoch, directoryID, mark)
}

func (f *Fs) getFileShares(ctx context.Context, id string) ([]api.FileShare, error) {
	cursor := ""
	var shares []api.FileShare
	for {
		parameters := url.Values{"limit": []string{"200"}}
		if cursor != "" {
			parameters.Set("cursor", cursor)
		}
		opts := rest.Opts{
			Method: "GET", Path: "/api/v1/files/" + id + "/shares", Parameters: parameters,
		}
		var page api.FileSharePage
		err := f.pacer.CallRetryAfter(ctx, func() (bool, error) {
			resp, callErr := f.srv.CallJSON(ctx, &opts, nil, &page)
			return shouldRetry(ctx, resp, callErr)
		})
		if err != nil {
			return nil, err
		}
		shares = append(shares, page.Items...)
		if page.NextCursor == "" {
			return shares, nil
		}
		cursor = page.NextCursor
	}
}

// List the objects and directories in dir into entries.  The
// entries can be returned in any order but should be for a
// complete directory.
//
// dir should be "" to list the root, and should not have
// trailing slashes.
//
// This should return ErrDirNotFound if the directory isn't
// found.
func (f *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	return list.WithListP(ctx, dir, f)
}

// ListP lists one directory. Entries are delivered once the whole listing was
// read without a change of dir or of the folders above it; a listing crossed
// by such a change is restarted after a backoff, at most --low-level-retries
// times in all. A folder below the root is reported as missing only after its
// path was resolved again and led nowhere.
func (f *Fs) ListP(ctx context.Context, dir string, callback fs.ListRCallback) error {
	attempts := max(fs.GetConfig(ctx).LowLevelRetries, 1)
	wait := f.listWait
	if wait == nil {
		wait = waitSSE
	}
	for attempt := 1; ; attempt++ {
		entries, err := f.listEpoch(ctx, dir)
		if dir != "" && (errors.Is(err, fs.ErrorDirNotFound) || errors.Is(err, fs.ErrorObjectNotFound)) {
			if err = f.refreshPath(ctx, dir); err == nil {
				entries, err = f.listEpoch(ctx, dir)
				if errors.Is(err, fs.ErrorDirNotFound) {
					err = dircache.ErrNamespaceChanged
				}
			}
		}
		if errors.Is(err, errRootMissing) || dir == "" && errors.Is(err, fs.ErrorDirNotFound) {
			err = f.refreshRoot(ctx, err)
		}
		if errors.Is(err, dircache.ErrNamespaceChanged) && attempt < attempts {
			fs.Debugf(f, "list crossed a namespace event, restarting (attempt %d/%d)", attempt, attempts)
			if !wait(ctx, listRestartWait(attempt)) {
				return cmp.Or(ctx.Err(), context.Canceled)
			}
			continue
		}
		if err != nil || len(entries) == 0 {
			return err
		}
		return callback(entries)
	}
}

var errRootMissing = errors.New("the root folder of this remote is missing on the server")

// refreshRoot looks the root up again after the server reported it missing. A
// root that is found makes the caller repeat with ErrNamespaceChanged. One that
// is not found stays pinned to its old ID, and missing is returned: forgetting
// it would let the next upload create it again.
func (f *Fs) refreshRoot(ctx context.Context, missing error) error {
	if f.root == "" || !f.dirCache.FoundRoot() {
		return missing
	}
	id, err := f.findPathID(ctx, rootID, f.root)
	if errors.Is(err, fs.ErrorDirNotFound) || errors.Is(err, fs.ErrorObjectNotFound) {
		return missing
	}
	if err != nil {
		return err
	}
	if old, ok := f.dirCache.Get(""); ok && old != id {
		f.dirCache.ForgetPath(f.root)
	}
	return dircache.ErrNamespaceChanged
}

// listRestartBase is the first ListP restart delay; it doubles up to 1s.
const listRestartBase = 50 * time.Millisecond

// listRestartWait is the delay after the given 1-based attempt.
func listRestartWait(attempt int) time.Duration {
	return min(listRestartBase<<min(attempt-1, 5), time.Second)
}

// retryNamespace reruns lookup when a namespace event crossed it, with the
// waits and the limit of ListP. lookup may create missing folders, which the
// next attempt finds, but must not change the remote otherwise.
func (f *Fs) retryNamespace(ctx context.Context, lookup func() error) error {
	attempts := max(fs.GetConfig(ctx).LowLevelRetries, 1)
	wait := f.listWait
	if wait == nil {
		wait = waitSSE
	}
	for attempt := 1; ; attempt++ {
		err := lookup()
		if !errors.Is(err, dircache.ErrNamespaceChanged) || attempt >= attempts {
			return err
		}
		if fserrors.ContextError(ctx, &err) {
			return err
		}
		if !wait(ctx, listRestartWait(attempt)) {
			return cmp.Or(ctx.Err(), context.Canceled)
		}
	}
}

// refreshPath resolves dir again from the mount root. A cached folder at or
// above dir can have been replaced or deleted before its event arrives; what
// was known below such a folder is dropped.
func (f *Fs) refreshPath(ctx context.Context, dir string) error {
	epoch := f.dirCache.NamespaceEpoch()
	id, err := f.dirCache.RootID(ctx, false)
	if err != nil {
		return err
	}
	p := ""
	for leaf := range strings.SplitSeq(dir, "/") {
		p = path.Join(p, leaf)
		var found bool
		if id, found, err = f.FindLeaf(ctx, id, leaf); err != nil {
			if p == leaf && errors.Is(err, fs.ErrorObjectNotFound) {
				return errRootMissing
			}
			return err
		}
		if !found {
			if err := f.dirCache.CheckNamespace(epoch); err != nil {
				return err
			}
			f.dirCache.FlushKnownDir(p)
			return fs.ErrorDirNotFound
		}
		if err := f.dirCache.PutAtEpoch(p, id, epoch); err != nil {
			return err
		}
	}
	return nil
}

// listEpoch reads every page of dir, failing with ErrNamespaceChanged if dir
// may have changed, or its path may lead elsewhere, before the listing completes.
func (f *Fs) listEpoch(ctx context.Context, dir string) (fs.DirEntries, error) {
	listing := f.dirCache.StartListing(dir)
	var pages *filePages
	var all fs.DirEntries
	unknown := 0
	for more := true; more; {
		if err := f.reconcileDiscovery(ctx, dir, true); err != nil {
			return nil, err
		}
		if listing.ID == "" {
			id, err := f.dirCache.FindDir(ctx, dir, false)
			if err != nil {
				return nil, err
			}
			listing.ID = id
		}
		if pages == nil {
			pages = f.listPages(listing.ID, f.opt.PageSize)
		}
		var files []api.FileInfo
		var err error
		if files, more, err = pages.next(ctx); err != nil {
			if errors.Is(err, fs.ErrorObjectNotFound) {
				return nil, cmp.Or(f.dirCache.CheckListing(listing), fs.ErrorDirNotFound)
			}
			return nil, err
		}
		if err := f.dirCache.CheckListing(listing); err != nil {
			return nil, err
		}
		for _, item := range files {
			remote := path.Join(dir, f.opt.Enc.ToStandardName(item.Name))
			switch item.Kind {
			case "folder":
				if err := f.dirCache.PutListed(remote, item.Id, listing); err != nil {
					return nil, err
				}
				all = append(all, fs.NewDir(remote, item.ModTime).
					SetID(item.Id).
					SetParentID(parentIDOrRoot(item.ParentId)).
					SetSize(item.Size))
			case "file":
				o, err := f.newObjectWithInfo(ctx, remote, &item)
				if err == nil {
					all = append(all, o)
				}
			default:
				unknown++
			}
		}
	}
	if len(all) > 0 {
		if err := f.reconcileDiscovery(ctx, dir, true); err != nil {
			return nil, err
		}
	}
	if err := f.dirCache.CheckListing(listing); err != nil {
		return nil, err
	}
	f.countUnknown(ctx, dir, unknown)
	return all, nil
}

// listedMissing returns the error for a folder which the server does not know
// by the ID that dir led to. It is only missing if dir leads nowhere now.
func (f *Fs) listedMissing(ctx context.Context, dir string) error {
	var err error
	if dir == "" {
		err = f.refreshRoot(ctx, fs.ErrorDirNotFound)
	} else {
		err = f.refreshPath(ctx, dir)
	}
	return cmp.Or(err, dircache.ErrNamespaceChanged)
}

// ListR lists all objects and directories recursively using the
// server-side recursive listing. Remotes are rebuilt from parent links.
// Every listed directory is fenced by its own content epoch from the start.
func (f *Fs) ListR(ctx context.Context, dir string, callback fs.ListRCallback) error {
	epoch, mark := f.dirCache.NamespaceEpoch(), f.dirCache.DirEpochMark()
	if err := f.reconcileDiscovery(ctx, dir, true); err != nil {
		return err
	}
	directoryID, err := f.dirCache.FindDir(ctx, dir, false)
	if err != nil {
		return err
	}
	pages := f.listPages(directoryID, f.opt.PageSize)
	pages.parameters.Set("scope", "recursive")
	var items []api.FileInfo
	for more := true; more; {
		if err := f.reconcileDiscovery(ctx, dir, true); err != nil {
			return err
		}
		var files []api.FileInfo
		if files, more, err = pages.next(ctx); err != nil {
			if !errors.Is(err, fs.ErrorObjectNotFound) {
				return err
			}
			if err := f.checkListed(dir, directoryID, epoch, mark); err != nil {
				return err
			}
			return f.listedMissing(ctx, dir)
		}
		if err := f.checkListed(dir, directoryID, epoch, mark); err != nil {
			return err
		}
		items = append(items, files...)
	}
	byID := make(map[string]*api.FileInfo, len(items))
	for i := range items {
		byID[items[i].Id] = &items[i]
	}
	var entries fs.DirEntries
	// dirs holds the directories whose contents the pending batch reports;
	// the last flush checks every listed directory.
	dirs := []string{directoryID}
	listed := []string{directoryID}
	check := func(ids []string) error {
		for _, id := range ids {
			if err := f.dirCache.CheckDir(epoch, id, mark); err != nil {
				return err
			}
		}
		return f.checkListed(dir, directoryID, epoch, mark)
	}
	flush := func(last bool) error {
		if err := f.reconcileDiscovery(ctx, dir, true); err != nil {
			return err
		}
		ids := dirs
		if last {
			ids = listed
		}
		if err := check(ids); err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}
		batch := entries
		entries, dirs = nil, nil
		if err := callback(batch); err != nil {
			return err
		}
		return check(ids)
	}
	orphans, unknown := 0, 0
	for i := range items {
		if items[i].Kind != "file" && items[i].Kind != "folder" {
			unknown++
			continue
		}
		remote, ok, err := f.recursiveRemote(dir, directoryID, byID, &items[i])
		if err != nil {
			return err
		}
		if !ok {
			orphans++
			continue
		}
		dirs = append(dirs, parentIDOrRoot(items[i].ParentId))
		switch items[i].Kind {
		case "folder":
			if err := f.dirCache.PutAtEpoch(remote, items[i].Id, epoch); err != nil {
				return err
			}
			dirs = append(dirs, items[i].Id)
			listed = append(listed, items[i].Id)
			entries = append(entries, fs.NewDir(remote, items[i].ModTime).
				SetID(items[i].Id).
				SetParentID(parentIDOrRoot(items[i].ParentId)).
				SetSize(items[i].Size))
		case "file":
			o, err := f.newObjectWithInfo(ctx, remote, &items[i])
			if err == nil {
				entries = append(entries, o)
			}
		}
		if len(entries) >= 1000 {
			if err := flush(false); err != nil {
				return err
			}
		}
	}
	f.countUnknown(ctx, dir, unknown)
	if err := flush(true); err != nil {
		return err
	}
	if dir == "" && orphans == 0 {
		f.dirCache.SetWhole(epoch)
	}
	if orphans > 0 {
		fs.Logf(nil, "teldrive: recursive listing skipped %d items whose parent folder is not in the result", orphans)
	}
	return nil
}

// recursiveRemote rebuilds the remote path of an item from the recursive
// listing by walking parent links up to directoryID. Pages read while folders
// moved can link folders in a circle; that fails with ErrNamespaceChanged.
func (f *Fs) recursiveRemote(dir, directoryID string, byID map[string]*api.FileInfo, item *api.FileInfo) (string, bool, error) {
	segs := []string{f.opt.Enc.ToStandardName(item.Name)}
	for parentIDOrRoot(item.ParentId) != directoryID {
		parent, ok := byID[parentIDOrRoot(item.ParentId)]
		if !ok {
			return "", false, nil
		}
		item = parent
		segs = append(segs, f.opt.Enc.ToStandardName(item.Name))
		if len(segs) > len(byID) {
			return "", false, dircache.ErrNamespaceChanged
		}
	}
	for i, j := 0, len(segs)-1; i < j; i, j = i+1, j-1 {
		segs[i], segs[j] = segs[j], segs[i]
	}
	return path.Join(append([]string{dir}, segs...)...), true, nil
}

// Return an Object from a path
//
// If it can't be found it returns the error fs.ErrorObjectNotFound.
func (f *Fs) newObjectWithInfo(_ context.Context, remote string, info *api.FileInfo) (fs.Object, error) {
	if info == nil {
		return nil, fs.ErrorObjectNotFound
	}
	hashValue, hashKnown := listedHash(info)
	o := &Object{
		fs:         f,
		remote:     remote,
		id:         info.Id,
		size:       info.Size,
		parentId:   parentIDOrRoot(info.ParentId),
		name:       info.Name,
		modTime:    info.ModTime,
		mimeType:   info.MimeType,
		hash:       hashValue,
		hashKnown:  hashKnown,
		generation: info.Generation,
	}
	if info.Kind == "folder" {
		return o, fs.ErrorIsDir
	}
	return o, nil
}

// NewObject finds the Object at remote.  If it can't be found it
// returns the error fs.ErrorObjectNotFound.
func (f *Fs) NewObject(ctx context.Context, remote string) (o fs.Object, err error) {
	err = f.retryNamespace(ctx, func() (err error) {
		o, err = f.newObject(ctx, remote)
		return err
	})
	if errors.Is(err, fs.ErrorObjectNotFound) {
		if left, leftErr := f.partlyMovedObject(ctx, remote); left != nil || leftErr != nil {
			return left, leftErr
		}
	}
	return o, err
}

// partlyMovedObject returns the file whose Move from remote failed a short time
// ago and left it under its temporary name, so that a retry can go on.
func (f *Fs) partlyMovedObject(ctx context.Context, remote string) (o fs.Object, err error) {
	srcPath := path.Join(f.root, remote)
	f.moves.Range(func(_, value any) bool {
		move := value.(*unknownDirMove)
		if move.srcPath != srcPath || move.expired(ctx) {
			return true
		}
		var info *api.FileInfo
		var leaf string
		var ok bool
		if info, _, leaf, ok, err = move.partLocation(ctx, f); err != nil {
			return false
		}
		if !ok || leaf != tempMoveName(move.id) {
			return true
		}
		o, err = f.newObjectWithInfo(ctx, remote, info)
		return false
	})
	return o, err
}

func (f *Fs) newObject(ctx context.Context, remote string) (fs.Object, error) {
	epoch := f.dirCache.NamespaceEpoch()
	if err := f.reconcileDiscovery(ctx, remote, false); err != nil {
		return nil, err
	}
	leaf, directoryID, err := f.dirCache.FindPath(ctx, remote, false)
	if err != nil {
		if err == fs.ErrorDirNotFound {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, err
	}

	unlock, err := places.lock(ctx, f.place(directoryID, leaf))
	if err != nil {
		return nil, err
	}
	res, err := f.findObject(ctx, directoryID, leaf)
	unlock()
	if dir, _ := dircache.SplitPath(remote); dir != "" && errors.Is(err, fs.ErrorObjectNotFound) && !f.opt.GuardedUpload {
		// The server does not know the folder any more. A guarded upload must
		// not follow the name to another folder.
		switch refreshErr := f.refreshPath(ctx, dir); {
		case refreshErr == nil:
			return nil, dircache.ErrNamespaceChanged
		case errors.Is(refreshErr, fs.ErrorDirNotFound):
			return nil, fs.ErrorObjectNotFound
		case !errors.Is(refreshErr, errRootMissing):
			return nil, refreshErr
		}
	}
	if err != nil {
		return nil, err
	}
	if err := f.reconcileDiscovery(ctx, remote, false); err != nil {
		return nil, err
	}
	if err := f.dirCache.CheckNamespace(epoch); err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, fs.ErrorObjectNotFound
	}
	if res[0].Kind == "folder" {
		return nil, fs.ErrorIsDir
	}

	return f.newObjectWithInfo(ctx, remote, &res[0])
}

// lookupError hides the request URL and the server message, which carry the
// looked up name, from logs; Unwrap keeps the cause for retry decisions.
type lookupError struct {
	cause error
}

func (e *lookupError) Error() string {
	return "teldrive: lookup failed: " + logCause(e.cause)
}

func (e *lookupError) Unwrap() error {
	return e.cause
}

func (f *Fs) findObject(ctx context.Context, pathID, leaf string) ([]api.FileInfo, error) {
	encodedLeaf := f.opt.Enc.FromStandardName(leaf)
	pages := f.listPages(pathID, 200)
	pages.lookup, pages.pacer = true, f.pacer.Pacer
	// K1: name needs parentId or path (else 422) and 1..255 bytes; servers without the filter ignore it, so keep the exact compare and cursor loop.
	if encodedLeaf != "" && len(encodedLeaf) <= 255 {
		pages.parameters.Set("name", encodedLeaf)
		if !pages.parameters.Has("parentId") {
			pages.parameters.Set("path", "/")
		}
	}
	for {
		files, more, err := pages.next(ctx)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if file.Name == encodedLeaf {
				if file.Kind != "file" && file.Kind != "folder" {
					return nil, errors.New("the entry with this name is neither a file nor a folder")
				}
				return []api.FileInfo{file}, nil
			}
		}
		if !more {
			return nil, nil
		}
	}
}

func nameTaken(err error) bool {
	apiErr := (*apiError)(nil)
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict && apiErr.Code == "conflict"
}

func (f *Fs) moveTo(ctx context.Context, id, srcLeaf, dstLeaf, srcDirectoryID, dstDirectoryID string) error {
	if srcDirectoryID == dstDirectoryID && srcLeaf == dstLeaf {
		return nil
	}
	onWay := []place{f.place(dstDirectoryID, dstLeaf)}
	if srcDirectoryID != dstDirectoryID && srcLeaf != dstLeaf {
		onWay = append(onWay, f.place(dstDirectoryID, srcLeaf), f.place(srcDirectoryID, dstLeaf))
	}
	unlock, err := places.lock(ctx, onWay...)
	if err != nil {
		return err
	}
	defer unlock()
	if srcDirectoryID == dstDirectoryID {
		if err := f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: f.opt.Enc.FromStandardName(dstLeaf)}, id); err != nil {
			return fmt.Errorf("move: failed rename: %w", err)
		}
		return nil
	}
	if srcLeaf == dstLeaf {
		return f.moveFileToParent(ctx, id, dstDirectoryID)
	}

	// Moving and renaming are separate v2 operations. If the source name is
	// already occupied in the destination, rename before moving; otherwise move
	// first. Roll back the first operation if the second fails.
	collisions, err := f.findObject(ctx, dstDirectoryID, srcLeaf)
	if err != nil {
		return err
	}
	encodedSrc := f.opt.Enc.FromStandardName(srcLeaf)
	encodedDst := f.opt.Enc.FromStandardName(dstLeaf)
	if len(collisions) > 0 {
		err := f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: encodedDst}, id)
		if nameTaken(err) {
			return f.moveBothTaken(ctx, id, encodedSrc, encodedDst, srcDirectoryID, dstDirectoryID)
		}
		if err != nil {
			return fmt.Errorf("move: failed pre-rename: %w", err)
		}
		if err := f.moveFileToParent(ctx, id, dstDirectoryID); err != nil {
			ctx, cancel := rollbackContext(ctx)
			defer cancel()
			rollbackErr := f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: encodedSrc}, id)
			if rollbackErr != nil {
				f.logHalfMoved(srcLeaf, f.pathIn(srcDirectoryID, dstLeaf))
			}
			return errors.Join(fmt.Errorf("couldn't move file: %w", err), rollbackErr)
		}
		return nil
	}
	if err := f.moveFileToParent(ctx, id, dstDirectoryID); err != nil {
		if nameTaken(err) { // since the lookup
			return f.moveBothTaken(ctx, id, encodedSrc, encodedDst, srcDirectoryID, dstDirectoryID)
		}
		return fmt.Errorf("couldn't move file: %w", err)
	}
	if err := f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: encodedDst}, id); err != nil {
		ctx, cancel := rollbackContext(ctx)
		defer cancel()
		rollbackErr := f.moveFileToParent(ctx, id, srcDirectoryID)
		if rollbackErr != nil {
			f.logHalfMoved(srcLeaf, f.pathIn(dstDirectoryID, srcLeaf))
		}
		return errors.Join(fmt.Errorf("move: failed rename: %w", err), rollbackErr)
	}
	return nil
}

// pathIn returns the path of leaf in the folder, from the top of the account.
func (f *Fs) pathIn(directoryID, leaf string) string {
	dir, ok := f.dirCache.GetInv(directoryID)
	if !ok {
		return fmt.Sprintf("%s in the folder with the ID %s", leaf, directoryID)
	}
	return path.Join(f.root, dir, leaf)
}

// logHalfMoved says where the entry leaf is after a move that failed in the
// middle and could not be undone, as nothing keeps its place free any more.
func (f *Fs) logHalfMoved(leaf string, at ...string) {
	fs.Errorf(f, "%q was only moved halfway, and that could not be undone. It should now be at \"%s\". Move or rename it from there before another file is written with that name, or that file replaces it for good",
		leaf, strings.Join(at, `" or "`))
}

// moveRollbackTimeout bounds the undoing of a move, which goes on after ctx
// was cancelled.
const moveRollbackTimeout = time.Minute

func rollbackContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), moveRollbackTimeout)
}

// tempMoveName is the name of an entry on its way when each of the two
// folders holds an entry with the name it has or gets in the other one.
func tempMoveName(id string) string {
	return ".rclone-move-" + id
}

// moveBothTaken moves and renames through a temporary name. The outcome of a
// failed step can be unknown, so the rollback undoes both the move and the
// rename. If the last rename was applied after all, neither can be undone, as
// both names are taken, and the entry stays at its destination.
func (f *Fs) moveBothTaken(ctx context.Context, id, encodedSrc, encodedDst, srcDirectoryID, dstDirectoryID string) error {
	tempName := tempMoveName(id)
	err := f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: f.opt.Enc.FromStandardName(tempName)}, id)
	if err == nil {
		err = f.moveFileToParent(ctx, id, dstDirectoryID)
	}
	if err == nil {
		err = f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: encodedDst}, id)
	}
	if err == nil {
		return nil
	}
	ctx, cancel := rollbackContext(ctx)
	defer cancel()
	moveErr := f.moveFileToParent(ctx, id, srcDirectoryID)
	renameErr := f.updateFileInformation(ctx, &api.UpdateFileInformation{Name: encodedSrc}, id)
	err = fmt.Errorf("move through a temporary name failed: %w", err)
	if rollbackErr := errors.Join(moveErr, renameErr); rollbackErr != nil {
		f.logHalfMoved(f.opt.Enc.ToStandardName(encodedSrc), f.pathIn(srcDirectoryID, tempName), f.pathIn(dstDirectoryID, tempName))
		return errors.Join(err, fmt.Errorf("rollback failed, the entry may be left as %q: %w", tempName, rollbackErr))
	}
	return err
}

func (f *Fs) moveFileToParent(ctx context.Context, id, destinationID string) error {
	opts := rest.Opts{
		Method:       "POST",
		Path:         "/api/v1/files/" + id + "/move",
		ExtraHeaders: map[string]string{"Idempotency-Key": uuid.NewString()},
		NoResponse:   true,
	}
	move := api.MoveFileRequest{ParentId: requestParentID(destinationID), ConflictPolicy: "fail"}
	return f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := f.srv.CallJSON(ctx, &opts, &move, nil)
		return shouldRetry(ctx, resp, err)
	})
}

// updateFileInformation set's various file attributes most importantly it's name
func (f *Fs) updateFileInformation(ctx context.Context, update *api.UpdateFileInformation, fileID string) error {
	opts := rest.Opts{Method: "PATCH", Path: "/api/v1/files/" + fileID, NoResponse: true}
	if err := f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := f.srv.CallJSON(ctx, &opts, update, nil)
		return shouldRetry(ctx, resp, err)
	}); err != nil {
		return fmt.Errorf("couldn't update file info: %w", err)
	}
	return nil
}

func (f *Fs) putUnchecked(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, *uploadInfo, error) {
	if src.Size() < 0 {
		writer, err := multipart.UploadMultipart(ctx, src, in, multipart.UploadMultipartOptions{
			Open: f, OpenOptions: options,
		})
		if err != nil {
			return nil, nil, err
		}
		completed, ok := writer.(*objectChunkWriter)
		if !ok || completed.o == nil {
			return nil, nil, errAdmissionUnresolved
		}
		return completed.o, completed.uploadInfo, nil
	}
	o := &Object{fs: f, remote: src.Remote()}
	info, err := o.uploadMultipart(ctx, src.Remote(), in, src)
	if err != nil {
		return nil, nil, err
	}
	err = o.createFile(ctx, src, info)
	return o, info, err
}

// FindLeaf finds a directory of name leaf in the folder with ID pathID
func (f *Fs) FindLeaf(ctx context.Context, pathID, leaf string) (pathIDOut string, found bool, err error) {
	unlock, err := places.lock(ctx, f.place(pathID, leaf))
	if err != nil {
		return "", false, err
	}
	files, err := f.findObject(ctx, pathID, leaf)
	unlock()
	if err != nil {
		return "", false, err
	}
	if len(files) == 0 {
		return "", false, nil
	}
	if files[0].Kind == "file" {
		return "", false, fs.ErrorIsFile
	}
	return files[0].Id, true, nil
}

// Put in to the remote path with the modTime given of the given size
//
// When called from outside an Fs by rclone, src.Size() will always be >= 0.
// But for unknown-sized objects (indicated by src.Size() == -1), Put should either
// return an error or upload it properly (rather than e.g. calling panic).
//
// May create the object even if it returns an error - if so
// will return the object and the error, otherwise will return
// nil and the error
func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	admission, err := f.selectUploadAdmission(ctx, "upload", src, src.Remote(), src.Remote(), [32]byte{})
	if err != nil {
		return nil, err
	}
	if admission.snapshot().request != nil {
		// Retained retries reconcile the original session before metadata lookup.
		return f.PutUnchecked(ctx, in, src, options...)
	}
	existingObj, err := f.NewObject(ctx, src.Remote())
	switch err {
	case nil:
		if err = existingObj.Update(ctx, in, src, options...); err != nil {
			return nil, err // what is there is not this upload
		}
		return existingObj, nil
	case fs.ErrorObjectNotFound:
		// Not found so create it
		return f.PutUnchecked(ctx, in, src, options...)
	default:
		return nil, err
	}
}

// PutUnchecked uploads the object
//
// This will create a duplicate if we upload a new file without
// checking to see if there is one already - use Put() for that.
func (f *Fs) PutUnchecked(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	uploaded, info, err := f.putUnchecked(ctx, in, src, options...)
	if err != nil {
		return uploaded, err
	}
	original, ok := uploaded.(*Object)
	if !ok || original.id == "" {
		return uploaded, errAdmissionUnresolved
	}
	resolved, err := f.newObject(ctx, src.Remote()) // lookupAcknowledgedUpload owns the retry
	if errors.Is(err, dircache.ErrNamespaceChanged) {
		resolved, err = f.lookupAcknowledgedUpload(ctx, src.Remote())
	}
	if err != nil {
		return uploaded, err
	}
	current, ok := resolved.(*Object)
	if !ok || current.id != original.id {
		return uploaded, errCommittedConflict
	}
	// Keep the exact guarded publication so the cache can persist its result
	// and authoritative path before it turns clean.
	current.guardedResult = original.guardedResult
	current.generation = original.generation
	current.guardedEpoch = original.guardedEpoch
	info.admission.finish(true)
	return resolved, nil
}

// lookupAcknowledgedUpload re-reads an upload the server has acknowledged
// after its lookup crossed a namespace barrier. Ordered events for any file,
// including this upload's own, move the epoch without changing a directory
// alias, so the answer is trusted when the parent alias is unchanged across
// the read. The caller's identity check rejects a foreign replacement.
func (f *Fs) lookupAcknowledgedUpload(ctx context.Context, remote string) (fs.Object, error) {
	directory, _ := dircache.SplitPath(remote)
	for range postUploadLookupAttempts {
		leaf, directoryID, err := f.dirCache.FindPath(ctx, remote, false)
		if errors.Is(err, dircache.ErrNamespaceChanged) {
			// Re-resolving a dropped parent alias crossed another event.
			continue
		}
		if err != nil {
			if err == fs.ErrorDirNotFound {
				return nil, fs.ErrorObjectNotFound
			}
			return nil, err
		}
		res, err := f.findObject(ctx, directoryID, leaf)
		if err != nil {
			return nil, err
		}
		if id, ok := f.dirCache.Get(directory); !ok || id != directoryID {
			continue
		}
		if len(res) == 0 {
			return nil, fs.ErrorObjectNotFound
		}
		if res[0].Kind == "folder" {
			return nil, fs.ErrorIsDir
		}
		return f.newObjectWithInfo(ctx, remote, &res[0])
	}
	return nil, dircache.ErrNamespaceChanged
}

// GuardedWriteResult returns the exact guarded publication of this object.
func (o *Object) GuardedWriteResult() (fs.GuardedWriteResult, bool) {
	if o == nil || o.fs == nil || o.guardedResult == nil {
		return fs.GuardedWriteResult{}, false
	}
	entry := o.guardedResult
	result := fs.GuardedWriteResult{
		Object: o, ResultID: entry.Id, Generation: strconv.FormatInt(entry.Generation, 10),
		Size: entry.Size, NamespaceEpoch: o.guardedEpoch,
	}
	if entry.Hash != nil {
		result.Hash = fs.ContentHash{Algorithm: entry.Hash.Algorithm, Value: strings.ToLower(entry.Hash.Value)}
	}
	if entry.ParentSegments != nil {
		result.ParentSegments = append([]string(nil), (*entry.ParentSegments)...)
		result.LocationKnown = true
	}
	return result, true
}

// Update the already existing object
//
// Copy the reader into the object updating modTime and size.
//
// The new object may have been created if an error is returned
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	if src.Size() < 0 {
		src = fs.NewOverrideRemote(src, o.Remote())
		updated, _, err := o.fs.putUnchecked(ctx, in, src, options...)
		if err != nil {
			return err
		}
		completed, ok := updated.(*Object)
		if !ok || completed.id == "" {
			return errAdmissionUnresolved
		}
		o.assign(completed)
		return nil
	}
	info, err := o.uploadMultipart(ctx, o.Remote(), in, src)
	if err != nil {
		return err
	}
	before := o.clone()
	if _, err = o.completeUpload(ctx, info); err != nil {
		return err
	}
	if err = o.confirmUpload(ctx, info); err != nil {
		o.assign(before)
	}
	return err
}

// PutStream uploads to the remote path with the modTime given of indeterminate size
func (f *Fs) PutStream(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.Put(ctx, in, src, options...)
}

// OpenChunkWriter returns the chunk size and a ChunkWriter
//
// Pass in the remote and the src object
// You can also use options to hint at the desired chunk size
func (f *Fs) OpenChunkWriter(
	ctx context.Context,
	remote string,
	src fs.ObjectInfo,
	options ...fs.OpenOption) (info fs.ChunkWriterInfo, writer fs.ChunkWriter, err error) {
	o := &Object{fs: f, remote: remote}
	uploadInfo, err := o.prepareStreams(ctx, remote, src, f.opt.UploadConcurrency)
	if err != nil {
		return info, nil, fmt.Errorf("prepare upload: %w", err)
	}
	return fs.ChunkWriterInfo{
		ChunkSize:         uploadInfo.chunkSize,
		Concurrency:       f.opt.UploadConcurrency,
		LeavePartsOnError: src.Size() >= 0,
	}, &objectChunkWriter{o: o, uploadInfo: uploadInfo}, nil
}

// CreateDir makes a directory with pathID as parent and name leaf
func (f *Fs) CreateDir(ctx context.Context, pathID, leaf string) (string, error) {
	if err := f.reconcileCreateDir(ctx, pathID, leaf); err != nil {
		return "", err
	}
	opts := rest.Opts{
		Method:       "POST",
		Path:         "/api/v1/folders",
		ExtraHeaders: map[string]string{"Idempotency-Key": uuid.NewString()},
	}
	unlock, err := places.lock(ctx, f.place(pathID, leaf))
	if err != nil {
		return "", err
	}
	defer unlock()
	mkdir := api.FolderCreateRequest{
		ParentId: requestParentID(pathID), Name: f.opt.Enc.FromStandardName(leaf), ConflictPolicy: "fail",
	}
	var info api.FileInfo
	err = f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := f.srv.CallJSON(ctx, &opts, &mkdir, &info)
		return shouldRetry(ctx, resp, err)
	})
	if apiErr := (*apiError)(nil); errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict && apiErr.Code == "conflict" {
		// Created by an attempt without an answer, or by another client.
		if files, findErr := f.findObject(ctx, pathID, leaf); findErr == nil && len(files) != 0 && files[0].Kind == "folder" {
			return files[0].Id, nil
		}
	}
	if err != nil {
		return "", err
	}
	return info.Id, nil
}

// Mkdir makes the directory (container, bucket)
//
// Shouldn't return an error if it already exists
func (f *Fs) Mkdir(ctx context.Context, dir string) (err error) {
	if err := f.reconcileAdmissions(ctx, nil, "", dir, true); err != nil {
		return err
	}
	return f.retryNamespace(ctx, func() error {
		_, err := f.dirCache.FindDir(ctx, dir, true)
		return err
	})
}

// forgetFromTop forgets p, a path from the account root, and its parents, as
// far as this remote knows them. The root folder itself is resolved again only
// if it is p or lies in p: a mount stays on it whatever happens below it.
func (f *Fs) forgetFromTop(p string) {
	if p == f.root || strings.HasPrefix(f.root, p+"/") {
		f.dirCache.ForgetPath(p)
		return
	}
	below := p
	if f.root != "" {
		var inside bool
		if below, inside = strings.CutPrefix(p, f.root+"/"); !inside {
			return
		}
	}
	first, _, _ := strings.Cut(below, "/")
	f.dirCache.ForgetPath(path.Join(f.root, first))
}

// findPathID resolves p, a path below the folder id, without the cache.
func (f *Fs) findPathID(ctx context.Context, id, p string) (string, error) {
	for leaf := range strings.SplitSeq(p, "/") {
		var found bool
		var err error
		if id, found, err = f.FindLeaf(ctx, id, leaf); err != nil {
			return "", err
		} else if !found {
			return "", fs.ErrorDirNotFound
		}
	}
	return id, nil
}

func (f *Fs) purgeCheck(ctx context.Context, dir string, check bool) error {
	root := path.Join(f.root, dir)
	if root == "" {
		return errors.New("can't purge root directory")
	}
	if err := f.checkHeld(ctx, dir, true); err != nil {
		return err
	}
	// The cached ID may belong to a folder that another client moved away.
	// A mount follows its root folder by ID, so only the root itself is looked
	// up from the account root.
	startID, p := rootID, root
	if dir != "" {
		if err := f.retryNamespace(ctx, func() (err error) {
			startID, err = f.dirCache.RootID(ctx, false)
			return err
		}); err != nil {
			return err
		}
		p = dir
	}
	directoryID, err := f.findPathID(ctx, startID, p)
	if err != nil && err != fs.ErrorDirNotFound {
		return err
	}
	if cached, ok := f.dirCache.Get(dir); ok && cached != directoryID {
		f.forgetFromTop(root)
	}
	if err != nil {
		return err
	}
	if check {
		files, _, err := f.listPages(directoryID, 1).next(ctx)
		if err != nil {
			return err
		}
		if len(files) > 0 {
			return fs.ErrorDirectoryNotEmpty
		}
	}
	opts := rest.Opts{Method: "DELETE", Path: "/api/v1/files/" + directoryID, NoResponse: true}
	if err := f.deleteOnce(ctx, &opts); err != nil {
		return err
	}
	if dir == "" {
		// The pinned ID is gone: the next use resolves or creates the root again.
		f.dirCache.ForgetPath(root)
		return nil
	}
	f.dirCache.FlushDir(dir)
	return nil
}

// Rmdir removes the directory (container, bucket) if empty
//
// Return an error if it doesn't exist or isn't empty
func (f *Fs) Rmdir(ctx context.Context, dir string) (err error) {
	return f.purgeCheck(ctx, dir, true)
}

// Purge all files in the directory specified
//
// Implement this if you have a way of deleting all the files
// quicker than just running Remove() on the result of List()
//
// Return an error if it doesn't exist
func (f *Fs) Purge(ctx context.Context, dir string) error {
	return f.purgeCheck(ctx, dir, false)
}

// Move src to this remote using server-side move operations.
//
// This is stored with the remote path given.
//
// It returns the destination Object and a possible error.
//
// Will only be called if src.Fs().Name() == f.Name()
//
// If it isn't possible then return fs.ErrorCantMove
func (f *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	srcObj, ok := src.(*Object)
	if !ok {
		fs.Debugf(nil, "Can't move - not same remote type: %T", src)
		return nil, fs.ErrorCantMove
	}
	if intent, ok := admissionIntent(ctx); ok {
		primary, usable := intent.Destination.(*Fs)
		if !usable || intent.Source == nil {
			return nil, &fs.UploadAdmissionError{Err: errAdmissionUnresolved}
		}
		if _, err := primary.CheckUploadAdmission(ctx, intent.Source, intent.DestinationRemote); err != nil {
			return nil, &fs.UploadAdmissionError{Err: err}
		}
	}
	var srcLeaf, srcParentID, dstLeaf, directoryID string
	err := f.retryNamespace(ctx, func() (err error) {
		if err := f.reconcileAdmissions(ctx, srcObj.fs, src.Remote(), remote, false); err != nil {
			return &fs.UploadAdmissionError{Err: err}
		}
		if err := srcObj.fs.checkHeld(ctx, src.Remote(), false); err != nil {
			return err
		}
		if srcLeaf, srcParentID, err = srcObj.fs.dirCache.FindPath(ctx, src.Remote(), false); err != nil {
			return err
		}
		dstLeaf, directoryID, err = f.dirCache.FindPath(ctx, remote, true)
		return err
	})
	if err != nil {
		return nil, err
	}

	if srcParentID == directoryID && srcLeaf == dstLeaf {
		// Nothing to do only if the file still is where src says it is.
		info, err := f.getFileByID(ctx, srcObj.id)
		if err != nil {
			return nil, err
		}
		if info.Status != "active" {
			return nil, fs.ErrorObjectNotFound
		}
		srcParentID, srcLeaf = parentIDOrRoot(info.ParentId), f.opt.Enc.ToStandardName(info.Name)
	}
	move := &unknownDirMove{
		srcPath: path.Join(srcObj.fs.root, src.Remote()), id: srcObj.id,
		srcDirectoryID: srcParentID, srcLeaf: srcLeaf, dstDirectoryID: directoryID, dstLeaf: dstLeaf,
	}
	if last, ok := srcObj.fs.moves.Load(srcObj.id); ok {
		// An earlier attempt can have left it anywhere on its way.
		_, parentID, leaf, ok, err := last.(*unknownDirMove).partLocation(ctx, f)
		if err != nil {
			return nil, fmt.Errorf("move: failed to find a partly moved file: %w", err)
		}
		if ok {
			srcParentID, srcLeaf = parentID, leaf
		}
	}
	err = f.moveTo(ctx, srcObj.id, srcLeaf, dstLeaf, srcParentID, directoryID)
	if err != nil {
		move.failedAt = time.Now()
		srcObj.fs.moves.Store(srcObj.id, move)
	} else {
		srcObj.fs.moves.Delete(srcObj.id)
	}
	// A file move changes no directory alias; only both parents' fences move.
	// A failed move may still have changed either parent.
	f.dirCache.BumpDir(srcParentID, directoryID)
	// A file root's Fs values share one cache, so compare caches, not Fs.
	if srcObj.fs.dirCache != f.dirCache {
		srcObj.fs.dirCache.BumpDir(srcParentID, directoryID)
	}
	if err != nil {
		return nil, err
	}
	newObj := srcObj.clone()
	newObj.remote = remote
	newObj.fs = f
	newObj.name, newObj.parentId = f.opt.Enc.FromStandardName(dstLeaf), directoryID
	return newObj, nil
}

// unknownDirMove is a DirMove, or a Move, that returned an error although the
// server may have applied all or part of it.
type unknownDirMove struct {
	srcPath, dstPath string // paths from the account root
	id               string // the folder or file being moved
	srcDirectoryID   string
	srcLeaf          string
	dstDirectoryID   string
	dstLeaf          string
	failedAt         time.Time
}

// unknownDirMoveMaxAge is how long a failed DirMove is remembered, on top of
// --retries-sleep: enough for the retries of one command, which start at once.
const unknownDirMoveMaxAge = time.Minute

func (m *unknownDirMove) expired(ctx context.Context) bool {
	return time.Since(m.failedAt) > unknownDirMoveMaxAge+time.Duration(fs.GetConfig(ctx).RetriesInterval)
}

var errSameDirectory = errors.New("source and destination are the same directory")

// forgetUnknownDirMove drops the remembered DirMove of the folder id.
func (f *Fs) forgetUnknownDirMove(id string) {
	if last := f.dirMove.Load(); last != nil && last.id == id {
		f.dirMove.CompareAndSwap(last, nil)
	}
}

// partLocation returns the entry with its parent and leaf. ok says that it is
// still where a step of this move or its rollback can have left it.
func (m *unknownDirMove) partLocation(ctx context.Context, f *Fs) (info *api.FileInfo, directoryID, leaf string, ok bool, err error) {
	info, err = f.getFileByID(ctx, m.id)
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return nil, "", "", false, nil
	}
	if err != nil {
		return nil, "", "", false, err
	}
	directoryID, leaf = parentIDOrRoot(info.ParentId), f.opt.Enc.ToStandardName(info.Name)
	ok = info.Status == "active" &&
		(directoryID == m.srcDirectoryID || directoryID == m.dstDirectoryID) &&
		(leaf == m.srcLeaf || leaf == m.dstLeaf || leaf == tempMoveName(m.id))
	return info, directoryID, leaf, ok, nil
}

// findDirID returns the ID of dir, or "" if there is no such directory.
func (f *Fs) findDirID(ctx context.Context, dir string) (id string, err error) {
	err = f.retryNamespace(ctx, func() (err error) {
		id, err = f.dirCache.FindDir(ctx, dir, false)
		return err
	})
	if errors.Is(err, fs.ErrorDirNotFound) {
		return "", nil
	}
	return id, err
}

// DirMove moves src, srcRemote to this remote at dstRemote
// using server-side move operations.
//
// Will only be called if src.Fs().Name() == f.Name()
//
// If it isn't possible then return fs.ErrorCantDirMove

// If destination exists then return fs.ErrorDirExists
func (f *Fs) DirMove(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
	srcFs, ok := src.(*Fs)
	if !ok {
		fs.Debugf(nil, "Can't move directory - not same remote type: %T", src)
		return fs.ErrorCantDirMove
	}
	if err := f.reconcileAdmissions(ctx, srcFs, srcRemote, dstRemote, true); err != nil {
		return &fs.UploadAdmissionError{Err: err}
	}
	if err := srcFs.checkHeld(ctx, srcRemote, true); err != nil {
		return err
	}
	srcPath, dstPath := path.Join(srcFs.root, srcRemote), path.Join(f.root, dstRemote)
	last := f.dirMove.Load()
	if last == nil || last.srcPath != srcPath || last.dstPath != dstPath || last.expired(ctx) {
		last = new(unknownDirMove)
	}
	move := unknownDirMove{srcPath: srcPath, dstPath: dstPath}
	var err error
	for fresh := false; ; fresh = true {
		err = f.retryNamespace(ctx, func() (err error) {
			move.id, move.srcDirectoryID, move.srcLeaf, move.dstDirectoryID, move.dstLeaf, err = f.dirCache.DirMove(ctx, srcFs.dirCache, srcFs.root, srcRemote, f.root, dstRemote)
			return err
		})
		if err != fs.ErrorDirExists {
			break
		}
		// ErrorDirExists makes the caller move the files one by one and delete
		// the source files, so never return it for one folder with two paths.
		srcID, err := srcFs.findDirID(ctx, srcRemote)
		if err != nil {
			return err
		}
		dstID, err := f.findDirID(ctx, dstRemote)
		if err != nil {
			return err
		}
		moved := srcID == "" && dstID == last.id // by an earlier attempt
		if dstID != "" && srcID != dstID && !moved {
			return fs.ErrorDirExists
		}
		if fresh {
			switch {
			case dstID == "":
				return fs.ErrorDirNotFound
			case moved:
				f.forgetUnknownDirMove(dstID)
				return nil
			case srcPath == dstPath:
				return nil
			}
			return errSameDirectory
		}
		// One of the two paths may be stale, at any level.
		if srcID != "" {
			last = &unknownDirMove{id: srcID}
		}
		for _, remote := range []*Fs{srcFs, f} {
			remote.forgetFromTop(srcPath)
			remote.forgetFromTop(dstPath)
		}
	}
	if errors.Is(err, fs.ErrorDirNotFound) && last.id != "" {
		_, directoryID, leaf, ok, locateErr := last.partLocation(ctx, f)
		if locateErr != nil {
			return fmt.Errorf("dirmove: failed to find a partly moved directory: %w", locateErr)
		}
		if ok {
			move.id, move.srcDirectoryID, move.srcLeaf, err = last.id, directoryID, leaf, nil
		}
	}
	if err != nil {
		return err
	}
	err = f.moveTo(ctx, move.id, move.srcLeaf, move.dstLeaf, move.srcDirectoryID, move.dstDirectoryID)
	// A failed move may still have been applied, so neither remote may go on
	// using what it knew about either path.
	for _, dc := range []*dircache.DirCache{srcFs.dirCache, f.dirCache} {
		dc.ForgetPath(srcPath)
		dc.ForgetPath(dstPath)
		// A listing can have seen it on its way.
		dc.ForgetPath(path.Join(path.Dir(dstPath), move.srcLeaf))
		dc.ForgetPath(path.Join(path.Dir(srcPath), move.dstLeaf))
	}
	if err != nil {
		move.failedAt = time.Now()
		f.dirMove.Store(&move)
		return fmt.Errorf("dirmove: failed to move: %w", err)
	}
	f.forgetUnknownDirMove(move.id)
	srcFs.forgetUnknownDirMove(move.id)
	return nil
}

func (o *Object) Remove(ctx context.Context) error {
	if intent, ok := admissionIntent(ctx); ok {
		// A move deletes its destination first; do not if Move will refuse it.
		if source, ok := intent.Source.(*Object); ok && source.id != o.id {
			if err := o.fs.reconcileAdmissions(ctx, source.fs, source.remote, o.remote, false); err != nil {
				return &fs.UploadAdmissionError{Err: err}
			}
		}
	}
	if err := o.fs.checkHeld(ctx, o.remote, false); err != nil {
		return err
	}
	opts := rest.Opts{Method: "DELETE", Path: "/api/v1/files/" + o.id, NoResponse: true}
	return o.fs.deleteOnce(ctx, &opts)
}

// PublicLink adds a "readable by anyone with link" permission on the given file or folder.
func (f *Fs) PublicLink(ctx context.Context, remote string, expire fs.Duration, unlink bool) (string, error) {
	id, err := f.dirCache.FindDir(ctx, remote, false)
	if err != nil {
		o, objectErr := f.NewObject(ctx, remote)
		if objectErr != nil {
			return "", objectErr
		}
		id = o.(fs.IDer).ID()
	}
	if unlink {
		shares, err := f.getFileShares(ctx, id)
		if err != nil {
			if errors.Is(err, fs.ErrorObjectNotFound) {
				return "", nil
			}
			return "", err
		}
		for _, share := range shares {
			if share.RevokedAt != nil {
				continue
			}
			opts := rest.Opts{Method: "DELETE", Path: "/api/v1/shares/" + share.ID, NoResponse: true}
			if err := f.pacer.CallRetryAfter(ctx, func() (bool, error) {
				resp, callErr := f.srv.Call(ctx, &opts)
				return shouldRetry(ctx, resp, callErr)
			}); err != nil {
				return "", err
			}
		}
		return "", nil
	}
	payload := api.FileShareCreate{}
	if f.opt.LinkPassword != "" {
		payload.Password = f.opt.LinkPassword
	}
	if expire < fs.DurationOff {
		expiresAt := time.Now().Add(time.Duration(expire)).UTC()
		payload.ExpiresAt = &expiresAt
	}
	opts := rest.Opts{
		Method:       "POST",
		Path:         "/api/v1/files/" + id + "/shares",
		ExtraHeaders: map[string]string{"Idempotency-Key": uuid.NewString()},
	}
	var created api.FileShareCreated
	if err := f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, callErr := f.srv.CallJSON(ctx, &opts, &payload, &created)
		return shouldRetry(ctx, resp, callErr)
	}); err != nil {
		return "", err
	}
	if created.PublicURL == "" {
		return "", fmt.Errorf("TelDrive returned an empty public URL")
	}
	return created.PublicURL, nil
}

// errContentChanged reports that a read of an object reached a different
// content version than an earlier read of the same object.
var errContentChanged = errors.New("teldrive: file content changed during read")

// Open an object for read
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (in io.ReadCloser, err error) {
	var resp *http.Response

	// An upload may replace the fields of o at any time.
	o.mu.Lock()
	id, name, size, hash := o.id, o.name, o.size, o.hash
	o.mu.Unlock()
	fs.FixRangeOption(options, size)

	opts := rest.Opts{
		Method:  "GET",
		Path:    fmt.Sprintf("/api/v1/files/%s/content", id),
		Options: options,
	}
	// "." and ".." would be resolved as path segments by proxies.
	if name != "" && name != "." && name != ".." {
		opts.Path += "/" + url.PathEscape(name)
	}
	var requestRange string
	for _, option := range options {
		if key, value := option.Header(); strings.EqualFold(key, "Range") {
			requestRange = value
		}
	}
	// Each part in Telegram starts at a multiple of the block size, so one is
	// lost as a whole. A player asks for it with each read.
	var start int64
	if r, err := fs.ParseRangeOption(requestRange); err == nil {
		start, _ = r.Decode(size)
	}
	block := start / tdhash.BlockSize
	o.mu.Lock()
	lost := o.lost[block]
	o.mu.Unlock()
	if lost.id == id && time.Now().Before(lost.until) {
		return nil, lost.err
	}
	// The server's content ETag is the quoted content hash; generation ETags
	// of hash-less files also move on metadata edits, so those stay unbound.
	var expected string
	if hash != "" {
		expected = `"` + hash + `"`
	}
	if requestRange != "" && expected != "" {
		opts.ExtraHeaders = map[string]string{"If-Range": expected}
	}
	defer func() {
		if fs.GetConfig(ctx).LogLevel < fs.LogLevelDebug {
			return
		}
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		fs.Debugf(o.fs, "open range: file %s, range %q, status %d, cause %s", id, requestRange, status, logCause(err))
	}()

	err = o.fs.openPacer.Split(id).CallRetryAfter(ctx, func() (bool, error) {
		resp, err = o.fs.srv.Call(ctx, &opts)
		return shouldRetry(ctx, resp, err)
	})

	if err != nil {
		if errors.Is(err, fs.ErrorContentLost) {
			o.mu.Lock()
			if o.lost == nil {
				o.lost = make(map[int64]lostBlock)
			}
			o.lost[block] = lostBlock{id, err, time.Now().Add(lostBlockTime)}
			o.mu.Unlock()
		}
		return nil, err
	}
	if err := checkContentVersion(resp, expected, requestRange); err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	if err := validateRangeResponse(resp, requestRange, size, expected == ""); err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	return resp.Body, nil
}

// checkContentVersion rejects a response from a content version other than
// expected. A 200 to a range request that carried If-Range means the server
// saw a different version. A missing ETag is accepted.
func checkContentVersion(resp *http.Response, expected, requestRange string) error {
	if expected == "" {
		return nil
	}
	if requestRange != "" && resp.StatusCode == http.StatusOK {
		return fserrors.NoRetryError(errContentChanged)
	}
	if etag := resp.Header.Get("ETag"); etag != "" && etag != expected {
		return fserrors.NoRetryError(errContentChanged)
	}
	return nil
}

// validateRangeResponse checks that resp carries exactly the requested bytes.
// Unlike rest.CheckContentRange it rejects a 206 without Content-Range, so a
// partial body can never be read as if it started at the requested offset.
// For a hashless file the size is the only content version there is, so a
// different complete size means the content changed.
func validateRangeResponse(resp *http.Response, requestRange string, size int64, hashless bool) error {
	if served := servedSize(resp); hashless && size >= 0 && served >= 0 && served != size {
		return fserrors.NoRetryError(fmt.Errorf("%w: %d bytes, expected %d", errContentChanged, served, size))
	}
	if requestRange == "" {
		// A truthful but short Content-Length would otherwise end in a clean EOF.
		if size >= 0 && resp.ContentLength >= 0 && resp.ContentLength != size {
			return fmt.Errorf("Content-Length %d does not match object size %d", resp.ContentLength, size)
		}
		return nil
	}
	if resp.StatusCode == http.StatusPartialContent && resp.Header.Get("Content-Range") == "" {
		return fmt.Errorf("partial response to range request %q has no Content-Range", requestRange)
	}
	return rest.CheckContentRange(resp, []fs.OpenOption{&fs.HTTPOption{Key: "Range", Value: requestRange}}, size)
}

// servedSize returns the complete file size resp reports, or -1.
func servedSize(resp *http.Response) int64 {
	switch resp.StatusCode {
	case http.StatusOK:
		return resp.ContentLength
	case http.StatusPartialContent:
		if got, err := rest.ParseContentRange(resp.Header.Get("Content-Range")); err == nil {
			return got.Size
		}
	}
	return -1
}

// copyRetryDelay is the time before the next request for a copy that failed or
// may still run, so that the low level retries outlast a short trouble.
const copyRetryDelay = time.Second

// apiErrorCode returns the code of an error that the server itself sent.
func apiErrorCode(err error) string {
	if status, ok := errors.AsType[*apiError](err); ok && status.DecodeErr == nil {
		return status.Code
	}
	return ""
}

// isCopyOf reports whether file has the contents and the time of src.
func (f *Fs) isCopyOf(ctx context.Context, src *Object, file *api.FileInfo) bool {
	srcHash, err := src.Hash(ctx, telDriveHash)
	fileHash, _ := listedHash(file)
	return err == nil && srcHash != "" && file.Kind == "file" && file.Size == src.size && fileHash == srcHash && file.ModTime.Equal(src.modTime)
}

// Copy src to this remote using server-side copy operations.
//
// This is stored with the remote path given.
//
// It returns the destination Object and a possible error.
//
// Will only be called if src.Fs().Name() == f.Name()
//
// If it isn't possible then return fs.ErrorCantCopy
func (f *Fs) Copy(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	srcObj, ok := src.(*Object)
	if !ok {
		return nil, fs.ErrorCantCopy
	}
	transport := admissionDigest(struct {
		Remote       [32]byte
		Path, FileID string
	}{srcObj.fs.admissionRemoteIdentity(), admissionSourcePath(srcObj), srcObj.id})
	requestedRemote := remote
	if intent, ok := admissionIntent(ctx); ok {
		requestedRemote = intent.DestinationRemote
	}
	admission, release, err := f.acquireUploadAdmission(ctx, "copy", src, requestedRemote, remote, transport)
	if err != nil {
		return nil, err
	}
	defer func() { release() }()
	selected := admission.snapshot()
	fresh := selected.copyRequest == nil
	if fresh {
		var srcLeaf, srcParentID, dstLeaf, directoryID string
		err := f.retryNamespace(ctx, func() (err error) {
			if srcLeaf, srcParentID, err = srcObj.fs.dirCache.FindPath(ctx, src.Remote(), false); err != nil {
				return err
			}
			dstLeaf, directoryID, err = f.dirCache.FindPath(ctx, remote, true)
			return err
		})
		if err != nil {
			return nil, err
		}
		if srcParentID == directoryID && dstLeaf == srcLeaf {
			return nil, fs.ErrorCantCopy
		}
		payload := api.FileCopy{
			ParentId: requestParentID(directoryID), Name: f.opt.Enc.FromStandardName(dstLeaf), ConflictPolicy: "fail",
		}
		if err := admission.freezeCopyRequest(ctx, srcObj.id, payload); err != nil {
			return nil, err
		}
		selected = admission.snapshot()
	}
	opts := rest.Opts{
		Method:       "POST",
		Path:         "/api/v1/files/" + url.PathEscape(selected.copySourceID) + "/copy",
		ExtraHeaders: map[string]string{"Idempotency-Key": selected.key},
	}
	var info api.FileInfo
	attempts := 0
	// After a lost answer a plain conflict can also mean that the first request still runs.
	mayRun := func() bool { return attempts > 1 || !fresh && !selected.finished }
	var found []api.FileInfo // at the destination, after a conflict
	var lookupErr error
	lookup := func() {
		found, lookupErr = f.findObject(ctx, parentIDOrRoot(selected.copyRequest.ParentId), f.opt.Enc.ToStandardName(selected.copyRequest.Name))
	}
	limit := fs.GetConfig(ctx).LowLevelRetries
	for wait := true; wait; {
		wait = false
		unlock, lockErr := places.lock(ctx, place{parentIDOrRoot(selected.copyRequest.ParentId), selected.copyRequest.Name})
		if lockErr != nil {
			return nil, lockErr
		}
		err = f.pacer.CallRetryAfter(ctx, func() (bool, error) {
			attempts++
			resp, err := f.srv.CallJSON(ctx, &opts, selected.copyRequest, &info)
			switch code := apiErrorCode(err); {
			case code == "copy_failed":
				return false, err // the server repeats this answer for the key
			case code == "conflict" && mayRun() && !admission.wrapped:
				lookup()
				wait = lookupErr == nil && len(found) == 0 && attempts < limit
				return false, err
			}
			retry, err := shouldRetry(ctx, resp, err)
			if retry && attempts >= limit { // the pacer starts to count again after a wait
				return false, fserrors.RetryError(err)
			}
			return retry, err
		})
		unlock()
		if wait {
			// Not in the pacer, which would slow down all other calls.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(copyRetryDelay):
			}
		}
	}
	var status *apiError
	if admission.wrapped && errors.As(err, &status) && status.StatusCode == http.StatusConflict {
		// The copy never replaces a file, so send the contents instead.
		return nil, fs.ErrorCantCopy
	}
	code := apiErrorCode(err)
	if code == "conflict" || code == "copy_conflict" {
		if code == "copy_conflict" || !mayRun() {
			lookup()
		}
		if lookupErr != nil {
			return nil, errors.Join(err, lookupErr)
		}
		switch {
		case len(found) == 0 && code == "copy_conflict":
			admission.finish(false)
			return nil, pacer.RetryAfterError(err, copyRetryDelay)
		case len(found) == 0:
			return nil, err
		case !mayRun():
			admission.finish(false)
			if found[0].Kind == "file" {
				return nil, fs.ErrorCantCopy
			}
			return nil, err
		case f.isCopyOf(ctx, srcObj, &found[0]):
			info, err = found[0], nil // the answer of this copy was lost
		default:
			return nil, err // someone else may have stored this file meanwhile
		}
	}
	moved := err == nil && (info.Name != selected.copyRequest.Name ||
		parentIDOrRoot(info.ParentId) != parentIDOrRoot(selected.copyRequest.ParentId))
	if selected.finished && (moved || refusedOutright(err, attempts)) {
		// The file of the finished copy has left this name, so copy again.
		admission.finish(false)
		release()
		release = func() {}
		return f.Copy(ctx, src, remote)
	}
	if err != nil {
		switch {
		case code == "copy_failed":
			admission.finish(false)
			return nil, pacer.RetryAfterError(err, copyRetryDelay)
		case code == "internal_error":
			// Older servers repeat this for a failed copy. If a copy did succeed, its name refuses the next one.
			admission.finish(false)
		case fresh && refusedOutright(err, attempts):
			admission.finish(false)
		}
		return nil, err
	}
	result, err := f.newObjectWithInfo(ctx, remote, &info)
	if err != nil {
		return nil, err
	}
	if intent, ok := admissionIntent(ctx); ok {
		if err := f.verifyAdmissionCopy(ctx, intent.Source, result); err != nil {
			return nil, &fs.UploadAdmissionError{Err: err}
		}
	}
	admission.setCopied(true)
	return result, nil
}

// About gets quota information
func (f *Fs) About(ctx context.Context) (usage *fs.Usage, err error) {
	opts := rest.Opts{
		Method: "GET",
		Path:   "/api/v1/files/statistics/categories",
	}
	var stats []api.CategorySize
	err = f.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := f.srv.CallJSON(ctx, &opts, nil, &stats)
		return shouldRetry(ctx, resp, err)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read user info: %w", err)
	}

	total := int64(0)
	for category := range stats {
		total += stats[category].TotalSize
	}
	return &fs.Usage{Used: fs.NewUsageValue(total)}, nil
}

// Fs returns the parent Fs
func (o *Object) Fs() fs.Info {
	return o.fs
}

// Return a string version
func (o *Object) String() string {
	if o == nil {
		return "<nil>"
	}
	return o.remote
}

// Remote returns the remote path
func (o *Object) Remote() string {
	return o.remote
}

// ModTime returns the modification time of the object
//
// It attempts to read the objects mtime and if that isn't present the
// LastModified returned in the http headers
func (o *Object) ModTime(ctx context.Context) time.Time {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.modTime
}

func (o *Object) MimeType(ctx context.Context) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.mimeType
}

// Size returns the size of an object in bytes
func (o *Object) Size() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.size
}

func (o *Object) Hash(ctx context.Context, t hash.Type) (string, error) {
	if t != telDriveHash {
		return "", hash.ErrUnsupported
	}

	o.mu.Lock()
	id, value, known := o.id, o.hash, o.hashKnown
	o.mu.Unlock()
	if value != "" {
		return value, nil
	}
	if known {
		return "", hash.ErrUnsupported
	}

	// Fetch from server once if no file info has told us
	var file api.FileInfo
	opts := rest.Opts{
		Method: "GET",
		Path:   "/api/v1/files/" + id,
	}

	err := o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := o.fs.srv.CallJSON(ctx, &opts, nil, &file)
		return shouldRetry(ctx, resp, err)
	})

	if err != nil {
		return "", fmt.Errorf("failed to get file hash: %w", err)
	}

	if file.Hash != nil {
		value = file.Hash.Value
	}
	o.mu.Lock()
	// File info applied during the request is newer than this answer.
	if o.id == id && !o.hashKnown {
		o.hash, o.hashKnown = value, true
	}
	o.mu.Unlock()
	if value == "" {
		return "", hash.ErrUnsupported
	}
	return value, nil
}

// ID returns the ID of the Object if known, or "" if not
func (o *Object) ID() string {
	return o.id
}

// ParentID implements fs.ParentIDer.
func (o *Object) ParentID() string {
	return o.parentId
}

// Storable returns whether this object is storable
func (o *Object) Storable() bool {
	return true
}

// SetModTime sets the modification time of the local fs object
func (o *Object) SetModTime(ctx context.Context, modTime time.Time) error {
	modTime = modTime.UTC().Truncate(o.fs.Precision())
	updateInfo := &api.UpdateFileInformation{
		ModTime: &modTime,
	}
	err := o.fs.updateFileInformation(ctx, updateInfo, o.id)
	if err != nil {
		return fmt.Errorf("couldn't update mod time: %w", err)
	}
	o.mu.Lock()
	o.modTime = modTime
	o.mu.Unlock()
	return nil
}

// DirCacheFlush an optional interface to flush internal directory cache
// DirCacheFlush resets the directory cache - used in testing
// as an optional interface
func (f *Fs) DirCacheFlush() {
	f.dirCache.ResetRoot()
}

func (o *Object) applyFileInfo(info *api.FileInfo) {
	if o == nil || info == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.id = info.Id
	o.size = info.Size
	o.parentId = parentIDOrRoot(info.ParentId)
	o.name = info.Name
	o.modTime = info.ModTime
	o.mimeType = info.MimeType
	o.hash, o.hashKnown = listedHash(info)
	o.generation = info.Generation
}

func setParentParameter(values url.Values, parentID string) {
	if parentID != "" && parentID != rootID {
		values.Set("parentId", parentID)
	}
}

func parentIDOrRoot(parentID string) string {
	if parentID == "" {
		return rootID
	}
	return parentID
}

func requestParentID(parentID string) string {
	if parentID == rootID {
		return ""
	}
	return parentID
}

// listedHash returns the hash state of server file info: every response
// carries the hash of a file that has one, so its absence means "no hash". A
// hash this client cannot use stays unknown.
func listedHash(info *api.FileInfo) (value string, known bool) {
	value = fileHashValue(info.Hash)
	return value, value != "" || info.Hash == nil
}

func fileHashValue(value *api.FileHash) string {
	if value == nil || value.Algorithm != "blake3" {
		return ""
	}
	return value.Value
}

// Check the interfaces are satisfied
var (
	_ fs.Fs              = (*Fs)(nil)
	_ fs.Copier          = (*Fs)(nil)
	_ fs.Mover           = (*Fs)(nil)
	_ fs.DirMover        = (*Fs)(nil)
	_ fs.Object          = (*Object)(nil)
	_ fs.MimeTyper       = &Object{}
	_ fs.OpenChunkWriter = (*Fs)(nil)
	_ fs.IDer            = (*Object)(nil)
	_ fs.DirCacheFlusher = (*Fs)(nil)
	_ fs.PublicLinker    = (*Fs)(nil)
	_ fs.ParentIDer      = (*Object)(nil)
	_ fs.Abouter         = (*Fs)(nil)
	_ fs.ListRer         = (*Fs)(nil)
)
