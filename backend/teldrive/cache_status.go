package teldrive

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/rest"
)

const (
	cacheStatusFiles = 500     // the server takes no more in one report
	cacheStatusBytes = 1 << 20 // nor this
	cacheStatusHeld  = 1000    // characters of a reason, of which it takes 8,192

	cacheStatusLimit = 10 * time.Second // for one report

	// pauses after a report
	cacheStatusWaiting = 15 * time.Second // while files wait
	cacheStatusIdle    = time.Minute
	cacheStatusChanged = 5 * time.Second // at least, after a change of the queue
	cacheStatusRefused = time.Hour       // by a server that does not know reports
)

// ReportCacheStatus tells the server what waits in the VFS cache, for its page.
func (f *Fs) ReportCacheStatus(ctx context.Context, status func(maxFiles int) fs.CacheStatus, changed <-chan struct{}) {
	go f.reportCacheStatus(ctx, status, changed)
}

func (f *Fs) reportCacheStatus(ctx context.Context, status func(maxFiles int) fs.CacheStatus, changed <-chan struct{}) {
	client, accepted := "", false
	for ctx.Err() == nil {
		select {
		case <-changed: // this report has it
		default:
		}
		current := status(cacheStatusFiles)
		if client == "" {
			host, _ := os.Hostname()
			client = cacheStatusClient(host, current.Dir)
		}
		code := f.sendCacheStatus(ctx, client, current)
		sent := time.Now()
		pause, wake := cacheStatusIdle, changed
		if current.WaitingFiles > 0 {
			pause = cacheStatusWaiting
		}
		refused := false
		switch code {
		case http.StatusNotFound, http.StatusMethodNotAllowed:
			// A proxy gives these too while TelDrive restarts.
			refused = !accepted
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestEntityTooLarge:
			refused = true
		}
		if refused {
			fs.Debugf(f, "TelDrive takes no report of the VFS cache (HTTP %d), next try in %v", code, cacheStatusRefused)
			pause = cacheStatusRefused
		}
		if code >= 200 && code <= 299 {
			accepted = true
		} else {
			wake = nil
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-wake:
			waitSSE(ctx, time.Until(sent.Add(cacheStatusChanged)))
		}
		timer.Stop()
	}
}

// cacheStatusClient returns the ID of the cache in dir. It is the same after a
// restart, so that the new report replaces the old one. Without the name of the
// host another computer can have the same dir, so then it is a random one.
func cacheStatusClient(host, dir string) string {
	id := sha256.Sum256([]byte(host + "\x00" + dir))
	if host == "" {
		_, _ = rand.Read(id[:]) // never fails
	}
	return hex.EncodeToString(id[:16])
}

// cutHeld cuts a reason, which can have the whole answer of a server in it: with
// one that is too long the server refuses the report.
func cutHeld(reason string) string {
	if r := []rune(reason); len(r) > cacheStatusHeld {
		return string(r[:cacheStatusHeld]) + "…"
	}
	return reason
}

// sendCacheStatus returns the HTTP status of the answer, or 0 without one.
//
// It uses neither the pacers nor the connections of the other requests, so it can
// not hold them up.
func (f *Fs) sendCacheStatus(ctx context.Context, client string, status fs.CacheStatus) int {
	ctx, cancel := context.WithTimeout(ctx, cacheStatusLimit)
	defer cancel()
	host, _ := os.Hostname()
	report := api.CacheStatus{
		Program:         "rclone " + fs.Version,
		Host:            host,
		CacheTotalBytes: status.TotalBytes,
		CacheFreeBytes:  status.FreeBytes,
		CacheUsedBytes:  status.UsedBytes,
		WaitingFiles:    status.WaitingFiles,
		WaitingBytes:    status.WaitingBytes,
		Files:           make([]api.WaitingFile, 0, len(status.Files)),
	}
	for _, file := range status.Files {
		report.Files = append(report.Files, api.WaitingFile{
			Path:         f.opt.Enc.FromStandardPath(path.Join(f.root, file.Remote)),
			Size:         file.Size,
			DueInSeconds: int64(max(file.DueIn, 0)),
			Tries:        file.Tries,
			Uploading:    file.Uploading,
			Held:         cutHeld(file.Held),
		})
	}
	body, err := json.Marshal(report)
	for err == nil && len(body) > cacheStatusBytes && len(report.Files) > 0 {
		report.Files = report.Files[:len(report.Files)/2]
		body, err = json.Marshal(report)
	}
	if err != nil {
		return 0
	}
	resp, err := f.sseSrv.Call(ctx, &rest.Opts{
		Method:       http.MethodPut,
		Path:         "/api/v1/clients/" + client + "/status",
		ContentType:  "application/json",
		Body:         bytes.NewReader(body),
		IgnoreStatus: true,
		NoRedirect:   true,
		Close:        true, // the server may drop an idle connection just as the next report starts
	})
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

var _ fs.CacheStatusReporter = (*Fs)(nil)
