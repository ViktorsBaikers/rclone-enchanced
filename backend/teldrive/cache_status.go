package teldrive

import (
	"bytes"
	"context"
	"crypto/rand"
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

// Limits of the server for one report.
const (
	cacheStatusFiles = 500
	cacheStatusBytes = 1 << 20
)

// cacheStatusTimes are the pauses after a report, and how long one can take.
type cacheStatusTimes struct {
	waiting time.Duration // while files wait
	idle    time.Duration
	changed time.Duration // at least, after a change of the queue
	refused time.Duration // by a server that does not know reports
	limit   time.Duration
}

var defaultCacheStatusTimes = cacheStatusTimes{
	waiting: 15 * time.Second,
	idle:    time.Minute,
	changed: 5 * time.Second,
	refused: time.Hour,
	limit:   10 * time.Second,
}

// ReportCacheStatus tells the server what waits in the VFS cache, for its page.
func (f *Fs) ReportCacheStatus(ctx context.Context, status func(maxFiles int) fs.CacheStatus, changed <-chan struct{}) {
	go f.reportCacheStatus(ctx, status, changed, defaultCacheStatusTimes)
}

func (f *Fs) reportCacheStatus(ctx context.Context, status func(maxFiles int) fs.CacheStatus, changed <-chan struct{}, times cacheStatusTimes) {
	id := make([]byte, 16)
	_, _ = rand.Read(id) // never fails
	client := hex.EncodeToString(id)
	for ctx.Err() == nil {
		select {
		case <-changed: // this report has it
		default:
		}
		current := status(cacheStatusFiles)
		code := f.sendCacheStatus(ctx, client, current, times.limit)
		sent := time.Now()
		pause, wake := times.idle, changed
		if current.WaitingFiles > 0 {
			pause = times.waiting
		}
		switch code {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
			http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge:
			fs.Debugf(f, "TelDrive takes no report of the VFS cache (HTTP %d), next try in %v", code, times.refused)
			pause, wake = times.refused, nil
		default:
			if code < 200 || code > 299 {
				wake = nil
			}
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-wake:
			waitSSE(ctx, time.Until(sent.Add(times.changed)))
		}
		timer.Stop()
	}
}

// sendCacheStatus returns the HTTP status of the answer, or 0 without one.
//
// It uses neither the pacers nor the connections of the other requests, so it can
// not hold them up.
func (f *Fs) sendCacheStatus(ctx context.Context, client string, status fs.CacheStatus, limit time.Duration) int {
	ctx, cancel := context.WithTimeout(ctx, limit)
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
			Held:         file.Held,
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
