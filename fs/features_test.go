package fs_test

import (
	"context"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFeaturesMaskRestrictions checks flags which restrict what can be
// done are kept if either Fs sets them.
func TestFeaturesMaskRestrictions(t *testing.T) {
	ctx := context.Background()
	for _, flag := range []struct {
		name string
		get  func(*fs.Features) *bool
	}{
		{"NoMultiThreading", func(ft *fs.Features) *bool { return &ft.NoMultiThreading }},
		{"SlowModTime", func(ft *fs.Features) *bool { return &ft.SlowModTime }},
	} {
		for _, test := range []struct {
			wrapper, wrapped, want bool
		}{
			{false, false, false},
			{false, true, true},
			{true, false, true},
			{true, true, true},
		} {
			f, err := mockfs.NewFs(ctx, "test", "root", nil)
			require.NoError(t, err)
			*flag.get(f.Features()) = test.wrapped
			ft := &fs.Features{}
			*flag.get(ft) = test.wrapper
			ft.Mask(ctx, f)
			assert.Equal(t, test.want, *flag.get(ft), "%s wrapper=%v wrapped=%v", flag.name, test.wrapper, test.wrapped)
		}
	}
}

type statusFs struct{ fs.Fs }

func (statusFs) ReportCacheStatus(context.Context, func(int) fs.CacheStatus, <-chan struct{}) {}

// TestReportCacheStatusOfWrapper checks that only a wrapper with its own method
// reports.
func TestReportCacheStatusOfWrapper(t *testing.T) {
	ctx := context.Background()
	plain, err := mockfs.NewFs(ctx, "test", "root", nil)
	require.NoError(t, err)
	reports := (&fs.Features{}).Fill(ctx, statusFs{plain})
	require.NotNil(t, reports.ReportCacheStatus)
	assert.Nil(t, reports.Wrap(plain).ReportCacheStatus)
	assert.NotNil(t, reports.Wrap(statusFs{plain}).ReportCacheStatus)
	assert.Nil(t, (&fs.Features{}).Wrap(statusFs{plain}).ReportCacheStatus)
	assert.Nil(t, reports.Mask(ctx, plain).ReportCacheStatus)
	reports = (&fs.Features{}).Fill(ctx, statusFs{plain})
	assert.Nil(t, reports.Disable("ReportCacheStatus").ReportCacheStatus)
}
