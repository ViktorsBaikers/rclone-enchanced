package vfscache

import (
	"flag"
	"fmt"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var lockOrderTime = flag.Duration("lock-order-time", 2*time.Second, "how long TestCleanDuringRename runs")

// The cleaner sorts the items, and a rename over another file holds the locks of
// both. That must not make them wait for each other.
func TestCleanDuringRename(t *testing.T) {
	for name, clean := range map[string]func(c *Cache){
		"purgeOverQuota": (*Cache).purgeOverQuota,
		"purgeClean":     func(c *Cache) { c.updateUsed(); c.purgeClean() },
	} {
		t.Run(name, func(t *testing.T) {
			c := newBusyItemCache(t)
			c.opt.HandleCaching = fs.Duration(time.Hour) // the cleaner looks at such items, but leaves them
			add := func(name string) {
				item, _ := c.get(name)
				require.NoError(t, item.Open(nil))
				_, err := item.WriteAt([]byte("contents"), 0)
				require.NoError(t, err)
				item.mu.Lock()
				item.info.Dirty = false
				item.mu.Unlock()
				require.NoError(t, item.Close(nil))
			}
			names := make([]string, 8)
			for i := range names {
				names[i] = fmt.Sprintf("file%d", i)
				add(names[i])
			}
			end := time.Now().Add(*lockOrderTime)
			done := make(chan struct{}, 3)
			run := func(f func(i int)) {
				for i := 0; time.Now().Before(end); i++ {
					f(i)
				}
				done <- struct{}{}
			}
			for range 2 {
				go run(func(int) { clean(c) })
			}
			go run(func(i int) {
				from, to := names[i%len(names)], names[(i+1)%len(names)]
				assert.NoError(t, c.Rename(from, to, nil))
				add(from)
			})
			for range 3 {
				select {
				case <-done:
				case <-time.After(*lockOrderTime + 20*time.Second):
					panic("the cleaner and a rename wait for each other") // so would the cleanup
				}
			}
		})
	}
}
