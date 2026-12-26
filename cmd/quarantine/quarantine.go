// Package quarantine provides the quarantine command.
package quarantine

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/spf13/cobra"
)

var (
	cacheRoot   string
	target      string
	publication string
)

func init() {
	commandDefinition.Flags().StringVar(&cacheRoot, "cache-root", "", "Dedicated VFS cache root to quarantine")
	commandDefinition.Flags().StringVar(&target, "target", "", "Quarantine target directory on the same filesystem")
	commandDefinition.Flags().StringVar(&publication, "publication", "", "Proven publication outcome: absent or committed")
	_ = commandDefinition.MarkFlagRequired("cache-root")
	_ = commandDefinition.MarkFlagRequired("target")
	_ = commandDefinition.MarkFlagRequired("publication")
	cmd.Root.AddCommand(commandDefinition)
}

var commandDefinition = &cobra.Command{
	Use:   "quarantine --cache-root DIR --target DIR --publication absent|committed",
	Short: "Preserve held offline VFS cache state without deleting it",
	Long: `Verifies that a dedicated VFS cache root is quiesced and that its held bytes
have a proven publication outcome, copies the held state plus a witness manifest
to the target directory, then renames the cache root to target/state.

The command never deletes data. The caller must stop the client using the cache
root first and pass the exact publication outcome proven by its durable journal.`,
	Args: cobra.NoArgs,
	RunE: func(_ *cobra.Command, _ []string) error {
		outcome := fs.GuardedPublicationOutcome(publication)
		if outcome != fs.GuardedPublicationAbsent && outcome != fs.GuardedPublicationCommitted {
			return fmt.Errorf("publication must be %q or %q", fs.GuardedPublicationAbsent, fs.GuardedPublicationCommitted)
		}
		result, err := vfscache.QuarantineHeldCache(vfscache.QuarantineRequest{
			CacheRoot: cacheRoot, Target: target, Publication: outcome,
		})
		if err != nil {
			return err
		}
		raw, err := json.MarshalIndent(result.Manifest, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(os.Stdout, "%s\n", raw)
		return err
	},
}
