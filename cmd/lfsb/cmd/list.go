package cmd

import (
	"os"
	"sort"

	"github.com/spf13/cobra"
)

// listCmd represents the cluster command
var listCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"l"},
	Short:   "Get databases and positions for this cluster",
	RunE: func(cmd *cobra.Command, args []string) error {
		pos, err := Client().Pos(cmd.Context())
		if err != nil {
			return err
		}

		// B6: pos is a map, so iteration order is nondeterministic. Sort by
		// database name for stable, reproducible output.
		names := make([]string, 0, len(pos))
		for n := range pos {
			names = append(names, n)
		}
		sort.Strings(names)

		var rows [][]string
		for _, n := range names {
			p := pos[n]
			rows = append(rows, []string{n, p.TXID.String(), p.PostApplyChecksum.String()})
		}

		Table(os.Stdout, "", rows, "database", "txid", "checksum")

		return nil
	},
}

func init() {
	rootCmd.AddCommand(listCmd)
}
