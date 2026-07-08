package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	lfsb "github.com/stephen/litefs-backup"
)

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:          "lfsb",
	Short:        "litefs-backup administration cli",
	Long:         `lfsb is a cli for administrating a lfsb-server instance.`,
	SilenceUsage: true,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		// B5: cobra's built-in completion/help machinery (`completion`,
		// `help`, and the hidden `__complete`/`__completeNoDesc` dynamic
		// completion commands) must work without --cluster/--endpoint —
		// they never talk to the server.
		if isCompletionOrHelpCmd(cmd) {
			return nil
		}

		cluster, _ := cmd.Flags().GetString("cluster")
		if cluster == "" {
			return fmt.Errorf("cluster must be specified")
		}
		// B8: validate the cluster name locally so a typo (e.g. a stray
		// space) fails fast with a clear message instead of reaching the
		// server and coming back as a confusing 401.
		if err := lfsb.ValidateClusterName(cluster); err != nil {
			return err
		}

		// B4: an unset --endpoint/LFSB_ENDPOINT previously fell back
		// silently to client.DefaultURL, a decommissioned third-party
		// host, shipping cluster auth headers (and, on export, database
		// bytes) to it. Require an explicit endpoint instead.
		if endpoint, _ := cmd.Flags().GetString("endpoint"); endpoint == "" {
			return fmt.Errorf("endpoint must be specified (--endpoint or LFSB_ENDPOINT)")
		}
		return nil
	},
}

// isCompletionOrHelpCmd reports whether cmd (or one of its ancestors) is
// cobra's built-in completion or help machinery, which must run without
// --cluster/--endpoint since it never contacts the server.
func isCompletionOrHelpCmd(cmd *cobra.Command) bool {
	for c := cmd; c != nil; c = c.Parent() {
		switch c.Name() {
		case "completion", "help", cobra.ShellCompRequestCmd, cobra.ShellCompNoDescRequestCmd:
			return true
		}
	}
	return false
}

// Execute adds all child commands to the root command and sets flags appropriately.
// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() {
	err := rootCmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

func init() {
	rootCmd.PersistentFlags().StringP("cluster", "c", os.Getenv("LFSB_CLUSTER"), "lfsb cluster name")
	rootCmd.PersistentFlags().StringP("endpoint", "e", os.Getenv("LFSB_ENDPOINT"), "lfsb endpoint")
	rootCmd.PersistentFlags().StringP("token", "t", os.Getenv("LFSB_TOKEN"), "lfsb auth token (if the server sets LFSB_AUTH_TOKEN)")
}
