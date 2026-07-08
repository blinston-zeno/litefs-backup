package cmd

import (
	"fmt"

	"github.com/stephen/litefs-backup/cmd/lfsb/cmd/client"
)

func Client() *client.Client {
	client := client.NewClient()
	if url, _ := rootCmd.Flags().GetString("endpoint"); url != "" {
		client.URL = url
	}

	cluster, _ := rootCmd.Flags().GetString("cluster")
	token, _ := rootCmd.Flags().GetString("token")
	if token != "" {
		client.Token = fmt.Sprintf("cluster %s %s", cluster, token)
	} else {
		client.Token = fmt.Sprintf("cluster %s", cluster)
	}

	return client
}
