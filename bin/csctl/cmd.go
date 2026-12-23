package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/shunfei/cronsun"
	subcmd "github.com/shunfei/cronsun/bin/csctl/cmd"
	"github.com/shunfei/cronsun/storage/sqlstore"
)

var confFile string

var rootCmd = &cobra.Command{
	Use:   "csctl",
	Short: "cronsun command tools for data manage",
	PersistentPreRun: func(cmd *cobra.Command, args []string) {
		// node 命令通过控制面 API 下发指令，无需本地连接数据库。
		if cmd.Name() == "node" {
			if err := cronsun.InitConfig(confFile, false); err != nil {
				fmt.Println(err)
				os.Exit(1)
			}
			return
		}
		if err := sqlstore.Init(confFile, false); err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
	},
	Run: func(cmd *cobra.Command, args []string) {},
}

func init() {
	rootCmd.PersistentFlags().StringVarP(&confFile, "conf", "c", "conf/files/base.json", "base.json file path.")
	rootCmd.AddCommand(subcmd.BackupCmd, subcmd.RestoreCmd, subcmd.UpgradeCmd, subcmd.NodeCmd, subcmd.ImportCmd, subcmd.LsCmd, subcmd.MigrateCmd)
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}
