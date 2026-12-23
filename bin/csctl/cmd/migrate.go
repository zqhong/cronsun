package cmd

import (
	"github.com/spf13/cobra"
)

// MigrateCmd 显式触发数据库 schema 迁移。
// 实际迁移由 rootCmd 的 PersistentPreRun（cronsun.Init）完成，这里仅作为运维入口保留。
var MigrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "run database schema migration",
	Run:   func(cmd *cobra.Command, args []string) {},
}
