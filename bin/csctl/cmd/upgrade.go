package cmd

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/shunfei/cronsun"
)

var prever string

func init() {
	UpgradeCmd.Flags().StringVarP(&prever, "prever", "p", "", "previous version of cronsun you are used")
}

var UpgradeCmd = &cobra.Command{
	Use:   "upgrade",
	Short: "upgrade will upgrade data to the current version(" + cronsun.VersionNumber + ")",
	Run: func(cmd *cobra.Command, args []string) {
		ea := NewExitAction()

		prever = strings.TrimPrefix(strings.TrimSpace(prever), "v")
		if _, ok := parseVersion(prever); !ok {
			ea.Exitf("invalid version number")
		}

		nodesByID := getIPMapper(ea, prever)
		if versionLess(prever, "0.3.0") {
			fmt.Println("upgrading data to version 0.3.0")
			upgradeTo030(ea, nodesByID)
		}

		if versionLess(prever, "0.3.1") {
			fmt.Println("upgrading data to version 0.3.1")
			upgradeTo031(nodesByID)
		}
	},
}

func parseVersion(v string) ([]int, bool) {
	v = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(v), "v"))
	if v == "" {
		return nil, false
	}
	parts := strings.Split(v, ".")
	nums := make([]int, len(parts))
	for i, part := range parts {
		if part == "" {
			return nil, false
		}
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 {
			return nil, false
		}
		nums[i] = n
	}
	return nums, true
}

func versionLess(a, b string) bool {
	va, okA := parseVersion(a)
	vb, okB := parseVersion(b)
	if !okA || !okB {
		return a < b
	}
	for i := range max(len(va), len(vb)) {
		var x, y int
		if i < len(va) {
			x = va[i]
		}
		if i < len(vb) {
			y = vb[i]
		}
		if x != y {
			return x < y
		}
	}
	return false
}

func getIPMapper(ea *ExitAction, prever string) map[string]*cronsun.Node {
	nodes, err := cronsun.GetNodes()
	if err != nil {
		ea.Exitf("failed to fetch nodes: %s", err.Error())
	}

	ipMapper := make(map[string]*cronsun.Node, len(nodes))
	for _, n := range nodes {
		n.IP = strings.TrimSpace(n.IP)
		if n.IP == "" || n.ID == "" {
			continue
		}

		if versionLess(prever, "0.3.0") {
			n.RmOldInfo()
		}
		ipMapper[n.IP] = n
	}

	return ipMapper
}

func defaultUpgradeRepo(ea *ExitAction) *cronsun.Repository {
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Jobs == nil || repo.Groups == nil || repo.JobLogs == nil {
		ea.Exitf("upgrade failed: %s", cronsun.ErrNotInitialized.Error())
	}
	return repo
}

// upgradeTo030 can be run many times
func upgradeTo030(ea *ExitAction, nodesByID map[string]*cronsun.Node) {
	repo := defaultUpgradeRepo(ea)
	ctx := context.Background()

	replaceIDs := func(list []string) {
		for i := range list {
			if node, ok := nodesByID[list[i]]; ok {
				list[i] = node.ID
			}
		}
	}

	// update job data
	jobs, err := repo.Jobs.List(ctx, "")
	ea.ExitOnErr(err)

	total := len(jobs)
	upgraded := 0
	for _, job := range jobs {
		for _, rule := range job.Rules {
			replaceIDs(rule.ExcludeNodeIDs)
			replaceIDs(rule.NodeIDs)
		}

		if err := repo.Jobs.Put(ctx, job); err != nil {
			fmt.Printf("[Warn] failed to restore job(%s/%s) data: %s\n", job.Group, job.ID, err.Error())
			continue
		}
		upgraded++
	}
	fmt.Printf("%d of %d jobs has been upgraded.\n", upgraded, total)

	// migrate node group data
	nodeGroups, err := cronsun.GetNodeGroups()
	ea.ExitOnErr(err)

	total = len(nodeGroups)
	upgraded = 0
	for _, group := range nodeGroups {
		replaceIDs(group.NodeIDs)
		if err := repo.Groups.Put(ctx, group); err != nil {
			fmt.Printf("[Warn] failed to restore node group(id: %s, name: %s) data: %s\n", group.ID, group.Name, err.Error())
			continue
		}
		upgraded++
	}
	fmt.Printf("%d of %d node group has been upgraded.\n", upgraded, total)

	// upgrade logs
	for ip, node := range nodesByID {
		err = repo.JobLogs.UpdateNodeRefs(ctx, cronsun.LogNodeRefUpdate{
			OldNodeID: ip,
			NewNodeID: node.ID,
			Hostname:  node.Hostname,
		})
		if err != nil {
			fmt.Println("failed to upgrade job logs: ", err.Error())
		}
	}
}

// upgradeTo031 can be run many times
func upgradeTo031(nodesByID map[string]*cronsun.Node) {
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.JobLogs == nil {
		fmt.Println("failed to upgrade job logs: ", cronsun.ErrNotInitialized.Error())
		return
	}
	ctx := context.Background()
	for _, node := range nodesByID {
		if err := repo.JobLogs.UpdateNodeRefs(ctx, cronsun.LogNodeRefUpdate{
			OldNodeID: node.ID,
			IP:        node.IP,
		}); err != nil {
			fmt.Println("failed to upgrade job logs: ", err.Error())
		}
	}
}
