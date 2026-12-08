// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/clientstate"
	"go.graveland.dev/rafiki/pkg/costfmt"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func newBudgetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "budget",
		Short: "Change a child's budget and live-agent cap with operator authority",
	}
	cmd.AddCommand(newBudgetSetCmd())
	return cmd
}

func newBudgetSetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "set <id|name> [amount]",
		Short: "Set a child's max-cost cap and live-agent cap",
		Long: "Sets a child's max-cost cap and live-agent cap with OPERATOR\n" +
			"authority: unlike the agent-facing agent_set_budget tool, this may\n" +
			"target any child at any depth (not just a direct child of the\n" +
			"caller) and is never checked against a parent's remaining budget.\n\n" +
			"amount is in your configured display currency (see `rafiki config`).\n" +
			"Pass 0 or --unlimited to remove the cost cap entirely.\n\n" +
			"--max-children caps how many live descendants the child may have;\n" +
			"0 means it may not spawn. A field you omit is left unchanged.\n" +
			"Lowering the cap kills nothing: it refuses the child's next spawn.",
		Args: cobra.RangeArgs(1, 2),
		RunE: runBudgetSet,
	}
	cmd.Flags().Bool("unlimited", false, "clear the cost cap (equivalent to passing 0)")
	cmd.Flags().Int("max-children", 0, "set the child's live-descendant cap; 0 stops it spawning")
	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return completeChildren(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
		}
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

func runBudgetSet(cmd *cobra.Command, args []string) error {
	unlimited, _ := cmd.Flags().GetBool("unlimited")
	childrenChanged := cmd.Flags().Changed("max-children")
	maxChildren, _ := cmd.Flags().GetInt("max-children")

	hasAmount := len(args) == 2
	if unlimited && hasAmount {
		return fmt.Errorf("--unlimited and an amount are exclusive")
	}
	if !hasAmount && !unlimited && !childrenChanged {
		return fmt.Errorf("pass an amount, --unlimited or --max-children")
	}
	if childrenChanged && maxChildren < 0 {
		return fmt.Errorf("--max-children cannot be negative")
	}
	// Narrowing an int above MaxInt32 would wrap: 0 for 4294967296 (a valid
	// "may not spawn") and a negative value for 2147483648. Refuse it here,
	// before the round trip, naming the column's bound.
	if childrenChanged && maxChildren > math.MaxInt32 {
		return fmt.Errorf("--max-children cannot exceed %d", math.MaxInt32)
	}

	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	client := ep.control()
	ctx := cmdCtx(cmd)

	childID, err := resolveChildConnect(ctx, ep, client, args[0])
	if err != nil {
		return err
	}

	req := &rafikiv1.SetBudgetRequest{ChildId: childID}
	if unlimited {
		zero := float64(0)
		req.MaxCost = &zero
	} else if hasAmount {
		raw := strings.TrimSpace(args[1])
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return fmt.Errorf("amount %q is not a number", raw)
		}
		if v < 0 {
			return fmt.Errorf("amount cannot be negative; pass 0 or --unlimited to clear the cap")
		}
		usd := costfmt.ToUSD(v, clientstate.LoadScoped(clientstate.Scope{}).Currency)
		req.MaxCost = &usd
	}
	if childrenChanged {
		cap := int32(maxChildren)
		req.MaxChildren = &cap
	}

	resp, err := client.SetBudget(ctx, connect.NewRequest(req))
	if err != nil {
		return diagnoseConnectError(err, ep.describe)
	}

	currency := clientstate.LoadScoped(clientstate.Scope{}).Currency
	if resp.Msg.MaxCost != nil {
		if resp.Msg.GetMaxCost() == 0 {
			fmt.Printf("%s: budget cleared (unlimited)\n", childID)
		} else {
			fmt.Printf("%s: budget set to %s\n", childID, costfmt.Format(resp.Msg.GetMaxCost(), currency))
		}
	}
	if resp.Msg.MaxChildren != nil {
		if resp.Msg.GetMaxChildren() == 0 {
			fmt.Printf("%s: live-agent cap set to 0 (it may not spawn)\n", childID)
		} else {
			fmt.Printf("%s: live-agent cap set to %d\n", childID, resp.Msg.GetMaxChildren())
		}
	}
	return nil
}
