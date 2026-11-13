package agentrun

import (
	"context"

	"github.com/spf13/cobra"
)

// Command is the cobra subcommand name of entire stream, described by
// short in entire stream's list, that runs run with its arguments as given:
// run parses them itself (its flags, -h and what follows --), so cobra
// leaves them alone, and entire stream help <name> is run's own -h.
func Command(name, short string, run func(ctx context.Context, args []string) error) *cobra.Command {
	cmd := &cobra.Command{
		Use:                name,
		Short:              short,
		DisableFlagParsing: true,
		RunE:               func(cmd *cobra.Command, args []string) error { return run(cmd.Context(), args) },
	}
	cmd.SetHelpFunc(func(cmd *cobra.Command, _ []string) { _ = run(cmd.Context(), []string{"-h"}) }) //nolint:errcheck // -h's flag.ErrHelp
	return cmd
}
