// SPDX-License-Identifier: Apache-2.0

package llm_test

import (
	"context"

	"go.graveland.dev/rafiki/pkg/llm"
)

// Check the exact prior method type, including the optional SendOptions.
var _ interface {
	Compact(context.Context, string, ...llm.SendOption) (bool, error)
} = (*llm.Conversation)(nil)
