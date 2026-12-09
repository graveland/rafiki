package main

import (
	"context"
	"encoding/json"
	"slices"

	"go.graveland.dev/rafiki/pkg/protocol"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
)

// buildSendFrame runs spec.Steps through runner as callerID and returns the
// frame with the rendered block appended. An agent wrapper makes it an
// attributed steer; without one it is an ordinary prompt.
func buildSendFrame(ctx context.Context, runner connectapi.SendStepRunner, callerID string, spec tools.SendSpec, agent func(string) (string, error)) (json.RawMessage, tools.SendResult, error) {
	message := spec.Message
	var result tools.SendResult
	if len(spec.Steps) > 0 {
		rendered, summaries, err := runner.RunSendSteps(ctx, callerID, spec.ChildID, spec.Steps)
		if err != nil {
			return nil, tools.SendResult{}, err
		}
		if message == "" {
			message = rendered
		} else {
			message += "\n\n" + rendered
		}
		result.Steps = summaries
	}
	kind := "prompt"
	if agent != nil {
		var err error
		message, err = agent(message)
		if err != nil {
			return nil, tools.SendResult{}, err
		}
		kind = "steer"
	}
	frame, err := json.Marshal(map[string]string{"type": kind, "message": message})
	if err != nil {
		return nil, tools.SendResult{}, err
	}
	return frame, result, nil
}

// defaultSendSites binds an omitted site to the caller's default without
// rewriting the request's steps.
func defaultSendSites(steps []protocol.SendStep, site protocol.StepSite) []protocol.SendStep {
	steps = slices.Clone(steps)
	for i := range steps {
		if steps[i].Where == "" {
			steps[i].Where = site
		}
	}
	return steps
}
