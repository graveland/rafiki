// SPDX-License-Identifier: Apache-2.0

// Package demo is what a public demonstration server of rafiki needs besides an
// ordinary rafikid: a model provider that answers from a script, so that no
// language model is involved, and the sample agents a visitor finds.
//
// The daemon does not know about any of this. It has a provider with the address
// of [Provider], and the tool calls in the scripted answers do what they always do.
// That is also why this lives beside the daemon's code: a tool whose arguments
// change breaks the test that plays every scene (test/integration).
package demo

// Model is the scripted model as an agent names it, with the provider entry that
// cmd/rafiki-demo/README.md shows.
const Model = "demo/scripted"
