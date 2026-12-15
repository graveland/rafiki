// SPDX-License-Identifier: Apache-2.0

//go:build !darwin && !linux

package launchevidence

import "errors"

var errUnavailable = errors.New("native launch recovery identity unavailable on this OS")

func BootID() (string, error)           { return "", errUnavailable }
func process(int) (uint64, bool, error) { return 0, false, errUnavailable }
