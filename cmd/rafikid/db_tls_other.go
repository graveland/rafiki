// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package main

import "os"

func openPGTLSService(string) (*os.File, error) {
	return nil, errPGTLSRequiresLinux
}
