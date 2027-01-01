// SPDX-License-Identifier: Apache-2.0

package protocol

// LabelCloseProtection marks a child that close must not touch: Close refuses
// it and a sweep or a cascade skips it. Only SetLabels writes it, and a fork
// an operator makes carries it. It does not affect Kill or Resume.
const LabelCloseProtection = "rafiki/close-protection"

// CloseProtectionOn is the one value of LabelCloseProtection. An unprotected
// child has no such label.
const CloseProtectionOn = "1"

// CloseProtected reports whether labels protect their child from close.
func CloseProtected(labels map[string]string) bool {
	return labels[LabelCloseProtection] == CloseProtectionOn
}
