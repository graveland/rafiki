// SPDX-License-Identifier: Apache-2.0

/// The rafiki wire protocol this package speaks. `epoch` is the same fact as
/// `Epoch` in `pkg/protocol/epoch.go`; a test compares them.
public enum RafikiProtocol {
    public static let epoch = 8
    public static let header = "Rafiki-Protocol"
}
