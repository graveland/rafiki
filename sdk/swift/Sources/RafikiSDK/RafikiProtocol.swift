// SPDX-License-Identifier: Apache-2.0

/// The rafiki wire protocol this package speaks. `epoch` is the client-link
/// epoch and `apiLevel` the client API level; both are the same facts as
/// `pkg/protocol/epoch.go`, which a test compares.
public enum RafikiProtocol {
    /// The client-link epoch (`protocol.Epoch`). It is the last resort: an
    /// ordinary client API change raises `apiLevel` instead.
    public static let epoch = 8
    public static let header = "Rafiki-Protocol"
    /// The client API level this package speaks (`protocol.APILevel`).
    public static let apiLevel = 10
    public static let apiLevelHeader = "Rafiki-Api-Level"
    /// The oldest daemon API level this package works with
    /// (`protocol.MinDaemonLevel`).
    public static let minDaemonLevel = 8
    /// The level a daemon that sends no API level header speaks
    /// (`protocol.BaseAPILevel`).
    public static let baseAPILevel = 8
}
