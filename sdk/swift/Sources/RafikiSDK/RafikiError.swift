// SPDX-License-Identifier: Apache-2.0

import Connect
import Foundation

/// Why a call to the daemon failed.
public struct RafikiError: Error, Sendable, Equatable, LocalizedError {
    public enum Kind: Sendable, Equatable {
        /// The daemon speaks another protocol epoch. `daemon` is nil when it
        /// sent none, which means it is older than the epoch header.
        case epochMismatch(daemon: Int?)
        /// The daemon speaks an API level below this client's minimum.
        /// `daemon` is its level, the base level when it sent no header.
        case apiLevelTooOld(daemon: Int)
        /// The token is missing, unknown or expired.
        case unauthenticated
        /// The daemon cannot be reached or is restarting. The only kind worth
        /// retrying.
        case unavailable
        /// A stream was quiet for its whole idle window. Not a failure:
        /// re-open it.
        case idle
        /// The server address is not one this client will use.
        case invalidURL
        /// Everything else, by Connect code.
        case other(Code)
    }

    public let kind: Kind
    public let message: String
    /// The daemon's machine-readable reason, such as `question_stale`.
    public let reason: String?

    public init(_ kind: Kind, message: String, reason: String? = nil) {
        self.kind = kind
        self.message = message
        self.reason = reason
    }

    public var errorDescription: String? { message }

    init(_ error: ConnectError) {
        let details: [Google_Rpc_ErrorInfo] = error.unpackedDetails()
        let reason = details.first?.reason
        let kind: Kind
        if let mismatch = error.exception as? EpochMismatch {
            kind = .epochMismatch(daemon: mismatch.daemon)
        } else if let old = error.exception as? APILevelMismatch {
            kind = .apiLevelTooOld(daemon: old.daemon)
        } else {
            switch error.code {
            case .unauthenticated: kind = .unauthenticated
            case .unavailable: kind = .unavailable
            default: kind = .other(error.code)
            }
        }
        self.init(kind, message: error.message ?? "\(error.code)", reason: reason)
    }
}
