// SPDX-License-Identifier: Apache-2.0

/// The wait before a retry: exponential in the number of consecutive failures,
/// capped, with jitter so followers do not reconnect together.
struct Backoff {
    private(set) var failures = 0

    private let initial: Duration
    private let maximum: Duration

    init(initial: Duration, max: Duration) {
        self.initial = initial
        self.maximum = max
    }

    /// The wait before the next attempt: `initial` doubled per consecutive
    /// failure, capped at `max`, then scaled by a random 0.8...1.2.
    mutating func next() -> Duration {
        failures += 1
        let cap = max(0, Self.nanoseconds(maximum))
        let step = max(0, Self.nanoseconds(initial))
        let doublings = min(failures - 1, 16)
        let base: Int64
        if step == 0 || cap == 0 {
            base = 0
        } else if step > (cap >> doublings) {
            base = cap
        } else {
            base = min(step << doublings, cap)
        }
        let perMille = Int64.random(in: 800...1200)
        let scaled =
            base > Int64.max / 1200
            ? Int64(Double(base) * Double(perMille) / 1000)
            : base * perMille / 1000
        return .nanoseconds(scaled)
    }

    mutating func reset() {
        failures = 0
    }

    private static func nanoseconds(_ duration: Duration) -> Int64 {
        let (seconds, attoseconds) = duration.components
        if seconds > Int64.max / 1_000_000_000 { return Int64.max }
        if seconds < Int64.min / 1_000_000_000 { return Int64.min }
        return seconds * 1_000_000_000 + attoseconds / 1_000_000_000
    }
}
