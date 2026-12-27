// swift-tools-version:6.0
import PackageDescription

// The Swift SDK in sdk/swift. The manifest is at the root of the repository because SwiftPM
// fetches a git dependency only from there.

let package = Package(
    name: "RafikiSDK",
    platforms: [.iOS(.v18), .macOS(.v15)],
    products: [.library(name: "RafikiSDK", targets: ["RafikiSDK"])],
    dependencies: [
        .package(url: "https://github.com/connectrpc/connect-swift.git", exact: "1.2.3"),
        .package(url: "https://github.com/apple/swift-protobuf.git", exact: "1.44.0"),
    ],
    targets: [
        .target(
            name: "RafikiSDK",
            dependencies: [
                .product(name: "Connect", package: "connect-swift"),
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            path: "sdk/swift/Sources/RafikiSDK"
        ),
        .testTarget(
            name: "RafikiSDKTests", dependencies: ["RafikiSDK"],
            path: "sdk/swift/Tests/RafikiSDKTests"),
    ]
)
