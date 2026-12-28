import Foundation
import NetworkExtension
import WireGuardKit

final class PacketTunnelProvider: NEPacketTunnelProvider {
    private lazy var adapter: WireGuardAdapter = {
        WireGuardAdapter(with: self) { _, message in
            NSLog("StremioVPN: %@", message)
        }
    }()

    override func startTunnel(options: [String: NSObject]?, completionHandler: @escaping (Error?) -> Void) {
        guard let proto = protocolConfiguration as? NETunnelProviderProtocol,
              let wgQuickConfig = proto.providerConfiguration?["WgQuickConfig"] as? String,
              let tunnelConfiguration = try? TunnelConfiguration(fromWgQuickConfig: wgQuickConfig) else {
            NSLog("StremioVPN: invalid WgQuickConfig")
            completionHandler(NSError(domain: "StremioVPN", code: 1, userInfo: [NSLocalizedDescriptionKey: "Invalid WireGuard configuration"]))
            return
        }
        adapter.start(tunnelConfiguration: tunnelConfiguration) { error in
            if let error = error {
                NSLog("StremioVPN: start failed: %@", error.localizedDescription)
            } else {
                NSLog("StremioVPN: tunnel started")
            }
            completionHandler(error)
        }
    }

    override func stopTunnel(with reason: NEProviderStopReason, completionHandler: @escaping () -> Void) {
        adapter.stop { _ in completionHandler() }
    }
}
