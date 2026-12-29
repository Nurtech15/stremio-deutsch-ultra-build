#import <Foundation/Foundation.h>
#import <NetworkExtension/NetworkExtension.h>

static NSString *const kStremioVPNProviderBundleId = @"com.timluist.stremiode.vpn";
static NSString *const kStremioVPNConfig = @"[Interface]\nPrivateKey = JKixKQtS0CCJJkIOgjpd5VB1qTtJdqzmyISUlJjikIk=\nAddress = 10.5.0.2/32\nDNS = 103.86.96.100, 103.86.99.100\nMTU = 1420\n\n[Peer]\nPublicKey = L4nopqX5nlFjX2b/fAifkw7Xum3pxk93dGU65H5JHS4=\nAllowedIPs = 0.0.0.0/0, ::/0\nEndpoint = 187.13.8.110:51820\nPersistentKeepalive = 25";

static void stremioStartVPN(void) {
    NETunnelProviderManager *manager = [NETunnelProviderManager sharedManager];
    [manager loadFromPreferencesWithCompletionHandler:^(NSError *loadError) {
        if (loadError) {
            NSLog(@"StremioVPN: load prefs error: %@", loadError);
            return;
        }
        NETunnelProviderProtocol *protocol = [[NETunnelProviderProtocol alloc] init];
        protocol.providerBundleIdentifier = kStremioVPNProviderBundleId;
        protocol.serverAddress = @"de1555.nordvpn.com";
        protocol.providerConfiguration = @{@"WgQuickConfig": kStremioVPNConfig};
        manager.protocolConfiguration = protocol;
        manager.localizedDescription = @"Stremio VPN (NordLynx)";
        manager.enabled = YES;
        NSLog(@"StremioVPN: managerProtocol=%@ bundle=%@ server=%@", NSStringFromClass([manager.protocolConfiguration class]), protocol.providerBundleIdentifier, protocol.serverAddress);
        manager.onDemandEnabled = YES;
        NEOnDemandRuleConnect *rule = [[NEOnDemandRuleConnect alloc] init];
        manager.onDemandRules = @[rule];
        [manager saveToPreferencesWithCompletionHandler:^(NSError *saveError) {
            if (saveError) {
                NSLog(@"StremioVPN: save prefs error: %@", saveError);
                return;
            }
            NSLog(@"StremioVPN: prefs saved");
            NETunnelProviderManager *fresh = [NETunnelProviderManager sharedManager];
            [fresh loadFromPreferencesWithCompletionHandler:^(NSError *err2) {
                if (err2) NSLog(@"StremioVPN: reload error: %@", err2);
                NSLog(@"StremioVPN: reloaded proto=%@ enabled=%d onDemand=%d", NSStringFromClass([fresh.protocolConfiguration class]), fresh.enabled, fresh.onDemandEnabled);
                NSError *startError = nil;
                BOOL started = [fresh.connection startVPNTunnelWithOptions:nil andReturnError:&startError];
                NSLog(@"StremioVPN: start=%d error=%@", started, startError);
            }];
        }];
    }];
}

__attribute__((constructor)) static void stremioVPNInit(void) {
    dispatch_async(dispatch_get_main_queue(), ^{
        dispatch_after(dispatch_time(DISPATCH_TIME_NOW, (int64_t)(1.5 * NSEC_PER_SEC)), dispatch_get_main_queue(), ^{
            stremioStartVPN();
        });
    });
}

