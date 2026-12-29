#import <Foundation/Foundation.h>
#import <NetworkExtension/NetworkExtension.h>
#import <sys/socket.h>
#import <sys/ioctl.h>
#import <net/if.h>
#import <string.h>
#import <arpa/inet.h>
#include "WireGuardKitC.h"
#include "wireguard.h"

@interface PacketTunnelProvider : NEPacketTunnelProvider
@end

static NSString *StremioHexFromBase64(NSString *b64) {
    NSData *data = [[NSData alloc] initWithBase64EncodedString:b64 options:0];
    if (!data) return nil;
    const uint8_t *bytes = data.bytes;
    NSMutableString *hex = [NSMutableString stringWithCapacity:data.length * 2];
    for (NSUInteger i = 0; i < data.length; i++) [hex appendFormat:@"%02x", bytes[i]];
    return hex;
}

static NSArray<NSString *> *StremioSplitComma(NSString *value) {
    NSMutableArray *out = [NSMutableArray array];
    for (NSString *p in [value componentsSeparatedByString:@","]) {
        NSString *t = [p stringByTrimmingCharactersInSet:[NSCharacterSet whitespaceAndNewlineCharacterSet]];
        if (t.length) [out addObject:t];
    }
    return out;
}

static NSString *StremioMaskFromCIDR(NSInteger cidr) {
    uint32_t mask = cidr <= 0 ? 0 : (cidr >= 32 ? 0xFFFFFFFFu : (0xFFFFFFFFu << (32 - cidr)));
    struct in_addr a; a.s_addr = htonl(mask);
    char buf[INET_ADDRSTRLEN];
    return inet_ntop(AF_INET, &a, buf, sizeof(buf)) ? [NSString stringWithUTF8String:buf] : @"255.255.255.255";
}

static int32_t StremioFindTunnelFD(void) {
    struct ctl_info info;
    memset(&info, 0, sizeof(info));
    strlcpy(info.ctl_name, "com.apple.net.utun_control", sizeof(info.ctl_name));
    for (int fd = 0; fd <= 1024; fd++) {
        struct sockaddr_ctl addr;
        socklen_t len = sizeof(addr);
        memset(&addr, 0, sizeof(addr));
        if (getpeername(fd, (struct sockaddr *)&addr, &len) != 0 || addr.sc_family != AF_SYSTEM) continue;
        if (info.ctl_id == 0) {
            if (ioctl(fd, CTLIOCGINFO, &info) != 0) continue;
        }
        if (addr.sc_id == info.ctl_id) return fd;
    }
    return -1;
}

static NSString *StremioUAPIFromQuickConfig(NSString *quickConfig, NSArray<NSString *> **outAddresses, NSArray<NSString *> **outDNS, NSNumber **outMTU) {
    NSMutableDictionary *uapi = [NSMutableDictionary dictionary];
    NSMutableArray<NSString *> *allowed = [NSMutableArray array];
    NSMutableArray<NSString *> *addresses = [NSMutableArray array];
    NSMutableArray<NSString *> *dns = [NSMutableArray array];
    NSInteger mtu = 1420;
    BOOL inPeer = NO;
    NSCharacterSet *ws = [NSCharacterSet whitespaceAndNewlineCharacterSet];
    for (NSString *rawLine in [quickConfig componentsSeparatedByCharactersInSet:[NSCharacterSet newlineCharacterSet]]) {
        NSString *line = [[rawLine componentsSeparatedByString:@"#"] firstObject];
        line = [line stringByTrimmingCharactersInSet:ws];
        if (!line.length) continue;
        if ([line hasPrefix:@"["]) { inPeer = [[line lowercaseString] containsString:@"peer"]; continue; }
        NSRange eq = [line rangeOfString:@"="];
        if (eq.location == NSNotFound) continue;
        NSString *key = [[[line substringToIndex:eq.location] stringByTrimmingCharactersInSet:ws] lowercaseString];
        NSString *val = [[line substringFromIndex:eq.location + 1] stringByTrimmingCharactersInSet:ws];
        if (!inPeer) {
            if ([key isEqualToString:@"privatekey"]) uapi[@"private_key"] = StremioHexFromBase64(val) ?: @"";
            else if ([key isEqualToString:@"address"]) [addresses addObjectsFromArray:StremioSplitComma(val)];
            else if ([key isEqualToString:@"dns"]) [dns addObjectsFromArray:StremioSplitComma(val)];
            else if ([key isEqualToString:@"mtu"]) mtu = [val integerValue] ?: 1420;
            else if ([key isEqualToString:@"listenport"]) uapi[@"listen_port"] = val;
        } else {
            if ([key isEqualToString:@"publickey"]) uapi[@"public_key"] = StremioHexFromBase64(val) ?: @"";
            else if ([key isEqualToString:@"presharedkey"]) uapi[@"preshared_key"] = StremioHexFromBase64(val) ?: @"";
            else if ([key isEqualToString:@"allowedips"]) [allowed addObjectsFromArray:StremioSplitComma(val)];
            else if ([key isEqualToString:@"endpoint"]) uapi[@"endpoint"] = val;
            else if ([key isEqualToString:@"persistentkeepalive"]) uapi[@"persistent_keepalive_interval"] = val;
        }
    }
    NSMutableString *out = [NSMutableString string];
    for (NSString *k in @[@"private_key", @"listen_port"]) {
        NSString *v = uapi[k];
        if (v.length) [out appendFormat:@"%@=%@\n", k, v];
    }
    [out appendFormat:@"replace_peers=true\n"];
    for (NSString *k in @[@"public_key", @"preshared_key", @"endpoint", @"persistent_keepalive_interval"]) {
        NSString *v = uapi[k];
        if (v.length) [out appendFormat:@"%@=%@\n", k, v];
    }
    for (NSString *a in allowed) [out appendFormat:@"allowed_ip=%@\n", a];
    if (outAddresses) *outAddresses = addresses;
    if (outDNS) *outDNS = dns;
    if (outMTU) *outMTU = @(mtu);
    return out;
}

@implementation PacketTunnelProvider {
    int32_t _handle;
}

- (void)startTunnelWithOptions:(NSDictionary<NSString *, NSObject *> *)options completionHandler:(void (^)(NSError * _Nullable))completionHandler {
    _handle = -1;
    NETunnelProviderProtocol *proto = (NETunnelProviderProtocol *)self.protocolConfiguration;
    NSString *quickConfig = [proto.providerConfiguration[@"WgQuickConfig"] isKindOfClass:[NSString class]] ? proto.providerConfiguration[@"WgQuickConfig"] : nil;
    if (!quickConfig.length) {
        completionHandler([NSError errorWithDomain:@"StremioVPN" code:1 userInfo:@{NSLocalizedDescriptionKey: @"Missing WgQuickConfig"}]);
        return;
    }
    NSArray<NSString *> *addresses = @[], *dns = @[];
    NSNumber *mtu = @1420;
    NSString *uapi = StremioUAPIFromQuickConfig(quickConfig, &addresses, &dns, &mtu);
    NSString *ipv4 = nil, *ipv6 = nil;
    NSInteger cidr4 = 32, cidr6 = 128;
    for (NSString *a in addresses) {
        NSArray *parts = [a componentsSeparatedByString:@"/"];
        NSString *ip = parts.firstObject;
        NSInteger cidr = parts.count > 1 ? [parts[1] integerValue] : 32;
        if ([ip containsString:@":"] && !ipv6) { ipv6 = ip; cidr6 = cidr; }
        else if (![ip containsString:@":"] && !ipv4) { ipv4 = ip; cidr4 = cidr; }
    }
    NEPacketTunnelNetworkSettings *settings = [[NEPacketTunnelNetworkSettings alloc] initWithTunnelRemoteAddress:@"192.0.2.1"];
    if (ipv4) {
        NEIPv4Settings *v4 = [[NEIPv4Settings alloc] initWithAddresses:@[ipv4] subnetMasks:@[StremioMaskFromCIDR(cidr4)]];
        v4.includedRoutes = @[[NEIPv4Route defaultRoute]];
        settings.IPv4Settings = v4;
    }
    NEIPv6Settings *v6 = ipv6
        ? [[NEIPv6Settings alloc] initWithAddresses:@[ipv6] networkPrefixLengths:@[@(cidr6)]]
        : [[NEIPv6Settings alloc] initWithAddresses:@[] networkPrefixLengths:@[]];
    v6.includedRoutes = @[[NEIPv6Route defaultRoute]];
    settings.IPv6Settings = v6;
    if (dns.count) settings.DNSSettings = [[NEDNSSettings alloc] initWithServers:dns];
    settings.MTU = mtu;
    [self setTunnelNetworkSettings:settings completionHandler:^(NSError *error) {
        if (error) { completionHandler(error); return; }
        int32_t fd = StremioFindTunnelFD();
        if (fd < 0) {
            completionHandler([NSError errorWithDomain:@"StremioVPN" code:2 userInfo:@{NSLocalizedDescriptionKey: @"Cannot locate utun file descriptor"}]);
            return;
        }
        int32_t handle = wgTurnOn(uapi.UTF8String, fd);
        if (handle < 0) {
            completionHandler([NSError errorWithDomain:@"StremioVPN" code:3 userInfo:@{NSLocalizedDescriptionKey: [NSString stringWithFormat:@"wgTurnOn failed: %d", handle]}]);
            return;
        }
        self->_handle = handle;
        NSLog(@"StremioVPN: wgTurnOn handle=%d fd=%d", handle, fd);
        completionHandler(nil);
    }];
}

- (void)stopTunnelWithReason:(NEProviderStopReason)reason completionHandler:(void (^)(void))completionHandler {
    if (_handle >= 0) { wgTurnOff(_handle); _handle = -1; }
    completionHandler();
}

@end
