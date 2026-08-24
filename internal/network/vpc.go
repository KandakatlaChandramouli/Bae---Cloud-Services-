package network

import (
	"fmt"
	"net"
	"os/exec"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"
)

const (
	BridgeName = "bae-br0"
	BridgeIP   = "10.200.0.1/24"
)

func EnsureBridge() error {
	la := netlink.NewLinkAttrs()
	la.Name = BridgeName
	br := &netlink.Bridge{LinkAttrs: la}

	err := netlink.LinkAdd(br)
	if err != nil && err.Error() != "file exists" {
		return fmt.Errorf("failed to create bridge: %w", err)
	}

	link, err := netlink.LinkByName(BridgeName)
	if err != nil {
		return err
	}

	addr, _ := netlink.ParseAddr(BridgeIP)
	_ = netlink.AddrAdd(link, addr)

	if err := netlink.LinkSetUp(link); err != nil {
		return err
	}

	// Enable IP forwarding and NAT Masquerade on host
	_ = exec.Command("sysctl", "-w", "net.ipv4.ip_forward=1").Run()
	_ = exec.Command("iptables", "-t", "nat", "-A", "POSTROUTING", "-s", "10.200.0.0/24", "!", "-o", BridgeName, "-j", "MASQUERADE").Run()

	return nil
}

func SetupInstanceNetwork(instanceID string, containerPID int, containerIP string) error {
	vethHostName := fmt.Sprintf("veth-%s", instanceID[len(instanceID)-4:])
	vethPeerName := "eth0"

	la := netlink.NewLinkAttrs()
	la.Name = vethHostName
	veth := &netlink.Veth{
		LinkAttrs: la,
		PeerName:  vethPeerName,
	}

	if err := netlink.LinkAdd(veth); err != nil {
		return fmt.Errorf("failed to create veth pair: %w", err)
	}

	brLink, err := netlink.LinkByName(BridgeName)
	if err != nil {
		return err
	}

	hostLink, err := netlink.LinkByName(vethHostName)
	if err != nil {
		return err
	}

	if err := netlink.LinkSetMaster(hostLink, brLink); err != nil {
		return fmt.Errorf("failed to attach veth to bridge: %w", err)
	}
	if err := netlink.LinkSetUp(hostLink); err != nil {
		return err
	}

	peerLink, err := netlink.LinkByName(vethPeerName)
	if err != nil {
		return err
	}

	if err := netlink.LinkSetNsPid(peerLink, containerPID); err != nil {
		return fmt.Errorf("failed to move peer veth to container netns: %w", err)
	}

	targetNs, err := netns.GetFromPid(containerPID)
	if err != nil {
		return err
	}
	defer targetNs.Close()

	hostNs, err := netns.Get()
	if err != nil {
		return err
	}
	defer hostNs.Close()

	_ = netns.Set(targetNs)

	cLink, err := netlink.LinkByName(vethPeerName)
	if err == nil {
		ipAddr, _ := netlink.ParseAddr(containerIP)
		_ = netlink.AddrAdd(cLink, ipAddr)
		_ = netlink.LinkSetUp(cLink)

		// Set default route via bridge IP (10.200.0.1)
		gw := net.ParseIP("10.200.0.1")
		route := &netlink.Route{
			LinkIndex: cLink.Attrs().Index,
			Gw:        gw,
		}
		_ = netlink.RouteAdd(route)

		loLink, _ := netlink.LinkByName("lo")
		if loLink != nil {
			_ = netlink.LinkSetUp(loLink)
		}
	}

	_ = netns.Set(hostNs)
	return nil
}
