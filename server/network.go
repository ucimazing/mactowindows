package server

import (
	"fmt"
	"net"
	"strings"

	qrcode "github.com/skip2/go-qrcode"
)

// GetLocalIPs returns all non-loopback IPv4 addresses
func GetLocalIPs() []string {
	var ips []string
	interfaces, err := net.Interfaces()
	if err != nil {
		return ips
	}

	for _, iface := range interfaces {
		// Skip down, loopback, and point-to-point interfaces
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}

		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}

		for _, addr := range addrs {
			var ip net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}

			// Only IPv4, skip loopback
			if ip == nil || ip.IsLoopback() || ip.To4() == nil {
				continue
			}

			ips = append(ips, ip.String())
		}
	}

	return ips
}

// GenerateTerminalQR generates a QR code suitable for terminal display
func GenerateTerminalQR(url string) string {
	qr, err := qrcode.New(url, qrcode.Medium)
	if err != nil {
		return ""
	}

	bitmap := qr.Bitmap()
	var sb strings.Builder

	// Use Unicode block elements for compact QR in terminal
	// Each character represents 2 rows using upper/lower half blocks
	for y := 0; y < len(bitmap)-1; y += 2 {
		sb.WriteString("    ")
		for x := 0; x < len(bitmap[y]); x++ {
			top := bitmap[y][x]
			bottom := bitmap[y+1][x]

			switch {
			case top && bottom:
				sb.WriteString("█")
			case top && !bottom:
				sb.WriteString("▀")
			case !top && bottom:
				sb.WriteString("▄")
			default:
				sb.WriteString(" ")
			}
		}
		sb.WriteString("\n")
	}

	// Handle odd number of rows
	if len(bitmap)%2 != 0 {
		sb.WriteString("    ")
		for x := 0; x < len(bitmap[len(bitmap)-1]); x++ {
			if bitmap[len(bitmap)-1][x] {
				sb.WriteString("▀")
			} else {
				sb.WriteString(" ")
			}
		}
		sb.WriteString("\n")
	}

	sb.WriteString(fmt.Sprintf("\n    %s\n", url))
	return sb.String()
}
