package main

import (
	"embed"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"mactowindows/server"
)

//go:embed public/*
var embeddedFiles embed.FS

func main() {
	port := flag.Int("port", 8080, "Server port")
	transferDir := flag.String("dir", "./transfers", "Directory to store transferred files")
	flag.Parse()

	// Ensure transfer directory exists
	absDir, err := filepath.Abs(*transferDir)
	if err != nil {
		log.Fatalf("Invalid transfer directory: %v", err)
	}
	if err := os.MkdirAll(absDir, 0755); err != nil {
		log.Fatalf("Failed to create transfer directory: %v", err)
	}

	// Get embedded filesystem (strip "public" prefix)
	publicFS, err := fs.Sub(embeddedFiles, "public")
	if err != nil {
		log.Fatalf("Failed to load embedded files: %v", err)
	}

	// Create and configure server
	srv := server.New(absDir, publicFS)
	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: srv.Router(),
	}

	// Print connection info
	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════╗")
	fmt.Println("║          ⚡ FLASH TRANSFER - High Speed             ║")
	fmt.Println("║          Cross-Platform File Sharing                 ║")
	fmt.Println("╚══════════════════════════════════════════════════════╝")
	fmt.Println()

	ips := server.GetLocalIPs()
	fmt.Printf("  📁 Transfer directory: %s\n", absDir)
	fmt.Printf("  🌐 Server running on port %d\n\n", *port)
	fmt.Println("  Connect from any device on your network:")
	fmt.Println("  ─────────────────────────────────────────")
	for _, ip := range ips {
		url := fmt.Sprintf("http://%s:%d", ip, *port)
		fmt.Printf("  → %s\n", url)
	}
	fmt.Printf("\n  📱 Scan the QR code in the web UI to connect mobile devices\n")
	fmt.Println()

	// Generate QR code for first IP
	if len(ips) > 0 {
		url := fmt.Sprintf("http://%s:%d", ips[0], *port)
		qr := server.GenerateTerminalQR(url)
		if qr != "" {
			fmt.Println("  QR Code (scan with your phone camera):")
			fmt.Println(qr)
		}
	}

	// Graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("Starting server on :%d", *port)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	<-stop
	fmt.Println("\n  🛑 Shutting down server...")
	srv.Shutdown()
}
