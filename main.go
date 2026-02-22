package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/quic-go/quic-go"
)

var (
	serverAddr = flag.String("server", "neo.nullferatu.com:5140", "QUIC server address")
	predicate  = flag.String("predicate", "", "Optional log stream predicate (e.g. 'process == \"loginwindow\"')")
)

type SyslogLine struct {
	Timestamp string `json:"timestamp"`
	Hostname  string `json:"hostname"`
	Program   string `json:"program"`
	Pid       int    `json:"pid"`
	Message   string `json:"message"`
}

type App struct {
	Conn     *quic.Conn // Updated to concrete pointer for v0.53.0+ compatibility
	Hostname string
	Pid      int
}

func (a *App) StreamAndProcess() {
	// Construct the macOS log stream command
	args := []string{"stream"}
	if *predicate != "" {
		args = append(args, "--predicate", *predicate)
	}

	// Use exec.Command to tap into the macOS Unified Logging System
	cmd := exec.Command("log", args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		log.Fatalf("Error creating stdout pipe: %v", err)
	}

	if err := cmd.Start(); err != nil {
		log.Fatalf("Error starting log stream: %v. Note: Some logs may require sudo.", err)
	}
	defer cmd.Process.Kill()

	// Open QUIC stream for sending logs
	stream, err := a.Conn.OpenStreamSync(context.Background())
	if err != nil {
		log.Printf("Error opening QUIC stream: %v", err)
		return
	}
	defer stream.Close()

	log.Println("Capturing macOS log stream and sending to server...")

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	// Scanner provides memory-efficient, line-by-line reading of the command output
	scanner := bufio.NewScanner(stdout)
	lines := make(chan string)

	go func() {
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		if err := scanner.Err(); err != nil {
			log.Printf("Scanner error: %v", err)
		}
		close(lines)
	}()

	for {
		select {
		case line, ok := <-lines:
			if !ok {
				log.Println("Log stream ended.")
				return
			}

			trimmedLine := strings.TrimSpace(line)
			if len(trimmedLine) == 0 {
				continue
			}

			var data []byte
			// Maintain logic to handle raw JSON lines if present
			if trimmedLine[0] == '{' {
				data = []byte(trimmedLine + "\n")
			} else {
				sl := SyslogLine{
					Timestamp: time.Now().Format(time.RFC3339),
					Hostname:  a.Hostname,
					Program:   "teller-macos",
					Pid:       a.Pid,
					Message:   trimmedLine,
				}

				var err error
				data, err = json.Marshal(sl)
				if err != nil {
					log.Printf("Error marshalling JSON: %v", err)
					continue
				}
				data = append(data, '\n')
			}

			_, err = stream.Write(data)
			if err != nil {
				log.Printf("Error writing to stream: %v", err)
				return
			}

		case <-ticker.C:
			// Heartbeat for server-side connection tracking
			_, err := stream.Write([]byte("|beat|\n"))
			if err != nil {
				log.Printf("Heartbeat failed: %v", err)
				return
			}
		}
	}
}

func (a *App) InitQUICConnection(addr string) error {
	tlsConf := &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"rider-protocol"},
	}

	quicConf := &quic.Config{
		KeepAlivePeriod: 10 * time.Second,
		MaxIdleTimeout:  1 * time.Minute,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// DialAddr now returns *quic.Conn in newer versions
	conn, err := quic.DialAddr(ctx, addr, tlsConf, quicConf)
	if err != nil {
		return fmt.Errorf("error dialing QUIC: %v", err)
	}
	a.Conn = conn
	return nil
}

func main() {
	flag.Parse()

	hostname, _ := os.Hostname()
	app := &App{
		Hostname: hostname,
		Pid:      os.Getpid(),
	}

	log.Printf("Connecting to QUIC server at %s...", *serverAddr)
	if err := app.InitQUICConnection(*serverAddr); err != nil {
		log.Fatalf("Failed to initialize QUIC connection: %v", err)
	}
	defer app.Conn.CloseWithError(0, "client exiting")

	app.StreamAndProcess()
}
