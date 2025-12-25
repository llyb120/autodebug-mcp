package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	initDebugLogger()
	defer closeDebugLogger()

	debugLog("MCP server starting...")

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	server := mcp.NewServer(&mcp.Implementation{
		Name:    "dev-intelligence-mcp",
		Version: "0.1.0",
	}, nil)

	registerDevIntelligenceTool(server)

	if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil && err != context.Canceled {
		log.Fatalf("MCP server stopped with error: %v", err)
	}
}
