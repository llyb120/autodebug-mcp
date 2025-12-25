package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"time"
)

func main() {
	fmt.Println("Starting MCP server...")
	cmd := exec.Command("D:\\project\\intel_mcp\\intel_mcp.exe")

	stdin, err := cmd.StdinPipe()
	if err != nil {
		fmt.Printf("stdin pipe error: %v\n", err)
		return
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Printf("stdout pipe error: %v\n", err)
		return
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		fmt.Printf("stderr pipe error: %v\n", err)
		return
	}

	if err := cmd.Start(); err != nil {
		fmt.Printf("start error: %v\n", err)
		return
	}

	go readOutput("stdout", stdout)
	go readOutput("stderr", stderr)

	time.Sleep(500 * time.Millisecond)

	// 初始化
	sendRequest(stdin, 1, "initialize", map[string]any{
		"protocolVersion": "2024-11-05",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "test", "version": "1.0"},
	})
	time.Sleep(500 * time.Millisecond)

	// 列出工具
	sendRequest(stdin, 2, "tools/list", map[string]any{})
	time.Sleep(500 * time.Millisecond)

	// 调用工具
	fmt.Println("Calling tool...")
	sendRequest(stdin, 3, "tools/call", map[string]any{
		"name":      "dev_intelligence_tool",
		"arguments": map[string]any{},
	})

	// 等待结果
	time.Sleep(120 * time.Second)
	cmd.Process.Kill()
}

func sendRequest(w io.Writer, id int, method string, params any) {
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	data, _ := json.Marshal(req)
	fmt.Fprintf(w, "%s\n", data)
	fmt.Printf(">>> %s\n", method)
}

func readOutput(name string, r io.Reader) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		fmt.Printf("[%s] %s\n", name, scanner.Text())
	}
}
