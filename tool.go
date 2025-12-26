package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// devIntelligenceArgs 定义工具参数
type devIntelligenceArgs struct {
	CurlCommands []string `json:"curl_commands" jsonschema:"curl命令数组"`
}

// ProcessHandle 封装进程和等待 channel
type ProcessHandle struct {
	Cmd      *exec.Cmd
	ProcDone chan error
	stopped  bool
}

// CurlResult 单个curl命令的执行结果
type CurlResult struct {
	Command string
	Output  string
	Logs    string
	Error   string
}

func registerDevIntelligenceTool(server *mcp.Server) {
	mcp.AddTool(server, &mcp.Tool{
		Name:        "dev_intelligence_tool",
		Description: "启动Go项目，等待健康检查通过，执行curl请求并收集日志",
	}, handleDevIntelligence)
}

func handleDevIntelligence(ctx context.Context, _ *mcp.CallToolRequest, args devIntelligenceArgs) (*mcp.CallToolResult, any, error) {
	clearDebugLog()
	debugLog("handleDevIntelligence called")
	debugLog("args: CurlCommands=%v", args.CurlCommands)

	// 使用exe同目录的config.md
	configFile := getDefaultConfigPath()
	debugLog("using config: %s", configFile)

	// 加载配置文件
	config, err := parseMarkdownConfig(configFile)
	if err != nil {
		debugLog("parse config error: %v", err)
		return errorResult(fmt.Sprintf("解析配置文件失败: %v", err)), nil, nil
	}
	debugLog("config loaded: %v", config)

	// 从配置文件读取参数
	projectDir := config["project_dir"]
	projectEnv := config["project_env"]
	healthzURL := config["healthz_url"]
	timeoutSecs := 60
	pollInterval := 500

	debugLog("final args: ProjectDir=%s", projectDir)
	debugLog("final args: ProjectEnv=%s", projectEnv)
	debugLog("final args: HealthzURL=%s", healthzURL)
	debugLog("final args: CurlCommands=%v", args.CurlCommands)

	var logBuffer bytes.Buffer
	var logMu sync.Mutex

	// 先尝试退出旧进程
	debugLog("trying to exit old process...")
	tryExitOldProcess(healthzURL)
	time.Sleep(500 * time.Millisecond)

	debugLog("starting go project...")
	ph, err := startGoProject(ctx, projectDir, projectEnv, &logBuffer, &logMu)
	if err != nil {
		debugLog("start project error: %v", err)
		return errorResult(fmt.Sprintf("启动项目失败: %v", err)), nil, nil
	}

	debugLog("waiting for healthz...")
	if err := waitForHealthz(ctx, ph, healthzURL, timeoutSecs, pollInterval); err != nil {
		logMu.Lock()
		logs := logBuffer.String()
		logMu.Unlock()
		stopProcess(ph)
		return errorResult(fmt.Sprintf("健康检查失败: %v\n\n日志:\n%s", err, logs)), nil, nil
	}

	debugLog("healthz ok, executing curl commands...")
	// 清空启动期间的日志，只保留请求期间的日志
	logMu.Lock()
	logBuffer.Reset()
	logMu.Unlock()

	// 串行执行多个curl命令，设置超时
	curlCtx, curlCancel := context.WithTimeout(ctx, 60*time.Second)
	results := executeCurlCommands(curlCtx, args.CurlCommands, healthzURL, &logBuffer, &logMu)
	curlCancel()

	debugLog("curl done, stopping process...")
	stopProcess(ph)
	debugLog("process stopped, formatting results...")

	resultText := formatCurlResults(results)
	debugLog("returning results, len=%d", len(resultText))

	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{Text: resultText},
		},
	}, nil, nil
}

func startGoProject(ctx context.Context, projectDir, envStr string, logBuffer *bytes.Buffer, logMu *sync.Mutex) (*ProcessHandle, error) {
	if _, err := os.Stat(projectDir); os.IsNotExist(err) {
		return nil, fmt.Errorf("项目目录不存在: %s", projectDir)
	}

	cmd := exec.CommandContext(ctx, "go", "run", ".")
	cmd.Dir = projectDir
	cmd.Env = buildEnv(envStr)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("创建stdout管道失败: %v", err)
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("创建stderr管道失败: %v", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("启动进程失败: %v", err)
	}

	collectLogs := func(r io.Reader, prefix string) {
		scanner := bufio.NewScanner(r)
		for scanner.Scan() {
			logMu.Lock()
			logBuffer.WriteString(fmt.Sprintf("[%s] %s\n", prefix, scanner.Text()))
			logMu.Unlock()
		}
	}

	go collectLogs(stdout, "stdout")
	go collectLogs(stderr, "stderr")

	// 启动 Wait goroutine，返回 channel
	procDone := make(chan error, 1)
	go func() {
		procDone <- cmd.Wait()
	}()

	return &ProcessHandle{Cmd: cmd, ProcDone: procDone}, nil
}

func buildEnv(envStr string) []string {
	env := os.Environ()
	if envStr == "" {
		return env
	}
	for _, line := range strings.Split(envStr, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.Contains(line, "=") {
			continue
		}
		// 去掉等号两边的空格: "QB_DEV = 1" -> "QB_DEV=1"
		parts := strings.SplitN(line, "=", 2)
		key := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		if key != "" {
			env = append(env, key+"="+val)
		}
	}
	return env
}

func waitForHealthz(ctx context.Context, ph *ProcessHandle, url string, timeoutSecs, pollIntervalMs int) error {
	timeout := time.Duration(timeoutSecs) * time.Second
	interval := time.Duration(pollIntervalMs) * time.Millisecond
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-ph.ProcDone:
			if err != nil {
				return fmt.Errorf("进程异常退出: %v", err)
			}
			return fmt.Errorf("进程已退出")
		default:
		}

		if checkHealth(url) {
			return nil
		}
		time.Sleep(interval)
	}
	return fmt.Errorf("健康检查超时 (%d秒)", timeoutSecs)
}

func tryExitOldProcess(healthzURL string) {
	// 从 healthz URL 构造 /test/exit URL
	exitURL := strings.Replace(healthzURL, "/healthz", "/test/exit", 1)
	client := &http.Client{Timeout: 3 * time.Second}
	client.Get(exitURL) // 忽略结果
}

func checkHealth(url string) bool {
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func executeCurl(ctx context.Context, curlCommand string) (string, error) {
	args := parseCurlCommand(curlCommand)
	if len(args) == 0 {
		return "", fmt.Errorf("无效的curl命令")
	}

	debugLog("executeCurl: starting %s with %d args", args[0], len(args)-1)

	// 为每个 curl 命令设置 30 秒超时
	cmdCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, args[0], args[1:]...)
	output, err := cmd.CombinedOutput()

	debugLog("executeCurl: finished, output len=%d, err=%v", len(output), err)

	if err != nil {
		if cmdCtx.Err() == context.DeadlineExceeded {
			return string(output), fmt.Errorf("curl执行超时(30秒)")
		}
		return string(output), fmt.Errorf("curl执行错误: %v", err)
	}
	return string(output), nil
}

func executeCurlCommands(ctx context.Context, commands []string, healthzURL string, logBuffer *bytes.Buffer, logMu *sync.Mutex) []CurlResult {
	var results []CurlResult

	debugLog("executeCurlCommands: starting %d commands", len(commands))

	for i, cmd := range commands {
		debugLog("executeCurlCommands: [%d/%d] starting", i+1, len(commands))

		// 检查上下文是否已取消
		select {
		case <-ctx.Done():
			debugLog("executeCurlCommands: context cancelled")
			results = append(results, CurlResult{
				Command: fmt.Sprintf("[%d] %s", i+1, cmd),
				Error:   "执行被取消",
			})
			return results
		default:
		}

		// 记录执行前的日志位置
		logMu.Lock()
		logStart := logBuffer.Len()
		logMu.Unlock()

		// 替换curl命令中的{host}和{port}
		actualCmd := replaceCurlHostPort(cmd, healthzURL)

		// 执行curl
		output, err := executeCurl(ctx, actualCmd)

		// 等待日志收集
		time.Sleep(100 * time.Millisecond)

		// 获取本次请求期间的日志
		logMu.Lock()
		logs := logBuffer.String()[logStart:]
		logMu.Unlock()

		result := CurlResult{
			Command: fmt.Sprintf("[%d] %s", i+1, cmd),
			Output:  output,
			Logs:    logs,
		}
		if err != nil {
			result.Error = err.Error()
		}
		results = append(results, result)

		debugLog("executeCurlCommands: [%d/%d] done", i+1, len(commands))
	}

	debugLog("executeCurlCommands: all done")
	return results
}

// replaceCurlHostPort 将curl命令中URL的host:port替换为目标服务地址，同时匹配协议(http/https)
func replaceCurlHostPort(curlCommand, healthzURL string) string {
	u, err := url.Parse(healthzURL)
	if err != nil {
		return curlCommand
	}

	targetScheme := u.Scheme // 使用目标服务的协议（通常是 http）
	targetHost := u.Hostname()
	targetPort := u.Port()
	if targetPort == "" {
		if targetScheme == "https" {
			targetPort = "443"
		} else {
			targetPort = "80"
		}
	}
	targetHostPort := targetHost + ":" + targetPort

	// 匹配 http:// 或 https:// 后面的 host:port，替换为目标服务的协议和地址
	re := regexp.MustCompile(`https?://[^/\s"']+`)
	result := re.ReplaceAllString(curlCommand, targetScheme+"://"+targetHostPort)
	return result
}

func parseCurlCommand(command string) []string {
	var args []string
	var current strings.Builder
	inQuote := false
	quoteChar := rune(0)

	for _, r := range strings.TrimSpace(command) {
		switch {
		case (r == '"' || r == '\'') && !inQuote:
			inQuote = true
			quoteChar = r
		case r == quoteChar && inQuote:
			inQuote = false
			quoteChar = 0
		case r == ' ' && !inQuote:
			if current.Len() > 0 {
				args = append(args, current.String())
				current.Reset()
			}
		default:
			current.WriteRune(r)
		}
	}

	if current.Len() > 0 {
		args = append(args, current.String())
	}
	return args
}

func formatCurlResults(results []CurlResult) string {
	var sb strings.Builder
	for _, r := range results {
		sb.WriteString(fmt.Sprintf("=== %s ===\n", r.Command))
		if r.Error != "" {
			sb.WriteString(fmt.Sprintf("错误: %s\n", r.Error))
		}
		sb.WriteString(fmt.Sprintf("响应:\n%s\n", r.Output))
		sb.WriteString(fmt.Sprintf("日志:\n%s\n\n", r.Logs))
	}
	return sb.String()
}

func stopProcess(ph *ProcessHandle) {
	if ph == nil || ph.Cmd == nil || ph.Cmd.Process == nil {
		return
	}
	if ph.stopped {
		debugLog("stopProcess: already stopped")
		return
	}
	ph.stopped = true
	debugLog("stopProcess: killing process pid=%d", ph.Cmd.Process.Pid)

	// Windows 上使用 taskkill /F /T 来强制终止进程树
	killCmd := exec.Command("taskkill", "/F", "/T", "/PID", fmt.Sprintf("%d", ph.Cmd.Process.Pid))
	killCmd.Run() // 忽略错误

	// 等待进程退出，最多等待 3 秒
	select {
	case <-ph.ProcDone:
		debugLog("stopProcess: process exited")
	case <-time.After(3 * time.Second):
		debugLog("stopProcess: timeout waiting for process to exit, force killing")
		ph.Cmd.Process.Kill()
	}
	debugLog("stopProcess: done")
}

func errorResult(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{
			&mcp.TextContent{Text: msg},
		},
	}
}
