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

// HttpRequest 定义单个HTTP请求
type HttpRequest struct {
	Path    string            `json:"path" jsonschema:"请求路径，如 /api/users"`
	Method  string            `json:"method,omitempty" jsonschema:"HTTP方法，默认GET，有body时默认POST"`
	Body    string            `json:"body,omitempty" jsonschema:"请求体，JSON格式"`
	Headers map[string]string `json:"headers,omitempty" jsonschema:"请求头"`
}

// devIntelligenceArgs 定义工具参数
type devIntelligenceArgs struct {
	CurlCommands []string      `json:"curl_commands,omitempty" jsonschema:"curl命令数组"`
	Requests     []HttpRequest `json:"requests,omitempty" jsonschema:"HTTP请求数组，与curl_commands二选一"`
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
	debugLog("args: CurlCommands=%v, Requests=%v", args.CurlCommands, args.Requests)

	// 检查参数：curl_commands 和 requests 至少要有一个
	if len(args.CurlCommands) == 0 && len(args.Requests) == 0 {
		return errorResult("参数错误：curl_commands 和 requests 至少需要提供一个"), nil, nil
	}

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
	debugLog("final args: CurlCommands=%v, Requests=%v", args.CurlCommands, args.Requests)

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

	debugLog("healthz ok, executing requests...")
	// 清空启动期间的日志，只保留请求期间的日志
	logMu.Lock()
	logBuffer.Reset()
	logMu.Unlock()

	// 设置超时
	reqCtx, reqCancel := context.WithTimeout(ctx, 60*time.Second)
	defer reqCancel()

	var results []CurlResult

	// 从 healthzURL 提取 baseURL
	baseURL, err := extractBaseURL(healthzURL)
	if err != nil {
		debugLog("extract baseURL error: %v", err)
		stopProcess(ph)
		return errorResult(fmt.Sprintf("从健康检查URL提取baseURL失败: %v", err)), nil, nil
	}
	debugLog("baseURL: %s", baseURL)

	// 优先使用 requests 参数
	if len(args.Requests) > 0 {
		debugLog("executing %d http requests...", len(args.Requests))
		results = executeHttpRequests(reqCtx, args.Requests, baseURL, &logBuffer, &logMu)
	} else {
		// 使用 curl_commands 参数
		debugLog("executing %d curl commands...", len(args.CurlCommands))
		results = executeCurlCommands(reqCtx, args.CurlCommands, baseURL, &logBuffer, &logMu)
	}

	debugLog("requests done, stopping process...")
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

// extractBaseURL 从完整URL中提取 scheme://host:port
func extractBaseURL(fullURL string) (string, error) {
	u, err := url.Parse(fullURL)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s://%s", u.Scheme, u.Host), nil
}

// buildFullURL 将 baseURL 和 path 组合成完整URL
func buildFullURL(baseURL, path string) string {
	// 确保 path 以 / 开头
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return baseURL + path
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

// executeHttpRequest 执行单个HTTP请求
func executeHttpRequest(ctx context.Context, req HttpRequest, baseURL string) (string, error) {
	// 构建完整URL
	fullURL := buildFullURL(baseURL, req.Path)
	debugLog("executeHttpRequest: path=%s, fullURL=%s, method=%s, body=%s", req.Path, fullURL, req.Method, req.Body)

	// 确定HTTP方法
	method := req.Method
	if method == "" {
		if req.Body != "" {
			method = "POST"
		} else {
			method = "GET"
		}
	}

	// 创建请求
	var bodyReader io.Reader
	if req.Body != "" {
		bodyReader = strings.NewReader(req.Body)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return "", fmt.Errorf("创建请求失败: %v", err)
	}

	// 设置默认Content-Type
	if req.Body != "" {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	// 设置自定义请求头
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}

	// 执行请求
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil {
		return "", fmt.Errorf("请求失败: %v", err)
	}
	defer resp.Body.Close()

	// 读取响应
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("读取响应失败: %v", err)
	}

	result := fmt.Sprintf("HTTP %d %s\n%s", resp.StatusCode, resp.Status, string(body))
	debugLog("executeHttpRequest: done, status=%d, body len=%d", resp.StatusCode, len(body))
	return result, nil
}

// executeHttpRequests 串行执行多个HTTP请求
func executeHttpRequests(ctx context.Context, requests []HttpRequest, baseURL string, logBuffer *bytes.Buffer, logMu *sync.Mutex) []CurlResult {
	var results []CurlResult

	debugLog("executeHttpRequests: starting %d requests, baseURL=%s", len(requests), baseURL)

	for i, req := range requests {
		debugLog("executeHttpRequests: [%d/%d] starting", i+1, len(requests))

		// 检查上下文是否已取消
		select {
		case <-ctx.Done():
			debugLog("executeHttpRequests: context cancelled")
			results = append(results, CurlResult{
				Command: fmt.Sprintf("[%d] %s %s", i+1, req.Method, req.Path),
				Error:   "执行被取消",
			})
			return results
		default:
		}

		// 记录执行前的日志位置
		logMu.Lock()
		logStart := logBuffer.Len()
		logMu.Unlock()

		// 执行请求
		output, err := executeHttpRequest(ctx, req, baseURL)

		// 等待日志收集
		time.Sleep(100 * time.Millisecond)

		// 获取本次请求期间的日志
		logMu.Lock()
		logs := logBuffer.String()[logStart:]
		logMu.Unlock()

		// 构建命令描述
		method := req.Method
		if method == "" {
			if req.Body != "" {
				method = "POST"
			} else {
				method = "GET"
			}
		}
		fullURL := buildFullURL(baseURL, req.Path)
		cmdDesc := fmt.Sprintf("[%d] %s %s", i+1, method, fullURL)
		if req.Body != "" {
			cmdDesc += fmt.Sprintf(" (body: %s)", truncateString(req.Body, 50))
		}

		result := CurlResult{
			Command: cmdDesc,
			Output:  output,
			Logs:    logs,
		}
		if err != nil {
			result.Error = err.Error()
		}
		results = append(results, result)

		debugLog("executeHttpRequests: [%d/%d] done", i+1, len(requests))
	}

	debugLog("executeHttpRequests: all done")
	return results
}

// truncateString 截断字符串
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func executeCurlCommands(ctx context.Context, commands []string, baseURL string, logBuffer *bytes.Buffer, logMu *sync.Mutex) []CurlResult {
	var results []CurlResult

	debugLog("executeCurlCommands: starting %d commands, baseURL=%s", len(commands), baseURL)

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

		// 替换 curl 命令中的 URL 为目标服务地址
		processedCmd := replaceCurlURL(cmd, baseURL)
		debugLog("executeCurlCommands: processed cmd: %s", processedCmd)

		// 记录执行前的日志位置
		logMu.Lock()
		logStart := logBuffer.Len()
		logMu.Unlock()

		// 执行curl
		output, err := executeCurl(ctx, processedCmd)

		// 等待日志收集
		time.Sleep(100 * time.Millisecond)

		// 获取本次请求期间的日志
		logMu.Lock()
		logs := logBuffer.String()[logStart:]
		logMu.Unlock()

		result := CurlResult{
			Command: fmt.Sprintf("[%d] %s", i+1, processedCmd),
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

// replaceCurlURL 替换 curl 命令中的 URL，保留 path 部分，替换 host 和 port
func replaceCurlURL(curlCmd, baseURL string) string {
	// 匹配 URL 模式：http(s)://host(:port)?/path 或直接 /path
	// 支持两种情况：
	// 1. curl http://localhost:8080/api/test -> curl baseURL/api/test
	// 2. curl /api/test -> curl baseURL/api/test

	// 正则匹配完整 URL
	urlPattern := regexp.MustCompile(`(https?://[^/\s'"]+)(/[^\s'"]*)?`)
	result := urlPattern.ReplaceAllStringFunc(curlCmd, func(match string) string {
		// 提取 path 部分
		u, err := url.Parse(match)
		if err != nil {
			return match
		}
		path := u.Path
		if u.RawQuery != "" {
			path += "?" + u.RawQuery
		}
		if path == "" {
			path = "/"
		}
		return buildFullURL(baseURL, path)
	})

	// 如果没有匹配到完整 URL，检查是否是纯 path 形式（以 / 开头）
	// 这种情况需要更复杂的处理，暂时跳过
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
