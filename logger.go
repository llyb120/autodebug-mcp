package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	debugMode   bool
	debugFile   *os.File
	debugMu     sync.Mutex
	debugInited bool
)

func initDebugLogger() {
	if debugInited {
		return
	}
	debugInited = true

	// 检查是否存在 debug 文件来开启 debug 模式
	exe, err := os.Executable()
	if err != nil {
		return
	}
	exeDir := filepath.Dir(exe)
	// debugFlagPath := filepath.Join(exeDir, "debug")

	// if _, err := os.Stat(debugFlagPath); err == nil {
	debugMode = true
	logPath := filepath.Join(exeDir, "debug.log")
	debugFile, _ = os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	// }
}

func debugLog(format string, args ...any) {
	if !debugMode || debugFile == nil {
		return
	}
	debugMu.Lock()
	defer debugMu.Unlock()

	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	msg := fmt.Sprintf(format, args...)
	fmt.Fprintf(debugFile, "[%s] %s\n", timestamp, msg)
	debugFile.Sync()
}

// clearDebugLog 清空日志文件，每次新请求时调用
func clearDebugLog() {
	if !debugMode || debugFile == nil {
		return
	}
	debugMu.Lock()
	defer debugMu.Unlock()

	debugFile.Truncate(0)
	debugFile.Seek(0, 0)
}

func closeDebugLogger() {
	if debugFile != nil {
		debugFile.Close()
	}
}
