package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// MarkdownConfig 存储从md文件解析的配置
type MarkdownConfig map[string]string

// parseMarkdownConfig 解析Markdown配置文件
func parseMarkdownConfig(filePath string) (MarkdownConfig, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %v", err)
	}

	config := make(MarkdownConfig)
	lines := strings.Split(string(data), "\n")

	var currentKey string
	var currentValue strings.Builder

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			if currentKey != "" {
				config[currentKey] = strings.TrimSpace(currentValue.String())
			}
			currentKey = strings.TrimSpace(strings.TrimLeft(trimmed, "#"))
			currentValue.Reset()
		} else if currentKey != "" {
			if currentValue.Len() > 0 {
				currentValue.WriteString("\n")
			}
			currentValue.WriteString(line)
		}
	}

	if currentKey != "" {
		config[currentKey] = strings.TrimSpace(currentValue.String())
	}

	return config, nil
}

func getDefaultConfigPath() string {
	// 优先使用环境变量
	if envPath := os.Getenv("CONFIG_FILE"); envPath != "" {
		return envPath
	}

	exe, err := os.Executable()
	if err != nil {
		return "config.md"
	}
	return filepath.Join(filepath.Dir(exe), "config.md")
}

// GetArray 获取数组配置，使用 ## 作为元素分隔符
func (c MarkdownConfig) GetArray(key string) []string {
	value, ok := c[key]
	if !ok || value == "" {
		return nil
	}

	var result []string
	parts := strings.Split(value, "##")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}
