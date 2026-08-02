// Package powerjob 提供基于 PowerJob Server 的 JobScheduler 适配器实现。
package powerjob

import (
	"bytes"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// PowerJobClient 封装与 PowerJob Server 的 HTTP 通信。
type PowerJobClient struct {
	baseURL    string
	appName    string
	appToken   string
	httpClient *http.Client
}

// NewPowerJobClient 创建 PowerJob HTTP 客户端实例。
// baseURL 为 PowerJob Server 地址（如 "http://localhost:7700"），
// appName 为应用名称，appToken 为应用密码。
func NewPowerJobClient(baseURL, appName, appToken string) (*PowerJobClient, error) {
	if baseURL == "" {
		return nil, fmt.Errorf("powerjob: baseURL is required")
	}
	if appName == "" {
		return nil, fmt.Errorf("powerjob: appName is required")
	}

	return &PowerJobClient{
		baseURL:  baseURL,
		appName:  appName,
		appToken: appToken,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}, nil
}

// sign 计算 PowerJob OpenAPI 签名：MD5(content + appToken)。
func (c *PowerJobClient) sign(content string) string {
	sum := md5.Sum([]byte(content + c.appToken))
	return fmt.Sprintf("%x", sum)
}

// Post 发送一个已签名的 POST 请求到 PowerJob Server。
// apiPath 为 API 路径（如 "/job/save"），
// content 为业务请求体的 JSON 序列化字符串。
func (c *PowerJobClient) Post(apiPath, content string) (*PowerJobResponse, error) {
	reqBody := PowerJobRequest{
		Content:   content,
		Signature: c.sign(content),
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("powerjob: marshal request: %w", err)
	}

	url := c.baseURL + apiPath
	resp, err := c.httpClient.Post(url, "application/json", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("powerjob: POST %s: %w", apiPath, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("powerjob: read response: %w", err)
	}

	var pjResp PowerJobResponse
	if err := json.Unmarshal(respBytes, &pjResp); err != nil {
		return nil, fmt.Errorf("powerjob: unmarshal response: %w", err)
	}

	if !pjResp.Success {
		return &pjResp, fmt.Errorf("powerjob: %s failed: code=%d, message=%s", apiPath, pjResp.Code, pjResp.Message)
	}

	return &pjResp, nil
}

// Get 发送一个已签名的 GET 请求到 PowerJob Server。
// apiPath 为 API 路径（如 "/instance/detail"），query 为查询参数字符串。
func (c *PowerJobClient) Get(apiPath, content string) (*PowerJobResponse, error) {
	reqBody := PowerJobRequest{
		Content:   content,
		Signature: c.sign(content),
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("powerjob: marshal request: %w", err)
	}

	url := c.baseURL + apiPath
	req, err := http.NewRequest(http.MethodGet, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("powerjob: create GET %s: %w", apiPath, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("powerjob: GET %s: %w", apiPath, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("powerjob: read response: %w", err)
	}

	var pjResp PowerJobResponse
	if err := json.Unmarshal(respBytes, &pjResp); err != nil {
		return nil, fmt.Errorf("powerjob: unmarshal response: %w", err)
	}

	if !pjResp.Success {
		return &pjResp, fmt.Errorf("powerjob: %s failed: code=%d, message=%s", apiPath, pjResp.Code, pjResp.Message)
	}

	return &pjResp, nil
}
