package requests

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type Request struct {
	Client     *http.Client
	Cookies    map[string]string // 仅保留 Cookie 作为唯一的状态
	AutoCookie bool              // 是否自动管理 Cookie
	mu         sync.RWMutex      // 仅用于保护 Cookies
}

// NewRequest 初始化
func NewRequest() *Request {
	return &Request{
		Client: &http.Client{
			Timeout: 30 * time.Second, // 默认超时
			Transport: &http.Transport{
				TLSClientConfig:     &tls.Config{InsecureSkipVerify: true}, // 生产环境视情况调整
				MaxIdleConns:        100,                                   // 连接池设置
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
			// 禁止自动跳转
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Cookies:    make(map[string]string),
		AutoCookie: true, // 默认开启 Cookie 自动管理
	}
}

// SetTimeout 设置超时
func (r *Request) SetTimeout(d time.Duration) {
	r.Client.Timeout = d
}

// SetProxy 设置代理
func (r *Request) SetProxy(proxyUrl string) error {
	u, err := url.Parse(proxyUrl)
	if err != nil {
		return err
	}
	transport, ok := r.Client.Transport.(*http.Transport)
	if !ok {
		transport = &http.Transport{}
	}
	transport.Proxy = http.ProxyURL(u)
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	r.Client.Transport = transport
	return nil
}

// ---------------------------------------------------------
// Cookie 管理 (这是唯一需要并发锁的地方)
// ---------------------------------------------------------

func (r *Request) SetAuto(enable bool) {
	r.AutoCookie = enable
}

func (r *Request) SetCookie(name, value string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Cookies[name] = value
}

func (r *Request) DelCookie(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.Cookies, name)
}

func (r *Request) GetCookie(name string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.Cookies[name]
}

func (r *Request) SetCookies(cookieStr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Cookies = make(map[string]string)
	if cookieStr == "" {
		return
	}
	parts := strings.Split(cookieStr, ";")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 {
			r.Cookies[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
		}
	}
}

func (r *Request) GetCookies() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var parts []string
	for k, v := range r.Cookies {
		parts = append(parts, fmt.Sprintf("%s=%s", k, v))
	}
	return strings.Join(parts, "; ")
}

// do 执行请求
// headers: 本次请求专用的协议头 (map[string]string), 传 nil 则使用默认 UA
func (r *Request) do(method, urlStr string, data io.Reader, headers map[string]string) (*Response, error) {
	req, err := http.NewRequest(method, urlStr, data)
	if err != nil {
		return nil, err
	}

	// 1. 设置默认 UA (防止被拦截，如果 headers 里传了 User-Agent 会被下面的循环覆盖)
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Go-Requests/Simple")

	// 2. 设置传入的 Headers
	if headers != nil {
		for k, v := range headers {
			req.Header.Set(k, v)
		}
	}

	// 3. 注入 Cookies (带锁读取)
	r.mu.RLock()
	cookieList := []string{}
	for k, v := range r.Cookies {
		cookieList = append(cookieList, fmt.Sprintf("%s=%s", k, v))
	}
	if len(cookieList) > 0 {
		req.Header.Set("Cookie", strings.Join(cookieList, "; "))
	}
	r.mu.RUnlock()

	// 4. 发送请求
	resp, err := r.Client.Do(req)
	if err != nil {
		return nil, err
	}

	// 5. 自动更新 Cookies (带锁写入)
	if r.AutoCookie {
		serverCookies := resp.Cookies()
		if len(serverCookies) > 0 {
			r.mu.Lock()
			for _, c := range serverCookies {
				if c.MaxAge < 0 {
					delete(r.Cookies, c.Name)
				} else {
					r.Cookies[c.Name] = c.Value
				}
			}
			r.mu.Unlock()
		}
	}

	defer resp.Body.Close()

	// 6. 限制最大读取大小 (10MB)，防止内存溢出
	const MaxBodySize = 10 * 1024 * 1024
	limitedReader := io.LimitReader(resp.Body, MaxBodySize)
	bodyBytes, err := io.ReadAll(limitedReader)
	if err != nil {
		return nil, err
	}

	return &Response{
		Response: resp,
		body:     bodyBytes,
	}, nil
}

// ---------------------------------------------------------
// 对外 API
// ---------------------------------------------------------

// Get 发起 GET 请求
// headers: 请求头 map，不需要传 nil
func (r *Request) Get(urlStr string, headers map[string]string) (*Response, error) {
	return r.do("GET", urlStr, nil, headers)
}

// Post 发起 POST 请求
// headers: 请求头 map (如 Content-Type)，不需要传 nil
func (r *Request) Post(urlStr string, data []byte, headers map[string]string) (*Response, error) {
	return r.do("POST", urlStr, bytes.NewBuffer(data), headers)
}

// ---------------------------------------------------------
// 响应封装
// ---------------------------------------------------------

type Response struct {
	*http.Response
	body []byte
}

func (resp *Response) Text() string {
	return string(resp.body)
}
func (resp *Response) Bytes() []byte {
	return resp.body
}
func (resp *Response) Json(v interface{}) error {
	return json.Unmarshal(resp.body, v)
}
func (resp *Response) Location() string {
	u, err := resp.Response.Location()
	if err != nil {
		return ""
	}
	return u.String()
}
