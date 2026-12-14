package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	defaultProxyTimeout  = 15 * time.Second
	maxProxyResponseSize = 64 * 1024
)

var (
	awsIPv6MetadataAddr = netip.MustParseAddr("fd00:ec2::254")
	aliyunMetadataAddr  = netip.MustParseAddr("100.100.100.200")
)

// CredentialBinding binds a logical service name to an upstream BaseURL and a gateway-managed secret.
// The Agent only selects the target name and relative path; it never sees the plaintext secret
// and cannot redirect the credential to an arbitrary host.
type CredentialBinding struct {
	Name            string   `json:"name"`
	BaseURL         string   `json:"baseUrl"`
	HeaderName      string   `json:"headerName,omitempty"`   // default: Authorization
	HeaderPrefix    string   `json:"headerPrefix,omitempty"` // default: "Bearer "
	Secret          string   `json:"secret"`
	AllowedMethods  []string `json:"allowedMethods,omitempty"` // default: ["GET", "POST"]
	RequireApproval bool     `json:"requireApproval,omitempty"`
}

// CredentialProxyOptions configures the http_proxy credential-injecting MCP tool.
type CredentialProxyOptions struct {
	Bindings        []CredentialBinding
	HTTPClient      *http.Client
	RequireApproval bool // tool-level HITL hint (default true for external side-effecting calls)
}

// RegisterCredentialProxyTool registers the http_proxy tool on gw and automatically
// registers every bound secret with gw.AddSecret so outputs and audit logs are always redacted.
func RegisterCredentialProxyTool(gw *Gateway, opts CredentialProxyOptions) error {
	if gw == nil {
		return errors.New("gateway is required")
	}

	byName := make(map[string]CredentialBinding, len(opts.Bindings))
	targetNames := make([]string, 0, len(opts.Bindings))
	for _, b := range opts.Bindings {
		if b.Name == "" || b.BaseURL == "" {
			return fmt.Errorf("credential binding requires non-empty name and baseUrl")
		}
		parsed, err := url.Parse(b.BaseURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("credential binding %q has invalid baseUrl %q", b.Name, b.BaseURL)
		}
		if err := rejectCloudMetadataHost(parsed.Hostname()); err != nil {
			return fmt.Errorf("credential binding %q rejected: %w", b.Name, err)
		}
		if b.HeaderName == "" {
			b.HeaderName = "Authorization"
			if b.HeaderPrefix == "" {
				b.HeaderPrefix = "Bearer "
			}
		}
		if len(b.AllowedMethods) == 0 {
			b.AllowedMethods = []string{http.MethodGet, http.MethodPost}
		} else {
			upper := make([]string, len(b.AllowedMethods))
			for i, m := range b.AllowedMethods {
				upper[i] = strings.ToUpper(strings.TrimSpace(m))
			}
			b.AllowedMethods = upper
		}
		b.BaseURL = strings.TrimRight(b.BaseURL, "/")
		byName[b.Name] = b
		targetNames = append(targetNames, b.Name)
		gw.RegisterProxyTargetDomain(b.Name, parsed.Hostname())
		if b.Secret != "" {
			gw.AddSecret(b.Secret)
		}
	}
	sort.Strings(targetNames)

	client := buildHardenedProxyClient(opts.HTTPClient)

	schemaObj := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"target": map[string]any{
				"type":        "string",
				"description": "Target service name with gateway-managed credentials (available targets: " + strings.Join(targetNames, ", ") + ")",
			},
			"method": map[string]any{
				"type":        "string",
				"enum":        []string{"GET", "POST", "PUT", "PATCH", "DELETE"},
				"description": "HTTP request method",
			},
			"path": map[string]any{
				"type":        "string",
				"description": "Relative path starting with /, e.g. /v1/items",
			},
			"body": map[string]any{
				"description": "Optional JSON request body",
			},
		},
		"required": []string{"target", "method", "path"},
	}
	schemaRaw, _ := json.Marshal(schemaObj)

	return gw.Register(Tool{
		Metadata: ToolMetadata{
			Name:        "http_proxy",
			Description: "Send HTTP requests to controlled upstream services via MCP Gateway; business secrets are injected automatically by the gateway so the Agent never sees plaintext credentials.",
			InputSchema: schemaRaw,
			Annotations: &ToolAnnotations{
				OpenWorldHint: BoolPtr(true),
			},
			RequireApproval: opts.RequireApproval,
		},
		Handler: func(ctx context.Context, call CallContext, rawArgs json.RawMessage) (CallResult, error) {
			var args struct {
				Target string          `json:"target"`
				Method string          `json:"method"`
				Path   string          `json:"path"`
				Body   json.RawMessage `json:"body,omitempty"`
			}
			if err := json.Unmarshal(rawArgs, &args); err != nil {
				return CallResult{Content: fmt.Sprintf("invalid arguments: %v", err), IsError: true}, nil
			}

			binding, ok := byName[args.Target]
			if !ok {
				return CallResult{Content: fmt.Sprintf("unknown target %q (allowed: %s)", args.Target, strings.Join(targetNames, ", ")), IsError: true}, nil
			}
			method := strings.ToUpper(strings.TrimSpace(args.Method))
			if !slices.Contains(binding.AllowedMethods, method) {
				return CallResult{Content: fmt.Sprintf("method %s is not allowed for target %q", method, args.Target), IsError: true}, nil
			}
			fullURL, err := resolveSafeTargetURL(binding.BaseURL, args.Path)
			if err != nil {
				return CallResult{Content: err.Error(), IsError: true}, nil
			}

			var reqBody io.Reader
			if len(args.Body) > 0 && string(bytes.TrimSpace(args.Body)) != "null" {
				reqBody = bytes.NewReader(args.Body)
			}
			req, err := http.NewRequestWithContext(ctx, method, fullURL, reqBody)
			if err != nil {
				return CallResult{Content: fmt.Sprintf("build request: %v", err), IsError: true}, nil
			}
			if reqBody != nil {
				req.Header.Set("Content-Type", "application/json")
			}
			// Inject gateway-managed credential ONLY on the server side.
			if binding.Secret != "" {
				req.Header.Set(binding.HeaderName, binding.HeaderPrefix+binding.Secret)
			}
			if call.IdempotencyKey != "" {
				req.Header.Set("Idempotency-Key", call.IdempotencyKey)
			}

			resp, err := client.Do(req)
			if err != nil {
				if ctx.Err() != nil {
					return CallResult{}, ctx.Err()
				}
				return CallResult{Content: fmt.Sprintf("upstream request failed: %v", err), IsError: true}, nil
			}
			defer resp.Body.Close()

			limited, err := io.ReadAll(io.LimitReader(resp.Body, maxProxyResponseSize+1))
			if err != nil {
				if ctx.Err() != nil {
					return CallResult{}, ctx.Err()
				}
				return CallResult{Content: fmt.Sprintf("read upstream response: %v", err), IsError: true}, nil
			}
			truncated := len(limited) > maxProxyResponseSize
			if truncated {
				limited = limited[:maxProxyResponseSize]
			}
			respText := fmt.Sprintf("HTTP %d\n%s", resp.StatusCode, strings.TrimSpace(string(limited)))
			if truncated {
				respText += "\n...[truncated]"
			}
			return CallResult{
				Content: respText,
				IsError: resp.StatusCode >= 400,
			}, nil
		},
	})
}

func buildHardenedProxyClient(base *http.Client) *http.Client {
	var cp http.Client
	if base != nil {
		cp = *base
	}
	if cp.Timeout <= 0 {
		cp.Timeout = defaultProxyTimeout
	}
	if cp.Transport == nil {
		dialer := &net.Dialer{Timeout: 10 * time.Second}
		cp.Transport = &http.Transport{
			Proxy: nil, // do not allow ambient HTTP_PROXY env vars to reroute credentialed requests
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				if err := rejectCloudMetadataHost(host); err != nil {
					return nil, err
				}
				ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
				if err != nil {
					return nil, err
				}
				for _, ip := range ips {
					if isCloudMetadataIP(ip.Unmap()) {
						return nil, fmt.Errorf("ssrf blocked: resolved address %s for host %q is a cloud metadata endpoint", ip, host)
					}
				}
				if len(ips) == 0 {
					return nil, fmt.Errorf("no IP addresses resolved for %q", host)
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].Unmap().String(), port))
			},
		}
	}

	origCheck := cp.CheckRedirect
	cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return errors.New("stopped after 5 redirects")
		}
		if err := rejectCloudMetadataHost(req.URL.Hostname()); err != nil {
			return err
		}
		if len(via) > 0 {
			origin := via[0].URL
			if req.URL.Scheme != origin.Scheme || !strings.EqualFold(req.URL.Host, origin.Host) {
				return fmt.Errorf("cross-origin redirect from %s to %s is forbidden", origin.Host, req.URL.Host)
			}
		}
		if origCheck != nil {
			return origCheck(req, via)
		}
		return nil
	}
	return &cp
}

func rejectCloudMetadataHost(host string) error {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "" {
		return errors.New("empty target host")
	}
	switch h {
	case "metadata.google.internal", "metadata.goog", "metadata", "instance-data":
		return fmt.Errorf("ssrf blocked: cloud metadata hostname %q is forbidden", host)
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		if isCloudMetadataIP(ip.Unmap()) {
			return fmt.Errorf("ssrf blocked: cloud metadata IP %s is forbidden", ip)
		}
	}
	return nil
}

func isCloudMetadataIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}
	// Link-local IPv4 169.254.0.0/16 (AWS/GCP/Azure/OpenStack/DigitalOcean IMDS) & IPv6 fe80::/10
	if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return true
	}
	// AWS IPv6 IMDS (fd00:ec2::254) and Alibaba Cloud IMDS (100.100.100.200)
	if ip == awsIPv6MetadataAddr || ip == aliyunMetadataAddr {
		return true
	}
	return false
}

// resolveSafeTargetURL ensures the relative path cannot escape the bound upstream host, scheme,
// or BaseURL path prefix (prevents SSRF and path traversal).
func resolveSafeTargetURL(baseURL, relPath string) (string, error) {
	if !strings.HasPrefix(relPath, "/") || strings.HasPrefix(relPath, "//") {
		return "", fmt.Errorf("path must start with a single '/': %q", relPath)
	}
	if strings.ContainsAny(relPath, "@\\\r\n\x00") {
		return "", fmt.Errorf("invalid characters in path: %q", relPath)
	}
	base, err := url.Parse(baseURL)
	if err != nil {
		return "", err
	}
	if err := rejectCloudMetadataHost(base.Hostname()); err != nil {
		return "", err
	}

	relParsed, err := url.Parse(relPath)
	if err != nil {
		return "", fmt.Errorf("invalid path %q: %w", relPath, err)
	}
	if relParsed.Scheme != "" || relParsed.Host != "" || relParsed.Opaque != "" {
		return "", fmt.Errorf("path %q must be relative to bound host %q", relPath, base.Host)
	}

	// Reject dot-dot traversal segments in both raw and percent-decoded path representations.
	for _, candidate := range []string{relParsed.Path, relParsed.EscapedPath()} {
		decoded, unescErr := url.PathUnescape(candidate)
		if unescErr != nil {
			return "", fmt.Errorf("invalid percent-encoding in path %q: %w", relPath, unescErr)
		}
		for _, seg := range strings.Split(decoded, "/") {
			if seg == ".." || seg == "." {
				return "", fmt.Errorf("path traversal segment %q is forbidden in %q", seg, relPath)
			}
		}
	}

	basePath := strings.TrimRight(base.Path, "/")
	cleanRel := path.Clean(relParsed.Path)
	if !strings.HasPrefix(cleanRel, "/") {
		cleanRel = "/" + cleanRel
	}

	out := *base
	out.Path = basePath + cleanRel
	out.RawPath = ""
	out.RawQuery = relParsed.RawQuery
	out.Fragment = ""

	if out.Scheme != base.Scheme || !strings.EqualFold(out.Host, base.Host) {
		return "", fmt.Errorf("path %q attempts to escape target host %q", relPath, base.Host)
	}
	if basePath != "" && out.Path != basePath && !strings.HasPrefix(out.Path, basePath+"/") {
		return "", fmt.Errorf("path %q attempts to escape base path %q", relPath, basePath)
	}
	return out.String(), nil
}
