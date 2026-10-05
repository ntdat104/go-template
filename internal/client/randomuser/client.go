// Package randomuser is a typed client for https://randomuser.me (the Feign client equivalent).
package randomuser

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/ntdat104/go-template/internal/apperr"
)

type Client struct {
	http    *http.Client
	baseURL *url.URL
}

func New(httpClient *http.Client, baseURL string) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("randomuser: base url: %w", err)
	}
	return &Client{http: httpClient, baseURL: u}, nil
}

// Generate calls GET /api and returns the raw JSON document.
func (c *Client) Generate(ctx context.Context) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL.JoinPath("/api").String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, apperr.Wrap(err, apperr.HTTPConnectionError)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return nil, apperr.Wrap(fmt.Errorf("randomuser: status %d: %s", resp.StatusCode, body), apperr.ExternalServiceError)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, apperr.Wrap(fmt.Errorf("randomuser: decode: %w", err), apperr.ExternalServiceError)
	}
	return out, nil
}
