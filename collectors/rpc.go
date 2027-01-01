package collectors

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Head struct {
	Number     uint64    `json:"number"`
	Hash       string    `json:"hash"`
	ParentHash string    `json:"parent_hash,omitempty"`
	StateRoot  string    `json:"state_root"`
	Timestamp  time.Time `json:"timestamp"`
}

type RPCClient struct {
	url        string
	httpClient *http.Client
}

func NewRPCClient(url string, timeout time.Duration) *RPCClient {
	return &RPCClient{
		url:        url,
		httpClient: &http.Client{Timeout: timeout},
	}
}

func (c *RPCClient) LatestHead(ctx context.Context) (Head, error) {
	result, err := c.CallRaw(ctx, "eth_getBlockByNumber", []any{"latest", false})
	if err != nil {
		return Head{}, err
	}
	if len(result) == 0 || bytes.Equal(result, []byte("null")) {
		return Head{}, fmt.Errorf("JSON-RPC response has no latest block")
	}

	var block struct {
		Number     string `json:"number"`
		Hash       string `json:"hash"`
		ParentHash string `json:"parentHash"`
		StateRoot  string `json:"stateRoot"`
		Timestamp  string `json:"timestamp"`
	}
	if err := json.Unmarshal(result, &block); err != nil {
		return Head{}, fmt.Errorf("decode latest block: %w", err)
	}
	number, err := parseQuantity(block.Number)
	if err != nil {
		return Head{}, fmt.Errorf("parse block number: %w", err)
	}
	timestamp, err := parseQuantity(block.Timestamp)
	if err != nil {
		return Head{}, fmt.Errorf("parse block timestamp: %w", err)
	}
	if block.Hash == "" || block.StateRoot == "" {
		return Head{}, fmt.Errorf("latest block is missing its hash or state root")
	}

	return Head{
		Number:     number,
		Hash:       block.Hash,
		ParentHash: block.ParentHash,
		StateRoot:  block.StateRoot,
		Timestamp:  time.Unix(int64(timestamp), 0).UTC(),
	}, nil
}

func (c *RPCClient) CallRaw(ctx context.Context, method string, params any) (json.RawMessage, error) {
	requestBody, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
		"id":      1,
	})
	if err != nil {
		return nil, fmt.Errorf("encode JSON-RPC request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(requestBody))
	if err != nil {
		return nil, fmt.Errorf("create JSON-RPC request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send JSON-RPC request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("JSON-RPC endpoint returned HTTP %s", resp.Status)
	}

	var envelope struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode JSON-RPC response: %w", err)
	}
	if envelope.Error != nil {
		return nil, fmt.Errorf("JSON-RPC error %d: %s", envelope.Error.Code, envelope.Error.Message)
	}
	if len(envelope.Result) == 0 {
		return nil, fmt.Errorf("JSON-RPC response has no result for %s", method)
	}
	return envelope.Result, nil
}

func parseQuantity(value string) (uint64, error) {
	if !strings.HasPrefix(value, "0x") || len(value) == 2 {
		return 0, fmt.Errorf("invalid hexadecimal quantity %q", value)
	}
	number, err := strconv.ParseUint(value[2:], 16, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid hexadecimal quantity %q: %w", value, err)
	}
	return number, nil
}
