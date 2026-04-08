package etcdx

import (
	"context"
	"fmt"
	"strings"
)

func normalizeNamespace(namespace string) string {
	if namespace == "" || namespace == "/" {
		return ""
	}

	parts := strings.Split(namespace, "/")
	filtered := parts[:0]
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		filtered = append(filtered, part)
	}
	if len(filtered) == 0 {
		return ""
	}

	return "/" + strings.Join(filtered, "/")
}

func (c *Client) applyKey(key string) (string, error) {
	if key == "" {
		return "", ErrEmptyKey
	}
	if c == nil || c.cfg.Namespace == "" {
		return key, nil
	}
	if strings.HasPrefix(key, "/") {
		return c.cfg.Namespace + key, nil
	}
	return c.cfg.Namespace + "/" + key, nil
}

func (c *Client) stripKey(key string) string {
	if c == nil || c.cfg.Namespace == "" {
		return key
	}
	prefix := c.cfg.Namespace + "/"
	if strings.HasPrefix(key, prefix) {
		return strings.TrimPrefix(key, prefix)
	}
	if key == c.cfg.Namespace {
		return ""
	}
	return key
}

func (c *Client) applyRangeEnd(key string, prefix bool, rangeEnd string, fromKey bool) (string, error) {
	switch {
	case prefix:
		applied, err := c.applyKey(key)
		if err != nil {
			return "", err
		}
		return clientPrefixRangeEnd(applied), nil
	case fromKey:
		if _, err := c.applyKey(key); err != nil {
			return "", err
		}
		if c != nil && c.cfg.Namespace != "" {
			return clientPrefixRangeEnd(c.cfg.Namespace + "/"), nil
		}
		return "\x00", nil
	case rangeEnd != "":
		return c.applyKey(rangeEnd)
	default:
		return "", nil
	}
}

func clientPrefixRangeEnd(prefix string) string {
	return string(getPrefixRangeEnd([]byte(prefix)))
}

func getPrefixRangeEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return []byte{0}
}

func (c *Client) stripKeyValue(key []byte) []byte {
	return []byte(c.stripKey(string(key)))
}

func (c *Client) validateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: key must not be empty", ErrEmptyKey)
	}
	return nil
}

// NamespacedKey 将命名空间前缀拼接到键上，并正确处理分隔符。
// 此函数导出供子包（lock、election、registry）使用。
func NamespacedKey(namespace, key string) string {
	if namespace == "" {
		return key
	}
	if strings.HasPrefix(key, "/") {
		return namespace + key
	}
	return namespace + "/" + key
}

// StripNamespace 从键中移除命名空间前缀。
// 此函数导出供子包（lock、election、registry）使用。
func StripNamespace(namespace, key string) string {
	if namespace == "" {
		return key
	}
	prefix := namespace + "/"
	if strings.HasPrefix(key, prefix) {
		return strings.TrimPrefix(key, prefix)
	}
	return key
}

// DoneChan 返回上下文的 Done 通道，如果 ctx 为 nil 则返回 nil。
// 此函数导出供子包（lock、election、registry）使用。
func DoneChan(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}
