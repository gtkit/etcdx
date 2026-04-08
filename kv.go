package etcdx

import (
	"context"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// KeyValue 表示 etcd 中的一个键值对，包含键、值及其元数据信息。
type KeyValue struct {
	Key            []byte
	Value          []byte
	CreateRevision int64
	ModRevision    int64
	Version        int64
	Lease          int64
}

// PutResult 表示 Put 操作的返回结果，包含原始响应、前一个键值对及当前修订版本号。
type PutResult struct {
	Response *clientv3.PutResponse
	PrevKV   *KeyValue
	Revision int64
}

// GetResult 表示 Get 操作的返回结果，包含匹配的键值对列表、总数及分页信息。
type GetResult struct {
	Response *clientv3.GetResponse
	KVs      []KeyValue
	Count    int64
	More     bool
	Revision int64
}

// DeleteResult 表示 Delete 操作的返回结果，包含被删除的键值对、删除数量及修订版本号。
type DeleteResult struct {
	Response *clientv3.DeleteResponse
	PrevKVs  []KeyValue
	Deleted  int64
	Revision int64
}

type putOptions struct {
	lease       clientv3.LeaseID
	prevKV      bool
	ignoreValue bool
	ignoreLease bool
}

type getOptions struct {
	prefix       bool
	fromKey      bool
	limit        int64
	revision     int64
	keysOnly     bool
	countOnly    bool
	serializable bool
	sortTarget   clientv3.SortTarget
	sortOrder    clientv3.SortOrder
	rangeEnd     string
}

type deleteOptions struct {
	prefix   bool
	fromKey  bool
	prevKV   bool
	rangeEnd string
}

// PutOption 是 Put 操作的可选配置函数类型。
type PutOption func(*putOptions)

// GetOption 是 Get 操作的可选配置函数类型。
type GetOption func(*getOptions)

// DeleteOption 是 Delete 操作的可选配置函数类型。
type DeleteOption func(*deleteOptions)

// WithPutLease 设置 Put 操作关联的租约 ID，键将在租约过期时自动删除。
func WithPutLease(leaseID clientv3.LeaseID) PutOption {
	return func(opts *putOptions) {
		opts.lease = leaseID
	}
}

// WithPutPrevKV 启用返回 Put 操作之前的键值对。
func WithPutPrevKV() PutOption {
	return func(opts *putOptions) {
		opts.prevKV = true
	}
}

// WithPutIgnoreValue 忽略 Put 操作中的值，仅更新键的租约等元数据。
func WithPutIgnoreValue() PutOption {
	return func(opts *putOptions) {
		opts.ignoreValue = true
	}
}

// WithPutIgnoreLease 忽略 Put 操作中的租约，仅更新键的值。
func WithPutIgnoreLease() PutOption {
	return func(opts *putOptions) {
		opts.ignoreLease = true
	}
}

// WithGetPrefix 启用前缀查询，获取所有以指定键为前缀的键值对。
func WithGetPrefix() GetOption {
	return func(opts *getOptions) {
		opts.prefix = true
	}
}

// WithGetFromKey 启用从指定键开始的范围查询，返回大于等于该键的所有键值对。
func WithGetFromKey() GetOption {
	return func(opts *getOptions) {
		opts.fromKey = true
	}
}

// WithGetLimit 设置 Get 操作返回的最大键值对数量。
func WithGetLimit(limit int64) GetOption {
	return func(opts *getOptions) {
		opts.limit = limit
	}
}

// WithGetRevision 设置 Get 操作查询的指定修订版本号。
func WithGetRevision(rev int64) GetOption {
	return func(opts *getOptions) {
		opts.revision = rev
	}
}

// WithGetKeysOnly 设置 Get 操作仅返回键，不返回值。
func WithGetKeysOnly() GetOption {
	return func(opts *getOptions) {
		opts.keysOnly = true
	}
}

// WithGetCountOnly 设置 Get 操作仅返回匹配的键值对数量，不返回实际数据。
func WithGetCountOnly() GetOption {
	return func(opts *getOptions) {
		opts.countOnly = true
	}
}

// WithGetSerializable 启用可串行化读取，允许从非 leader 节点读取数据以降低延迟。
func WithGetSerializable() GetOption {
	return func(opts *getOptions) {
		opts.serializable = true
	}
}

// WithGetSort 设置 Get 操作返回结果的排序方式，包括排序目标和排序顺序。
func WithGetSort(target clientv3.SortTarget, order clientv3.SortOrder) GetOption {
	return func(opts *getOptions) {
		opts.sortTarget = target
		opts.sortOrder = order
	}
}

// WithGetRangeEnd 设置 Get 操作的范围查询结束键。
func WithGetRangeEnd(end string) GetOption {
	return func(opts *getOptions) {
		opts.rangeEnd = end
	}
}

// WithDeletePrefix 启用前缀删除，删除所有以指定键为前缀的键值对。
func WithDeletePrefix() DeleteOption {
	return func(opts *deleteOptions) {
		opts.prefix = true
	}
}

// WithDeleteFromKey 启用从指定键开始的范围删除，删除大于等于该键的所有键值对。
func WithDeleteFromKey() DeleteOption {
	return func(opts *deleteOptions) {
		opts.fromKey = true
	}
}

// WithDeletePrevKV 启用返回删除操作之前的键值对。
func WithDeletePrevKV() DeleteOption {
	return func(opts *deleteOptions) {
		opts.prevKV = true
	}
}

// WithDeleteRangeEnd 设置 Delete 操作的范围删除结束键。
func WithDeleteRangeEnd(end string) DeleteOption {
	return func(opts *deleteOptions) {
		opts.rangeEnd = end
	}
}

// Put 将指定的键值对写入 etcd，支持通过 PutOption 配置租约、返回前一个值等选项。
func (c *Client) Put(ctx context.Context, key, value string, opts ...PutOption) (*PutResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	appliedKey, err := c.applyKey(key)
	if err != nil {
		return nil, err
	}

	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	putOpts := applyPutOptions(opts)
	start := time.Now()
	resp, err := c.raw.Put(reqCtx, appliedKey, value, putOpts.toClientv3()...)
	c.observeOp("put", start, err)
	if err != nil {
		return nil, fmt.Errorf("etcdx: put %q: %w", key, err)
	}

	result := &PutResult{
		Response: resp,
		Revision: resp.Header.Revision,
	}
	if resp.PrevKv != nil {
		prev := c.fromMVCC(resp.PrevKv)
		result.PrevKV = &prev
	}
	return result, nil
}

// Get 从 etcd 中获取指定键的值，支持通过 GetOption 配置前缀查询、排序、分页等选项。
func (c *Client) Get(ctx context.Context, key string, opts ...GetOption) (*GetResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	appliedKey, err := c.applyKey(key)
	if err != nil {
		return nil, err
	}

	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	getOpts, clientOpts, err := c.buildGetOptions(key, appliedKey, opts...)
	if err != nil {
		return nil, err
	}

	start := time.Now()
	resp, err := c.raw.Get(reqCtx, appliedKey, clientOpts...)
	c.observeOp("get", start, err)
	if err != nil {
		return nil, fmt.Errorf("etcdx: get %q: %w", key, err)
	}

	result := &GetResult{
		Response: resp,
		KVs:      c.fromMVCCSlice(resp.Kvs),
		Count:    resp.Count,
		More:     resp.More,
		Revision: resp.Header.Revision,
	}
	if getOpts.countOnly {
		result.KVs = nil
	}
	return result, nil
}

// Delete 从 etcd 中删除指定键，支持通过 DeleteOption 配置前缀删除、返回被删除的键值对等选项。
func (c *Client) Delete(ctx context.Context, key string, opts ...DeleteOption) (*DeleteResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	appliedKey, err := c.applyKey(key)
	if err != nil {
		return nil, err
	}

	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	clientOpts, err := c.buildDeleteOptions(key, appliedKey, opts...)
	if err != nil {
		return nil, err
	}

	start := time.Now()
	resp, err := c.raw.Delete(reqCtx, appliedKey, clientOpts...)
	c.observeOp("delete", start, err)
	if err != nil {
		return nil, fmt.Errorf("etcdx: delete %q: %w", key, err)
	}

	return &DeleteResult{
		Response: resp,
		PrevKVs:  c.fromMVCCSlice(resp.PrevKvs),
		Deleted:  resp.Deleted,
		Revision: resp.Header.Revision,
	}, nil
}

func applyPutOptions(opts []PutOption) putOptions {
	var out putOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	return out
}

func applyGetOptions(opts []GetOption) getOptions {
	var out getOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	return out
}

func applyDeleteOptions(opts []DeleteOption) deleteOptions {
	var out deleteOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	return out
}

func (opts putOptions) toClientv3() []clientv3.OpOption {
	out := make([]clientv3.OpOption, 0, 4)
	if opts.lease != 0 {
		out = append(out, clientv3.WithLease(opts.lease))
	}
	if opts.prevKV {
		out = append(out, clientv3.WithPrevKV())
	}
	if opts.ignoreValue {
		out = append(out, clientv3.WithIgnoreValue())
	}
	if opts.ignoreLease {
		out = append(out, clientv3.WithIgnoreLease())
	}
	return out
}

func (c *Client) buildGetOptions(key, appliedKey string, opts ...GetOption) (getOptions, []clientv3.OpOption, error) {
	if key == "" || appliedKey == "" {
		return getOptions{}, nil, fmt.Errorf("%w: key must not be empty", ErrEmptyKey)
	}

	out := applyGetOptions(opts)

	if out.prefix && out.rangeEnd != "" {
		return getOptions{}, nil, fmt.Errorf("%w: get options prefix and range end are mutually exclusive", ErrInvalidConfig)
	}
	if out.fromKey && out.rangeEnd != "" {
		return getOptions{}, nil, fmt.Errorf("%w: get options from key and range end are mutually exclusive", ErrInvalidConfig)
	}

	clientOpts := make([]clientv3.OpOption, 0, 8)

	if out.prefix {
		clientOpts = append(clientOpts, clientv3.WithPrefix())
	}
	if out.limit > 0 {
		clientOpts = append(clientOpts, clientv3.WithLimit(out.limit))
	}
	if out.revision > 0 {
		clientOpts = append(clientOpts, clientv3.WithRev(out.revision))
	}
	if out.keysOnly {
		clientOpts = append(clientOpts, clientv3.WithKeysOnly())
	}
	if out.countOnly {
		clientOpts = append(clientOpts, clientv3.WithCountOnly())
	}
	if out.serializable {
		clientOpts = append(clientOpts, clientv3.WithSerializable())
	}
	if out.sortTarget != 0 || out.sortOrder != 0 {
		clientOpts = append(clientOpts, clientv3.WithSort(out.sortTarget, out.sortOrder))
	}
	if out.fromKey || out.rangeEnd != "" {
		end, err := c.applyRangeEnd(key, false, out.rangeEnd, out.fromKey)
		if err != nil {
			return getOptions{}, nil, err
		}
		if out.fromKey && c.cfg.Namespace == "" && out.rangeEnd == "" {
			clientOpts = append(clientOpts, clientv3.WithFromKey())
		} else {
			clientOpts = append(clientOpts, clientv3.WithRange(end))
		}
	}

	return out, clientOpts, nil
}

func (c *Client) buildDeleteOptions(key, appliedKey string, opts ...DeleteOption) ([]clientv3.OpOption, error) {
	if key == "" || appliedKey == "" {
		return nil, fmt.Errorf("%w: key must not be empty", ErrEmptyKey)
	}

	out := applyDeleteOptions(opts)

	if out.prefix && out.rangeEnd != "" {
		return nil, fmt.Errorf("%w: delete options prefix and range end are mutually exclusive", ErrInvalidConfig)
	}
	if out.fromKey && out.rangeEnd != "" {
		return nil, fmt.Errorf("%w: delete options from key and range end are mutually exclusive", ErrInvalidConfig)
	}

	clientOpts := make([]clientv3.OpOption, 0, 4)

	if out.prefix {
		clientOpts = append(clientOpts, clientv3.WithPrefix())
	}
	if out.prevKV {
		clientOpts = append(clientOpts, clientv3.WithPrevKV())
	}
	if out.fromKey || out.rangeEnd != "" {
		end, err := c.applyRangeEnd(key, false, out.rangeEnd, out.fromKey)
		if err != nil {
			return nil, err
		}
		if out.fromKey && c.cfg.Namespace == "" && out.rangeEnd == "" {
			clientOpts = append(clientOpts, clientv3.WithFromKey())
		} else {
			clientOpts = append(clientOpts, clientv3.WithRange(end))
		}
	}
	return clientOpts, nil
}

func (c *Client) fromMVCC(kv *mvccpb.KeyValue) KeyValue {
	if kv == nil {
		return KeyValue{}
	}
	return KeyValue{
		Key:            slices.Clone(c.stripKeyValue(kv.Key)),
		Value:          slices.Clone(kv.Value),
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
		Lease:          int64(kv.Lease),
	}
}

func (c *Client) fromMVCCSlice(kvs []*mvccpb.KeyValue) []KeyValue {
	if len(kvs) == 0 {
		return nil
	}
	out := make([]KeyValue, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, c.fromMVCC(kv))
	}
	return out
}
