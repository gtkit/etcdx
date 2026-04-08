package etcdx

import (
	"context"
	"fmt"
	"slices"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type KeyValue struct {
	Key            []byte
	Value          []byte
	CreateRevision int64
	ModRevision    int64
	Version        int64
	Lease          int64
}

type PutResult struct {
	Response *clientv3.PutResponse
	PrevKV   *KeyValue
	Revision int64
}

type GetResult struct {
	Response *clientv3.GetResponse
	KVs      []KeyValue
	Count    int64
	More     bool
	Revision int64
}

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

type PutOption func(*putOptions)
type GetOption func(*getOptions)
type DeleteOption func(*deleteOptions)

func WithPutLease(leaseID clientv3.LeaseID) PutOption {
	return func(opts *putOptions) {
		opts.lease = leaseID
	}
}

func WithPutPrevKV() PutOption {
	return func(opts *putOptions) {
		opts.prevKV = true
	}
}

func WithPutIgnoreValue() PutOption {
	return func(opts *putOptions) {
		opts.ignoreValue = true
	}
}

func WithPutIgnoreLease() PutOption {
	return func(opts *putOptions) {
		opts.ignoreLease = true
	}
}

func WithGetPrefix() GetOption {
	return func(opts *getOptions) {
		opts.prefix = true
	}
}

func WithGetFromKey() GetOption {
	return func(opts *getOptions) {
		opts.fromKey = true
	}
}

func WithGetLimit(limit int64) GetOption {
	return func(opts *getOptions) {
		opts.limit = limit
	}
}

func WithGetRevision(rev int64) GetOption {
	return func(opts *getOptions) {
		opts.revision = rev
	}
}

func WithGetKeysOnly() GetOption {
	return func(opts *getOptions) {
		opts.keysOnly = true
	}
}

func WithGetCountOnly() GetOption {
	return func(opts *getOptions) {
		opts.countOnly = true
	}
}

func WithGetSerializable() GetOption {
	return func(opts *getOptions) {
		opts.serializable = true
	}
}

func WithGetSort(target clientv3.SortTarget, order clientv3.SortOrder) GetOption {
	return func(opts *getOptions) {
		opts.sortTarget = target
		opts.sortOrder = order
	}
}

func WithGetRangeEnd(end string) GetOption {
	return func(opts *getOptions) {
		opts.rangeEnd = end
	}
}

func WithDeletePrefix() DeleteOption {
	return func(opts *deleteOptions) {
		opts.prefix = true
	}
}

func WithDeleteFromKey() DeleteOption {
	return func(opts *deleteOptions) {
		opts.fromKey = true
	}
}

func WithDeletePrevKV() DeleteOption {
	return func(opts *deleteOptions) {
		opts.prevKV = true
	}
}

func WithDeleteRangeEnd(end string) DeleteOption {
	return func(opts *deleteOptions) {
		opts.rangeEnd = end
	}
}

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
	resp, err := c.raw.Put(reqCtx, appliedKey, value, putOpts.toClientv3()...)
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

	resp, err := c.raw.Get(reqCtx, appliedKey, clientOpts...)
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

	resp, err := c.raw.Delete(reqCtx, appliedKey, clientOpts...)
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
	out := applyGetOptions(opts)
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
	if out.prefix && out.rangeEnd != "" {
		return getOptions{}, nil, fmt.Errorf("%w: get options prefix and range end are mutually exclusive", ErrInvalidConfig)
	}
	if out.fromKey && out.rangeEnd != "" {
		return getOptions{}, nil, fmt.Errorf("%w: get options from key and range end are mutually exclusive", ErrInvalidConfig)
	}
	if key == "" || appliedKey == "" {
		return getOptions{}, nil, fmt.Errorf("%w: key must not be empty", ErrEmptyKey)
	}

	return out, clientOpts, nil
}

func (c *Client) buildDeleteOptions(key, appliedKey string, opts ...DeleteOption) ([]clientv3.OpOption, error) {
	out := applyDeleteOptions(opts)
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
	if out.prefix && out.rangeEnd != "" {
		return nil, fmt.Errorf("%w: delete options prefix and range end are mutually exclusive", ErrInvalidConfig)
	}
	if out.fromKey && out.rangeEnd != "" {
		return nil, fmt.Errorf("%w: delete options from key and range end are mutually exclusive", ErrInvalidConfig)
	}
	if key == "" || appliedKey == "" {
		return nil, fmt.Errorf("%w: key must not be empty", ErrEmptyKey)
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
