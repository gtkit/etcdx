package etcdx

import (
	"context"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// TxnCmp 表示事务中的一个比较条件，用于构建事务的 If 子句。
type TxnCmp struct {
	build func(*Client) (clientv3.Cmp, error)
}

// TxnOp 表示事务中的一个操作，用于构建事务的 Then 或 Else 子句。
type TxnOp struct {
	build func(*Client) (clientv3.Op, error)
}

// TxnBuilder 是事务构建器，提供链式调用接口来组装 etcd 事务。
type TxnBuilder struct {
	client  *Client
	ctx     context.Context
	cmps    []TxnCmp
	thenOps []TxnOp
	elseOps []TxnOp
}

// TxnResult 表示事务的执行结果。
type TxnResult struct {
	Response  *clientv3.TxnResponse
	Succeeded bool
	Revision  int64
}

// Txn 创建一个新的事务构建器，用于在指定上下文中构建和执行 etcd 事务。
func (c *Client) Txn(ctx context.Context) *TxnBuilder {
	return &TxnBuilder{
		client: c,
		ctx:    ctx,
	}
}

// If 添加一个或多个比较条件到事务中，所有条件都满足时执行 Then 操作，否则执行 Else 操作。
func (b *TxnBuilder) If(cmps ...TxnCmp) *TxnBuilder {
	b.cmps = append(b.cmps, cmps...)
	return b
}

// Then 添加一个或多个操作，当所有 If 条件都满足时执行这些操作。
func (b *TxnBuilder) Then(ops ...TxnOp) *TxnBuilder {
	b.thenOps = append(b.thenOps, ops...)
	return b
}

// Else 添加一个或多个操作，当 If 条件不满足时执行这些操作。
func (b *TxnBuilder) Else(ops ...TxnOp) *TxnBuilder {
	b.elseOps = append(b.elseOps, ops...)
	return b
}

// Commit 提交并执行事务，返回事务执行结果。
func (b *TxnBuilder) Commit() (*TxnResult, error) {
	if b == nil || b.client == nil {
		return nil, ErrClosed
	}
	if err := b.client.ensureOpen(); err != nil {
		return nil, err
	}

	reqCtx, cancel, err := b.client.withRequestTimeout(b.ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	cmps := make([]clientv3.Cmp, 0, len(b.cmps))
	for _, cmp := range b.cmps {
		built, err := cmp.build(b.client)
		if err != nil {
			return nil, err
		}
		cmps = append(cmps, built)
	}

	thenOps := make([]clientv3.Op, 0, len(b.thenOps))
	for _, op := range b.thenOps {
		built, err := op.build(b.client)
		if err != nil {
			return nil, err
		}
		thenOps = append(thenOps, built)
	}

	elseOps := make([]clientv3.Op, 0, len(b.elseOps))
	for _, op := range b.elseOps {
		built, err := op.build(b.client)
		if err != nil {
			return nil, err
		}
		elseOps = append(elseOps, built)
	}

	start := time.Now()
	resp, err := b.client.raw.Txn(reqCtx).If(cmps...).Then(thenOps...).Else(elseOps...).Commit()
	b.client.observeOp("txn", start, err)
	if err != nil {
		return nil, fmt.Errorf("etcdx: commit txn: %w", err)
	}

	return &TxnResult{
		Response:  resp,
		Succeeded: resp.Succeeded,
		Revision:  resp.Header.Revision,
	}, nil
}

// CompareValue 创建一个比较键值的事务条件，operator 为比较运算符（如 "=", "!=", "<", ">"）。
func CompareValue(key, operator, value string) TxnCmp {
	return TxnCmp{
		build: func(c *Client) (clientv3.Cmp, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Cmp{}, err
			}
			return clientv3.Compare(clientv3.Value(appliedKey), operator, value), nil
		},
	}
}

// CompareVersion 创建一个比较键版本号的事务条件。
func CompareVersion(key, operator string, value int64) TxnCmp {
	return TxnCmp{
		build: func(c *Client) (clientv3.Cmp, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Cmp{}, err
			}
			return clientv3.Compare(clientv3.Version(appliedKey), operator, value), nil
		},
	}
}

// CompareCreateRevision 创建一个比较键创建版本的事务条件。
func CompareCreateRevision(key, operator string, value int64) TxnCmp {
	return TxnCmp{
		build: func(c *Client) (clientv3.Cmp, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Cmp{}, err
			}
			return clientv3.Compare(clientv3.CreateRevision(appliedKey), operator, value), nil
		},
	}
}

// CompareModRevision 创建一个比较键修改版本的事务条件。
func CompareModRevision(key, operator string, value int64) TxnCmp {
	return TxnCmp{
		build: func(c *Client) (clientv3.Cmp, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Cmp{}, err
			}
			return clientv3.Compare(clientv3.ModRevision(appliedKey), operator, value), nil
		},
	}
}

// CompareLease 创建一个比较键关联租约 ID 的事务条件。
func CompareLease(key, operator string, leaseID clientv3.LeaseID) TxnCmp {
	return TxnCmp{
		build: func(c *Client) (clientv3.Cmp, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Cmp{}, err
			}
			return clientv3.Compare(clientv3.LeaseValue(appliedKey), operator, int64(leaseID)), nil
		},
	}
}

// RawCmp 将原始的 clientv3.Cmp 包装为 TxnCmp，用于直接使用底层比较条件。
func RawCmp(cmp clientv3.Cmp) TxnCmp {
	return TxnCmp{
		build: func(*Client) (clientv3.Cmp, error) {
			return cmp, nil
		},
	}
}

// OpPut 创建一个用于事务的写入操作。
func OpPut(key, value string, opts ...PutOption) TxnOp {
	return TxnOp{
		build: func(c *Client) (clientv3.Op, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Op{}, err
			}
			return clientv3.OpPut(appliedKey, value, applyPutOptions(opts).toClientv3()...), nil
		},
	}
}

// OpGet 创建一个用于事务的读取操作。
func OpGet(key string, opts ...GetOption) TxnOp {
	return TxnOp{
		build: func(c *Client) (clientv3.Op, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Op{}, err
			}
			_, clientOpts, err := c.buildGetOptions(key, appliedKey, opts...)
			if err != nil {
				return clientv3.Op{}, err
			}
			return clientv3.OpGet(appliedKey, clientOpts...), nil
		},
	}
}

// OpDelete 创建一个用于事务的删除操作。
func OpDelete(key string, opts ...DeleteOption) TxnOp {
	return TxnOp{
		build: func(c *Client) (clientv3.Op, error) {
			appliedKey, err := c.applyKey(key)
			if err != nil {
				return clientv3.Op{}, err
			}
			clientOpts, err := c.buildDeleteOptions(key, appliedKey, opts...)
			if err != nil {
				return clientv3.Op{}, err
			}
			return clientv3.OpDelete(appliedKey, clientOpts...), nil
		},
	}
}

// RawOp 将原始的 clientv3.Op 包装为 TxnOp，用于直接使用底层操作。
func RawOp(op clientv3.Op) TxnOp {
	return TxnOp{
		build: func(*Client) (clientv3.Op, error) {
			return op, nil
		},
	}
}
