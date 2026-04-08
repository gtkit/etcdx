package etcdx

import (
	"context"
	"fmt"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type TxnCmp struct {
	build func(*Client) (clientv3.Cmp, error)
}

type TxnOp struct {
	build func(*Client) (clientv3.Op, error)
}

type TxnBuilder struct {
	client  *Client
	ctx     context.Context
	cmps    []TxnCmp
	thenOps []TxnOp
	elseOps []TxnOp
}

type TxnResult struct {
	Response  *clientv3.TxnResponse
	Succeeded bool
	Revision  int64
}

func (c *Client) Txn(ctx context.Context) *TxnBuilder {
	return &TxnBuilder{
		client: c,
		ctx:    ctx,
	}
}

func (b *TxnBuilder) If(cmps ...TxnCmp) *TxnBuilder {
	b.cmps = append(b.cmps, cmps...)
	return b
}

func (b *TxnBuilder) Then(ops ...TxnOp) *TxnBuilder {
	b.thenOps = append(b.thenOps, ops...)
	return b
}

func (b *TxnBuilder) Else(ops ...TxnOp) *TxnBuilder {
	b.elseOps = append(b.elseOps, ops...)
	return b
}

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

	resp, err := b.client.raw.Txn(reqCtx).If(cmps...).Then(thenOps...).Else(elseOps...).Commit()
	if err != nil {
		return nil, fmt.Errorf("etcdx: commit txn: %w", err)
	}

	return &TxnResult{
		Response:  resp,
		Succeeded: resp.Succeeded,
		Revision:  resp.Header.Revision,
	}, nil
}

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

func RawCmp(cmp clientv3.Cmp) TxnCmp {
	return TxnCmp{
		build: func(*Client) (clientv3.Cmp, error) {
			return cmp, nil
		},
	}
}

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

func RawOp(op clientv3.Op) TxnOp {
	return TxnOp{
		build: func(*Client) (clientv3.Op, error) {
			return op, nil
		},
	}
}
