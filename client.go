package cronsun

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	client "go.etcd.io/etcd/client/v3"

	"github.com/shunfei/cronsun/conf"
)

var DefalutClient *Client

type Client struct {
	*client.Client

	reqTimeout time.Duration
}

func NewClient(cfg *conf.Conf) (c *Client, err error) {
	cli, err := client.New(cfg.Etcd.Copy())
	if err != nil {
		return
	}

	c = &Client{
		Client: cli,

		reqTimeout: time.Duration(cfg.ReqTimeout) * time.Second,
	}
	return
}

func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}

	var cancel context.CancelFunc
	if c.reqTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, c.reqTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}

	etcdCtx := &etcdTimeoutContext{}
	etcdCtx.Context = ctx
	etcdCtx.etcdEndpoints = c.Endpoints()
	return etcdCtx, cancel
}

func (c *Client) PutCtx(ctx context.Context, key, val string, opts ...client.OpOption) (*client.PutResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.Client.Put(ctx, key, val, opts...)
}

func (c *Client) Put(key, val string, opts ...client.OpOption) (*client.PutResponse, error) {
	return c.PutCtx(context.Background(), key, val, opts...)
}

func (c *Client) PutWithModRevCtx(ctx context.Context, key, val string, rev int64) (*client.PutResponse, error) {
	if rev == 0 {
		return c.PutCtx(ctx, key, val)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	tresp, err := c.Client.Txn(ctx).
		If(client.Compare(client.ModRevision(key), "=", rev)).
		Then(client.OpPut(key, val)).
		Commit()
	if err != nil {
		return nil, err
	}

	if !tresp.Succeeded {
		return nil, ErrValueMayChanged
	}

	if len(tresp.Responses) == 0 {
		return nil, errors.New("empty txn response")
	}

	resp := client.PutResponse(*tresp.Responses[0].GetResponsePut())
	resp.Header = tresp.Header
	return &resp, nil
}

func (c *Client) PutWithModRev(key, val string, rev int64) (*client.PutResponse, error) {
	return c.PutWithModRevCtx(context.Background(), key, val, rev)
}

func (c *Client) GetCtx(ctx context.Context, key string, opts ...client.OpOption) (*client.GetResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.Client.Get(ctx, key, opts...)
}

func (c *Client) Get(key string, opts ...client.OpOption) (*client.GetResponse, error) {
	return c.GetCtx(context.Background(), key, opts...)
}

func (c *Client) DeleteCtx(ctx context.Context, key string, opts ...client.OpOption) (*client.DeleteResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.Client.Delete(ctx, key, opts...)
}

func (c *Client) Delete(key string, opts ...client.OpOption) (*client.DeleteResponse, error) {
	return c.DeleteCtx(context.Background(), key, opts...)
}

func (c *Client) Watch(key string, opts ...client.OpOption) client.WatchChan {
	return c.WatchCtx(context.Background(), key, opts...)
}

func (c *Client) WatchCtx(ctx context.Context, key string, opts ...client.OpOption) client.WatchChan {
	return c.Client.Watch(ctx, key, opts...)
}

func (c *Client) GrantCtx(ctx context.Context, ttl int64) (*client.LeaseGrantResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.Client.Grant(ctx, ttl)
}

func (c *Client) Grant(ttl int64) (*client.LeaseGrantResponse, error) {
	return c.GrantCtx(context.Background(), ttl)
}

func (c *Client) RevokeCtx(ctx context.Context, id client.LeaseID) (*client.LeaseRevokeResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.Client.Revoke(ctx, id)
}

func (c *Client) Revoke(id client.LeaseID) (*client.LeaseRevokeResponse, error) {
	return c.RevokeCtx(context.Background(), id)
}

func (c *Client) KeepAliveOnceCtx(ctx context.Context, id client.LeaseID) (*client.LeaseKeepAliveResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.Client.KeepAliveOnce(ctx, id)
}

func (c *Client) KeepAliveOnce(id client.LeaseID) (*client.LeaseKeepAliveResponse, error) {
	return c.KeepAliveOnceCtx(context.Background(), id)
}

func (c *Client) GetLockCtx(ctx context.Context, key string, id client.LeaseID) (bool, error) {
	key = conf.Config.Lock + key
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.Client.Txn(ctx).
		If(client.Compare(client.CreateRevision(key), "=", 0)).
		Then(client.OpPut(key, "", client.WithLease(id))).
		Commit()
	if err != nil {
		return false, err
	}

	return resp.Succeeded, nil
}

func (c *Client) GetLock(key string, id client.LeaseID) (bool, error) {
	return c.GetLockCtx(context.Background(), key, id)
}

func (c *Client) DelLock(key string) error {
	_, err := c.Delete(conf.Config.Lock + key)
	return err
}

func IsValidAsKeyPath(s string) bool {
	return !strings.ContainsAny(s, "/\\")
}

// etcdTimeoutContext return better error info
type etcdTimeoutContext struct {
	context.Context //nolint:containedctx // 包装 context 以扩展 Err() 的错误信息

	etcdEndpoints []string
}

func (c *etcdTimeoutContext) Err() error {
	err := c.Context.Err()
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("%w: etcd(%v) maybe lost",
			err, c.etcdEndpoints)
	}
	return err
}

// NewEtcdTimeoutContext return a new etcdTimeoutContext
func NewEtcdTimeoutContext(c *Client) (context.Context, context.CancelFunc) {
	return c.withTimeout(context.Background())
}
