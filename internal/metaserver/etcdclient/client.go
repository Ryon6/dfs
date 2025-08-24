package etcdclient

import (
	"context"
	"encoding/json"
	"fmt"
	"minfs/internal/metaserver/types"
	"path"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	// 默认重试次数
	defaultRetryCount = 3
	// 默认重试间隔
	defaultRetryInterval = time.Second

	// etcd 键前缀
	MetaserverKeyPrefix = "metaserver"
	LeaderKey           = "metaserver/leader"
	DataserverKeyPrefix = "dataserver"
)

// retryFunc 重试函数类型
type retryFunc func() error

// retry 重试执行函数
func retry(ctx context.Context, fn retryFunc) error {
	var err error
	for i := 0; i < defaultRetryCount; i++ {
		err = fn()
		if err == nil {
			return nil
		}

		// 等待一段时间后重试
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(defaultRetryInterval):
		}
	}

	return err
}

// EtcdConfig 定义了连接 etcd 所需的配置参数
type EtcdConfig struct {
	Endpoints   []string      `json:"endpoints"`    // etcd集群地址
	DialTimeout time.Duration `json:"dial_timeout"` // 连接超时时间
}

// EtcdClient 实现了 EtcdClientInterface 接口
type EtcdClient struct {
	*clientv3.Client
}

var _ EtcdClientInterface = (*EtcdClient)(nil)

// NewEtcdClient 创建并返回一个新的 etcd 客户端实例
func NewEtcdClient(cfg *EtcdConfig) (*EtcdClient, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: cfg.DialTimeout,
	})

	if err != nil {
		return nil, err
	}

	return &EtcdClient{
		Client: cli,
	}, nil
}

// registerWithLease 是一个通用的注册函数，用于带租约注册键值对
func (c *EtcdClient) registerWithLease(ctx context.Context, key string, data interface{}, leaseTTL int64) (clientv3.LeaseID, error) {
	var leaseResp *clientv3.LeaseGrantResponse
	var err error

	// 创建 lease
	err = retry(ctx, func() error {
		leaseResp, err = c.Grant(ctx, leaseTTL)
		return err
	})
	if err != nil {
		return clientv3.NoLease, fmt.Errorf("创建租约失败: %w", err)
	}

	// 序列化数据
	value, err := json.Marshal(data)
	if err != nil {
		return clientv3.NoLease, fmt.Errorf("序列化数据失败: %w", err)
	}

	// 注册数据
	err = retry(ctx, func() error {
		_, err = c.Put(ctx, key, string(value), clientv3.WithLease(leaseResp.ID))
		return err
	})
	if err != nil {
		return clientv3.NoLease, fmt.Errorf("注册失败: %w", err)
	}

	return leaseResp.ID, nil
}

// RegisterNode 注册节点到 etcd
// key 格式为 metaserver/{ID}
func (c *EtcdClient) RegisterNode(ctx context.Context, nodeInfo NodeInfo, leaseTTL int64) (clientv3.LeaseID, error) {
	key := path.Join(MetaserverKeyPrefix, nodeInfo.ID)
	return c.registerWithLease(ctx, key, nodeInfo, leaseTTL)
}

// UnregisterNode 从 etcd 中注销节点
func (c *EtcdClient) UnregisterNode(ctx context.Context, nodeID string) error {
	key := path.Join(MetaserverKeyPrefix, nodeID)
	err := retry(ctx, func() error {
		_, err := c.Delete(ctx, key)
		return err
	})
	if err != nil {
		return fmt.Errorf("注销节点失败: %w", err)
	}

	return nil
}

// RegisterLeader 注册 leader 到 etcd
// key 格式为 metaserver/leader
func (c *EtcdClient) RegisterLeader(ctx context.Context, leaderInfo LeaderInfo, leaseTTL int64) (clientv3.LeaseID, error) {
	return c.registerWithLease(ctx, LeaderKey, leaderInfo, leaseTTL)
}

// UnregisterLeader 从 etcd 中注销 leader
func (c *EtcdClient) UnregisterLeader(ctx context.Context) error {
	err := retry(ctx, func() error {
		_, err := c.Delete(ctx, LeaderKey)
		return err
	})
	if err != nil {
		return fmt.Errorf("注销 leader 失败: %w", err)
	}

	return nil
}

// KeepAlive 租约保活
func (c *EtcdClient) KeepAlive(ctx context.Context, leaseID clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	return c.Client.KeepAlive(ctx, leaseID)
}

// WatchLeader 监控 leader 键的变化
func (c *EtcdClient) WatchLeader(ctx context.Context) clientv3.WatchChan {
	return c.Watch(ctx, LeaderKey)
}

// WatchDataServer 监控 dataserver 键的变化
func (c *EtcdClient) WatchDataServer(ctx context.Context) clientv3.WatchChan {
	return c.Watch(ctx, DataserverKeyPrefix+"/", clientv3.WithPrefix())
}

// GetAllDataServers 获取所有活跃的 dataserver 信息
func (c *EtcdClient) GetAllDataServers(ctx context.Context) (map[string]*types.DataServerInfo, error) {
	// 获取所有 dataserver 键值对
	resp, err := c.Get(ctx, DataserverKeyPrefix+"/", clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("从 etcd 获取 dataserver 失败: %w", err)
	}

	// 解析 dataserver 信息
	activeDataServers := make(map[string]*types.DataServerInfo)
	for _, kv := range resp.Kvs {
		// 从键中提取 dataserver ID
		// 键格式为 dataserver/{ID}
		key := string(kv.Key)
		id := strings.TrimPrefix(key, DataserverKeyPrefix+"/")

		// 反序列化值到 types.DataServerInfo
		var serverInfo types.DataServerInfo
		if err := json.Unmarshal(kv.Value, &serverInfo); err != nil {
			return nil, fmt.Errorf("反序列化 dataserver 元数据失败 %s: %w", id, err)
		}

		// 创建新的 DataServerInfo 实例
		newServer := &types.DataServerInfo{
			ID:       serverInfo.ID,
			Address:  serverInfo.Address,
			RackID:   serverInfo.RackID,
			Capacity: serverInfo.Capacity,
		}

		// 添加到结果中
		activeDataServers[id] = newServer
	}

	return activeDataServers, nil
}

// GetAllMetaServers 获取所有活跃的 metaserver 信息
func (c *EtcdClient) GetAllMetaServers(ctx context.Context) ([]*MetaServerInfo, error) {
	// 获取所有 metaserver 键值对
	resp, err := c.Get(ctx, MetaserverKeyPrefix+"/", clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("从 etcd 获取 metaserver 失败: %w", err)
	}

	// 解析 metaserver 信息
	var metaServers []*MetaServerInfo
	for _, kv := range resp.Kvs {
		// 反序列化值到 MetaServerInfo
		var serverInfo MetaServerInfo
		if err := json.Unmarshal(kv.Value, &serverInfo); err != nil {
			return nil, fmt.Errorf("反序列化 metaserver 元数据失败: %w", err)
		}

		metaServers = append(metaServers, &serverInfo)
	}

	// 检查 leader 信息，标记 leader 节点
	leaderResp, err := c.Get(ctx, LeaderKey)
	if err != nil {
		return nil, fmt.Errorf("从 etcd 获取 leader 失败: %w", err)
	}
	if len(leaderResp.Kvs) > 0 {
		var leaderInfo LeaderInfo
		if err := json.Unmarshal(leaderResp.Kvs[0].Value, &leaderInfo); err != nil {
			return nil, fmt.Errorf("反序列化 leader 元数据失败: %w", err)
		}

		for _, ms := range metaServers {
			if ms.ID == leaderInfo.ID {
				ms.IsLeader = true
				break
			}
		}
	}

	return metaServers, nil

}

// Close 关闭 etcd 客户端连接
func (c *EtcdClient) Close() error {
	return c.Client.Close()
}
